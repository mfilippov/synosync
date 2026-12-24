package actions

// Tests for the idle-progress watchdog on the TWO-FRAME upload turns (Upload,
// ResumeUpload).
//
// These turns are the one shape where the guard cannot be read-only. The body frame
// is handed to a concurrent writer and the reply is awaited immediately, but by
// protocol no reply byte can arrive until the server has drained that body - so a
// guard fed only by read progress sees the ENTIRE body transfer as silence and
// degenerates into a fixed deadline on it. On a link slower than
// upload_resume_threshold / actionIdleTimeout every attempt would abort as
// ErrTransferStalled, the connection would be re-dialled and the op re-pushed from
// byte zero forever: the fixed-deadline wedge the idle doctrine exists to avoid
// (idle.go). The body write therefore reports its own progress through the same
// guard (idleGuard.wrapWriter).
//
// The mirror requirement is that this must not blunt the guard: a peer that stops
// draining stalls the write too, so nothing re-arms the budget and the turn still
// fails inside it.

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/md4"
	"github.com/mfilippov/synosync/internal/sproto"
)

// pacedReader rate-limits a reader to chunk bytes per pause: it caps every Read at
// chunk bytes and sleeps once per chunk of payload actually delivered. The pacing is
// per BYTE, not per Read, so the frame's small prefix reads cost nothing and only the
// bulk payload is slowed - a bandwidth limit rather than a per-syscall one. Over an
// unbuffered net.Pipe that is exactly what a slow link looks like from the client's
// write side: each Write returns only as fast as the peer reads.
type pacedReader struct {
	r     io.Reader
	chunk int
	pause time.Duration
	acc   int
}

func (p *pacedReader) Read(b []byte) (int, error) {
	if len(b) > p.chunk {
		b = b[:p.chunk]
	}
	n, err := p.r.Read(b)
	p.acc += n
	for p.acc >= p.chunk {
		p.acc -= p.chunk
		time.Sleep(p.pause)
	}
	return n, err
}

// slowDrainServer reads the CmdAction header and the metadata frame at full speed,
// drains the body frame through a pacedReader, and then answers with reply.
func slowDrainServer(chunk int, pause time.Duration, reply func() sproto.Value) func(t *testing.T, server net.Conn) {
	return func(t *testing.T, server net.Conn) {
		if _, err := sproto.ReadHeader(server); err != nil {
			return
		}
		if _, err := sproto.NewDecoder(server).Decode(); err != nil {
			return
		}
		slow := &pacedReader{r: server, chunk: chunk, pause: pause}
		if _, err := sproto.NewDecoder(slow).Decode(); err != nil {
			return
		}
		_ = sproto.NewEncoder(server).Encode(reply())
	}
}

// wedgedBodyServer reads the metadata frame and then neither drains the body nor
// replies, holding the connection open. The release cleanup must be registered AFTER
// serveMock's so it runs first (LIFO) and the server goroutine can be joined.
func wedgedBodyServer(t *testing.T) *sproto.Conn {
	t.Helper()
	release := make(chan struct{})
	conn := serveMock(t, func(t *testing.T, server net.Conn) {
		if _, err := sproto.ReadHeader(server); err != nil {
			return
		}
		if _, err := sproto.NewDecoder(server).Decode(); err != nil {
			return
		}
		<-release
	})
	t.Cleanup(func() { close(release) })
	return conn
}

// slowBody is sized so the paced drain below spans several idle budgets while no
// single write chunk (progressWriteChunk, 4 KiB) ever takes one.
func slowBody() []byte {
	b := make([]byte, 768<<10)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

func TestSlowlyDrainedUploadBodyIsNotStalled(t *testing.T) {
	const idle = 200 * time.Millisecond
	shortActionIdle(t, idle)
	content := slowBody()

	// 16 KiB per 12 ms: the whole body takes ~576 ms - well past the budget - while a
	// progressWriteChunk completes every ~48 ms, so the guard is re-armed throughout.
	conn := serveMock(t, slowDrainServer(16<<10, 12*time.Millisecond, func() sproto.Value {
		return sproto.NewMap().
			Set("errno", sproto.Int(CodeOK)).
			Set("file_id", sproto.String("newf")).
			Set("hash", sproto.String(md4.ContentHash(content)))
	}))
	c := newClient(conn, "sess")

	start := time.Now()
	node, err := c.Upload(testContext(t), "p", "big.bin", 0, 1, content)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Upload err = %v, want nil: a body the server drains slowly must re-arm the idle budget, not be aborted by it", err)
	}
	if elapsed <= idle {
		t.Fatalf("Upload finished in %s, want a transfer outlasting the whole idle budget (%s) so the re-arm is what carried it", elapsed, idle)
	}
	if node.FileID != "newf" {
		t.Errorf("node.FileID = %q, want newf", node.FileID)
	}
	if c.Broken() {
		t.Error("Broken() = true after a slow but successful upload, want the connection reusable")
	}
}

func TestSlowlyDrainedResumeUploadChunkIsNotStalled(t *testing.T) {
	const idle = 200 * time.Millisecond
	shortActionIdle(t, idle)
	chunk := slowBody()

	conn := serveMock(t, slowDrainServer(16<<10, 12*time.Millisecond, func() sproto.Value {
		return sproto.NewMap().
			Set("errno", sproto.Int(CodeOK)).
			Set("file_id", sproto.String("slow"))
	}))
	c := newClient(conn, "sess")

	start := time.Now()
	node, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "slow.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ResumeUpload err = %v, want nil: a body the server drains slowly must re-arm the idle budget", err)
	}
	if elapsed <= idle {
		t.Fatalf("ResumeUpload finished in %s, want a transfer outlasting the whole idle budget (%s)", elapsed, idle)
	}
	if node.FileID != "slow" {
		t.Errorf("node = %+v, want the created node", node)
	}
	if c.Broken() {
		t.Error("Broken() = true after a slow but successful resume upload")
	}
}

// TestWedgedUploadBodyStillStallsWithinTheIdleBudget is the mirror: reporting write
// progress must not disarm the guard. A peer that stops draining the body reports no
// write progress either - the write blocks - so nothing re-arms the budget and the
// turn still fails as the transient ErrTransferStalled with the connection poisoned.
func TestWedgedUploadBodyStillStallsWithinTheIdleBudget(t *testing.T) {
	const idle = 100 * time.Millisecond
	shortActionIdle(t, idle)
	c := newClient(wedgedBodyServer(t), "sess")

	start := time.Now()
	_, err := c.Upload(testContext(t), "p", "big.bin", 0, 1, make([]byte, 256<<10))
	elapsed := time.Since(start)

	if !errors.Is(err, ErrTransferStalled) {
		t.Fatalf("Upload err = %v, want ErrTransferStalled", err)
	}
	if elapsed > 20*idle {
		t.Fatalf("Upload returned after %s, want the stall detected within a few idle budgets (%s)", elapsed, idle)
	}
	if !c.Broken() {
		t.Error("Broken() = false after a stalled upload, want the connection poisoned so the pool re-dials it")
	}
}

// keepAliveDrainServer reads the CmdAction header and the metadata frame, then drains the
// body frame while sending one unsolicited keep-alive per every bytes of body it has
// read - the way a live DSM keeps interleaving keep-alives while it receives a multi-GiB
// body. Once the body is drained it sends after more keep-alives and then reply (nil:
// none).
func keepAliveDrainServer(every, after int, reply func() sproto.Value) func(t *testing.T, server net.Conn) {
	return keepAliveDrainServerPaced(every, after, 0, reply)
}

// keepAliveDrainServerPaced is keepAliveDrainServer with the after-body keep-alives sent pace
// apart, as a server still processing the received body sends them.
func keepAliveDrainServerPaced(every, after int, pace time.Duration, reply func() sproto.Value) func(t *testing.T, server net.Conn) {
	return func(t *testing.T, server net.Conn) {
		if _, err := sproto.ReadHeader(server); err != nil {
			return
		}
		if _, err := sproto.NewDecoder(server).Decode(); err != nil {
			return
		}
		enc := sproto.NewEncoder(server)
		keepAlive := func() error {
			return enc.Encode(sproto.NewMap().Set("type", sproto.String("keep_alive")))
		}
		body := &keepAliveReader{r: server, every: every, send: keepAlive}
		if _, err := sproto.NewDecoder(body).Decode(); err != nil {
			return
		}
		for i := 0; i < after; i++ {
			time.Sleep(pace)
			if err := keepAlive(); err != nil {
				return
			}
		}
		if reply != nil {
			_ = enc.Encode(reply())
		}
	}
}

// keepAliveReader calls send once per every bytes read through it.
type keepAliveReader struct {
	r     io.Reader
	every int
	acc   int
	sent  int
	send  func() error
}

func (k *keepAliveReader) Read(b []byte) (int, error) {
	n, err := k.r.Read(b)
	k.acc += n
	for k.acc >= k.every {
		k.acc -= k.every
		if serr := k.send(); serr != nil {
			return n, serr
		}
		k.sent++
	}
	return n, err
}

// TestKeepAlivesDuringALongUploadBodyAreNotAFlood pins the live failure: a 4 GB
// resume_upload failed with errKeepAliveFlood on every attempt, because the reply read runs
// concurrently with the body write and the DSM's keep-alives during the transfer were counted
// against a per-turn bound. resume_upload re-pushes whole-file, so it never got through. The
// body moving between keep-alives is what makes them liveness, however many there are.
func TestKeepAlivesDuringALongUploadBodyAreNotAFlood(t *testing.T) {
	chunk := slowBody() // 768 KiB: one keep-alive per 16 KiB is 48 of them, 6x the bound
	conn := serveMock(t, keepAliveDrainServer(16<<10, maxSkippedKeepAlives, func() sproto.Value {
		return sproto.NewMap().
			Set("errno", sproto.Int(CodeOK)).
			Set("file_id", sproto.String("big"))
	}))
	c := newClient(conn, "sess")

	node, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "big.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	if err != nil {
		t.Fatalf("ResumeUpload err = %v, want nil: keep-alives interleaved with a body that keeps "+
			"moving are liveness, not a flood", err)
	}
	if node.FileID != "big" {
		t.Errorf("node = %+v, want the created node", node)
	}
	if c.Broken() {
		t.Error("Broken() = true after a successful upload, want the connection reusable")
	}
}

// TestKeepAlivesAfterTheUploadBodyAreStillBounded is the mirror: once the body is done
// nothing moves, so a server that then only sends keep-alives still hits the bound and
// poisons the connection, as it would on any other turn - the reset must not have turned
// the bound into an unbounded wait.
func TestKeepAlivesAfterTheUploadBodyAreStillBounded(t *testing.T) {
	setPostBodyMinRate(t, math.MaxUint64) // no grace: the count alone bounds the wait
	chunk := slowBody()
	conn := serveMock(t, keepAliveDrainServer(16<<10, maxSkippedKeepAlives+5, nil))
	c := newClient(conn, "sess")

	done := make(chan struct{})
	var err error
	go func() {
		defer close(done)
		_, err = c.ResumeUpload(testContext(t), "tok",
			ResumeUploadSpec{ParentID: "p", Name: "big.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
			bytes.NewReader(chunk))
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("keep-alives after the body spun the reply read instead of being bounded")
	}
	if !errors.Is(err, errKeepAliveFlood) {
		t.Fatalf("ResumeUpload err = %v, want errKeepAliveFlood", err)
	}
	if !c.Broken() {
		t.Error("Broken() = false after a keep-alive flood, want the connection poisoned")
	}
}

// setPostBodyMinRate overrides postBodyMinRate for one test.
func setPostBodyMinRate(t *testing.T, rate uint64) {
	t.Helper()
	prev := postBodyMinRate
	postBodyMinRate = rate
	t.Cleanup(func() { postBodyMinRate = prev })
}

// TestKeepAlivesWhileTheServerProcessesTheBodyAreWaitedOut pins the second live failure: after
// the whole 6 GB body of a resume_upload, the DSM kept sending keep-alives for longer than the
// bare count allowed (8 over 16 s) while it processed the file, so the upload failed on every
// attempt. Within the body's postBodyGrace those keep-alives are stepped over and the reply that
// follows them is read.
func TestKeepAlivesWhileTheServerProcessesTheBodyAreWaitedOut(t *testing.T) {
	chunk := slowBody()
	setPostBodyMinRate(t, uint64(len(chunk))) // grace: 1 s for this body
	conn := serveMock(t, keepAliveDrainServerPaced(16<<10, 3*maxSkippedKeepAlives, 10*time.Millisecond, func() sproto.Value {
		return sproto.NewMap().
			Set("errno", sproto.Int(CodeOK)).
			Set("file_id", sproto.String("big"))
	}))
	c := newClient(conn, "sess")

	node, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "big.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	if err != nil {
		t.Fatalf("ResumeUpload err = %v, want nil: keep-alives while the server processes the body "+
			"are within the grace", err)
	}
	if node.FileID != "big" || c.Broken() {
		t.Errorf("node = %+v, broken = %v; want the created node on a reusable connection", node, c.Broken())
	}
}

// TestKeepAlivesPastThePostBodyGraceAreAFlood pins that the grace is a bound: a server that keeps
// sending only keep-alives after the body still fails the turn once both the count and the grace
// are spent, and not before the grace is.
func TestKeepAlivesPastThePostBodyGraceAreAFlood(t *testing.T) {
	chunk := slowBody()
	setPostBodyMinRate(t, uint64(len(chunk))*5) // grace: 200 ms for this body
	conn := serveMock(t, keepAliveDrainServerPaced(16<<10, 500, 10*time.Millisecond, nil))
	c := newClient(conn, "sess")

	start := time.Now()
	_, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "big.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	elapsed := time.Since(start)
	if !errors.Is(err, errKeepAliveFlood) || !c.Broken() {
		t.Fatalf("ResumeUpload err = %v, broken = %v; want errKeepAliveFlood on a poisoned connection", err, c.Broken())
	}
	if elapsed < 200*time.Millisecond || elapsed > 3*time.Second {
		t.Errorf("the turn failed after %s, want just past the 200 ms grace", elapsed)
	}
}

// TestKeepAlivesOverASlowBodyChunkAreNotAFlood pins that keep-alives alone do not prove a body
// stalled: a server that takes longer over one stretch of it than the bare count lasts, and then
// reads on, still gets the whole upload.
func TestKeepAlivesOverASlowBodyChunkAreNotAFlood(t *testing.T) {
	chunk := slowBody()
	conn := serveMock(t, func(t *testing.T, server net.Conn) {
		if _, err := sproto.ReadHeader(server); err != nil {
			return
		}
		if _, err := sproto.NewDecoder(server).Decode(); err != nil {
			return
		}
		head := make([]byte, 64<<10)
		if _, err := io.ReadFull(server, head); err != nil {
			return
		}
		enc := sproto.NewEncoder(server)
		for range 3 * maxSkippedKeepAlives {
			if enc.Encode(sproto.NewMap().Set("type", sproto.String("keep_alive"))) != nil {
				return
			}
		}
		if _, err := sproto.NewDecoder(io.MultiReader(bytes.NewReader(head), server)).Decode(); err != nil {
			return
		}
		_ = enc.Encode(sproto.NewMap().Set("errno", sproto.Int(CodeOK)).Set("file_id", sproto.String("slow")))
	})
	c := newClient(conn, "sess")
	node, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "slow.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	if err != nil || node.FileID != "slow" {
		t.Fatalf("ResumeUpload = %+v, %v; want the upload to outlast a slow stretch", node, err)
	}
}

// TestKeepAlivesDuringAStalledBodyAreBounded pins that the post-body grace is for a server
// processing a COMPLETE body: one that stops reading the body midway while sending keep-alives is
// a stalled peer, given up after the idle budget however large the body is.
func TestKeepAlivesDuringAStalledBodyAreBounded(t *testing.T) {
	const idle = 300 * time.Millisecond
	shortActionIdle(t, idle)
	chunk := slowBody()
	setPostBodyMinRate(t, 1) // a grace of days, were it granted
	conn := serveMock(t, func(t *testing.T, server net.Conn) {
		if _, err := sproto.ReadHeader(server); err != nil {
			return
		}
		if _, err := sproto.NewDecoder(server).Decode(); err != nil {
			return
		}
		if _, err := io.ReadFull(server, make([]byte, 64<<10)); err != nil {
			return
		}
		enc := sproto.NewEncoder(server)
		for {
			time.Sleep(10 * time.Millisecond)
			if enc.Encode(sproto.NewMap().Set("type", sproto.String("keep_alive"))) != nil {
				return
			}
		}
	})
	c := newClient(conn, "sess")

	start := time.Now()
	_, err := c.ResumeUpload(testContext(t), "tok",
		ResumeUploadSpec{ParentID: "p", Name: "big.bin", RootNodeID: 1, Size: int64(len(chunk)), Hash: "h"},
		bytes.NewReader(chunk))
	if !errors.Is(err, errKeepAliveFlood) {
		t.Fatalf("ResumeUpload err = %v, want errKeepAliveFlood for a body stalled midway", err)
	}
	if elapsed := time.Since(start); elapsed < idle || elapsed > 5*time.Second {
		t.Errorf("a stalled body was waited on for %s, want just past the idle budget (%s)", elapsed, idle)
	}
}
