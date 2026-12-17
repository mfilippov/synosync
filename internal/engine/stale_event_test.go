package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/transport"
)

// refreshingTransport is a fakeTransport that also offers staleEventRefresher.
type refreshingTransport struct {
	fakeTransport
	calls    int
	redialed bool
	err      error
}

func (t *refreshingTransport) RefreshStaleEvent(context.Context) (bool, error) {
	t.calls++
	return t.redialed, t.err
}

// TestRefreshStaleEvent covers the engine side of the outage recovery: a re-dial counts
// as server contact, a terminal error stops Run, anything else is logged and polled
// through, and a Transport without the capability is left alone.
func TestRefreshStaleEvent(t *testing.T) {
	st := newTestStore(t)

	plain := New(st, &fakeTransport{client: &fakeClient{}}, "/root", "sess", nil)
	if err := plain.refreshStaleEvent(context.Background()); err != nil {
		t.Fatalf("transport without the capability: %v", err)
	}

	rt := &refreshingTransport{fakeTransport: fakeTransport{client: &fakeClient{}}, redialed: true}
	e := New(st, rt, "/root", "sess", nil)
	if err := e.refreshStaleEvent(context.Background()); err != nil {
		t.Fatalf("refreshStaleEvent: %v", err)
	}
	if rt.calls != 1 {
		t.Errorf("RefreshStaleEvent calls = %d, want 1", rt.calls)
	}
	if e.progress.lastContact().IsZero() {
		t.Error("a completed re-dial was not recorded as server contact")
	}

	rt.redialed, rt.err = false, transport.ErrPoolClosed
	if err := e.refreshStaleEvent(context.Background()); !errors.Is(err, transport.ErrPoolClosed) {
		t.Errorf("terminal error = %v, want ErrPoolClosed surfaced", err)
	}

	rt.err = errors.New("something odd")
	if err := e.refreshStaleEvent(context.Background()); err != nil {
		t.Errorf("non-terminal error = %v, want it logged and swallowed", err)
	}
}

// stalePool is a sessionPool that also tracks staleness.
type stalePool struct {
	sessionPool
	calls int
}

func (p *stalePool) RefreshStaleEvent(context.Context) (bool, error) {
	p.calls++
	return true, nil
}

// TestPoolTransportForwardsRefreshStaleEvent: the production adapter forwards to a pool
// that tracks staleness and reports nothing stale for one that does not.
func TestPoolTransportForwardsRefreshStaleEvent(t *testing.T) {
	sp := &stalePool{}
	pt := newPoolTransport(sp, "sess", nil)
	if redialed, err := pt.RefreshStaleEvent(context.Background()); err != nil || !redialed || sp.calls != 1 {
		t.Errorf("forwarding: redialed=%v err=%v calls=%d", redialed, err, sp.calls)
	}

	var bare struct{ sessionPool }
	pt = newPoolTransport(bare, "sess", nil)
	if redialed, err := pt.RefreshStaleEvent(context.Background()); err != nil || redialed {
		t.Errorf("pool without staleness: redialed=%v err=%v, want false, nil", redialed, err)
	}
}

// markingPool is a fakePool that records MarkDropped.
type markingPool struct {
	fakePool
	marked int
}

func (p *markingPool) MarkDropped(*transport.Session) { p.marked++ }

// TestSocketDropped pins the classifier that decides whether a broken turn marks an
// outage: a dead socket does, a turn the client gave up on does not - even when the
// give-up wraps the I/O error of the deadline that ended it.
func TestSocketDropped(t *testing.T) {
	reset := &net.OpError{Op: "write", Net: "tcp", Err: errors.New("wsasend: An existing connection was forcibly closed by the remote host.")}
	deadline := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"reset", fmt.Errorf("%w: %w", actions.ErrConnBroken, reset), true},
		{"eof", fmt.Errorf("read reply: %w", io.EOF), true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"closed", net.ErrClosed, true},
		// The kernel gave up on a silent peer: Timeout() is true on Unix, but the socket is dead.
		{"kernel ETIMEDOUT", fmt.Errorf("%w: %w", actions.ErrConnBroken, &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ETIMEDOUT)}), true},
		{"socket deadline", deadline, false},
		{"turn timeout over a deadline", fmt.Errorf("%w: %w", errTurnTimeout, deadline), false},
		{"turn timeout over a reset", fmt.Errorf("%w: %w", errTurnTimeout, reset), false},
		{"stall", fmt.Errorf("%w: %w", actions.ErrTransferStalled, reset), false},
		{"ctx deadline", context.DeadlineExceeded, false},
		{"cancel", context.Canceled, false},
		{"server rejection", errors.New("server said no"), false},
	}
	for _, c := range cases {
		if got := socketDropped(c.err); got != c.want {
			t.Errorf("%s: socketDropped = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestPoolTransportMarksSocketDrops: a broken worker turn marks the drop only when the
// socket died, and NoteEventDropped marks the event session.
func TestPoolTransportMarksSocketDrops(t *testing.T) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset")}
	for _, c := range []struct {
		name string
		err  error
		want int
	}{
		{"reset", fmt.Errorf("%w: %w", actions.ErrConnBroken, reset), 1},
		{"turn timeout", errTurnTimeout, 0},
	} {
		pool := &markingPool{}
		pt := newPoolTransport(pool, "tok", nil)
		pt.newClient = func(*transport.Session) syncClient { return &brokenStubClient{} }
		_ = pt.WithWorker(context.Background(), func(syncClient) error { return c.err })
		if pool.marked != c.want || pool.replaced != 1 {
			t.Errorf("%s: marked=%d replaced=%d, want marked=%d replaced=1", c.name, pool.marked, pool.replaced, c.want)
		}
	}

	pool := &markingPool{fakePool: fakePool{eventSess: &transport.Session{}}}
	newPoolTransport(pool, "tok", nil).NoteEventDropped()
	if pool.marked != 1 {
		t.Errorf("NoteEventDropped marked %d, want 1", pool.marked)
	}
	newPoolTransport(&fakePool{}, "tok", nil).NoteEventDropped() // no capability: no-op
}

// noteCountingTransport is a replaceCountingTransport that counts NoteEventDropped.
type noteCountingTransport struct {
	replaceCountingTransport
	notes atomic.Int32
}

func (t *noteCountingTransport) NoteEventDropped() { t.notes.Add(1) }

// TestRunNotesEventDropOnFullDeadline: after a sleep the event socket is often half-open
// - no RST ever arrives, so the held poll just outlives its deadline. That is the first
// sign of the outage and must mark it, or every idle worker costs a pass again.
func TestRunNotesEventDropOnFullDeadline(t *testing.T) {
	st := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	tr := &noteCountingTransport{replaceCountingTransport: replaceCountingTransport{client: &brokenDeadlineClient{cancel: cancel}}}
	e := New(st, tr, t.TempDir(), "s", nil)
	if err := e.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if tr.notes.Load() < 1 {
		t.Error("a long poll that outlived its full deadline did not mark the event drop")
	}
}

// resetPollClient fails its first long poll on a reset socket, then cancels the run.
type resetPollClient struct{ brokenDeadlineClient }

func (c *resetPollClient) LongPoll(context.Context, []actions.Subscription, int) ([]int64, error) {
	c.mu.Lock()
	n := c.calls
	c.calls++
	c.mu.Unlock()
	if n == 0 {
		return nil, fmt.Errorf("%w: %w", actions.ErrConnBroken,
			&net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")})
	}
	c.cancel()
	return nil, context.Canceled
}

// TestRunNotesEventDropOnReset: a long poll that loses its socket marks the drop.
func TestRunNotesEventDropOnReset(t *testing.T) {
	st := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	c := &resetPollClient{brokenDeadlineClient: brokenDeadlineClient{cancel: cancel}}
	tr := &noteCountingTransport{replaceCountingTransport: replaceCountingTransport{client: c}}
	e := New(st, tr, t.TempDir(), "s", nil)
	_ = e.Run(ctx)
	if tr.notes.Load() < 1 {
		t.Error("a long poll that lost its socket did not mark the event drop")
	}
}
