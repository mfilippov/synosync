package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/md4"
	"github.com/mfilippov/synosync/internal/normpath"
)

// TestScanHashPoolBoundsConcurrency pins the pool's cap: no more than n sources are being opened
// at once, however many jobs are queued, and every job still produces exactly one result. The
// open is held inside the engine's readDir seam, which the NFC fallback of openUploadSource
// reaches for a missing non-ASCII name.
func TestScanHashPoolBoundsConcurrency(t *testing.T) {
	const workers, jobs = 3, 12
	var cur, peak atomic.Int32
	release := make(chan struct{})
	e := &Engine{syncRoot: t.TempDir(), readDir: func(name string) ([]os.DirEntry, error) {
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-release
		cur.Add(-1)
		return os.ReadDir(name)
	}}

	pool := e.startScanHashPool(context.Background(), workers)
	var results []scanHashResult
	apply := func(r scanHashResult) { results = append(results, r) }
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < jobs; i++ {
			pool.submit(scanHashJob{slot: i, abs: filepath.Join(e.syncRoot, fmt.Sprintf("miss\u00e9-%d.txt", i))}, apply)
		}
		pool.finish(apply)
	}()

	deadline := time.Now().Add(10 * time.Second)
	for peak.Load() < workers && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // a pool that over-dispatches would show it now
	if got := peak.Load(); got != workers {
		t.Errorf("peak concurrent opens = %d, want exactly the pool size %d", got, workers)
	}
	close(release)
	<-done

	if len(results) != jobs {
		t.Fatalf("got %d results for %d jobs; each job must produce exactly one", len(results), jobs)
	}
	for _, r := range results {
		if !errors.Is(r.openErr, errUploadSourceGone) {
			t.Errorf("job %d: openErr = %v, want errUploadSourceGone for a missing source", r.slot, r.openErr)
		}
	}
}

// cancelOnRead cancels its context on the first Read and keeps returning data, so only a
// check BETWEEN reads can stop the hash.
type cancelOnRead struct {
	cancel context.CancelFunc
	reads  int
}

func (c *cancelOnRead) Read(b []byte) (int, error) {
	c.reads++
	c.cancel()
	return len(b), nil
}

// TestHashReaderMD4CtxStopsBetweenReads: a cancellation landing mid-file ends the hash at the
// next read, not at the end of a file that may be tens of GB; and an uncancelled hash equals
// the plain one.
func TestHashReaderMD4CtxStopsBetweenReads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &cancelOnRead{cancel: cancel}
	_, err := hashReaderMD4Ctx(ctx, r, md4.New(), make([]byte, 1024))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if r.reads != 1 {
		t.Errorf("read %d times after the cancellation, want 1", r.reads)
	}

	content := bytes.Repeat([]byte("synosync"), 100_000)
	want, _ := hashReaderMD4(bytes.NewReader(content))
	got, err := hashReaderMD4Ctx(context.Background(), bytes.NewReader(content), md4.New(), make([]byte, 4096))
	if err != nil || got != want {
		t.Errorf("hashReaderMD4Ctx = %q, %v; want %q (the plain hash)", got, err, want)
	}
}

// TestScanViewFailsWhenTheLastDispatchIsCancelled: the walk dispatches its last file and ends,
// so WalkDir returns nil, while the context ends before the worker reads it. The scan must still
// fail - it did not read what it reports - not return a tree missing that file, which reconcile
// would diff as a deletion.
func TestScanViewFailsWhenTheLastDispatchIsCancelled(t *testing.T) {
	e, viewID, viewDir := newScanEngine(t)
	writeFileWithMtime(t, filepath.Join(viewDir, "only.txt"), []byte("x"), 1_700_000_000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	beforeHashHook = cancel
	t.Cleanup(func() { beforeHashHook = nil })

	entries, unreadable, err := e.scanView(ctx, viewID, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("scanView = %v, want context.Canceled", err)
	}
	if entries != nil || unreadable != nil {
		t.Errorf("a cancelled scan returned entries=%d unreadable=%d, want none", len(entries), len(unreadable))
	}
}

// TestScanViewParallelMatchesSerial pins that the pool changes nothing but speed: the same tree
// scanned with one worker and with eight yields identical entries in identical (walk) order and
// identical protected paths. Sizes descend in walk order, so with eight workers the early, large
// files finish after the later, small ones - completion order must not leak into the result.
// The tree mixes every way a file reaches the pool or skips it: hinted and unchanged, changed,
// periodic, untracked, empty, nested, and one removed between the listing and its read.
func TestScanViewParallelMatchesSerial(t *testing.T) {
	scan := func(workers int) ([]scanEntry, map[string]bool) {
		e, viewID, viewDir := newScanEngine(t)
		e.scanHashWorkersOverride = workers
		const mtime = 1_700_000_000
		base := []byte("baseline")
		for _, name := range []string{"same.txt", "changed.txt", "periodic.txt"} {
			putFileBaseline(t, e.store, viewID, name, md4.ContentHash(base), int64(len(base)), mtime)
		}
		writeFileWithMtime(t, filepath.Join(viewDir, "same.txt"), base, mtime)
		writeFileWithMtime(t, filepath.Join(viewDir, "changed.txt"), []byte("changed!"), mtime+1)
		writeFileWithMtime(t, filepath.Join(viewDir, "periodic.txt"), []byte("bAseline"), mtime)
		writeFileWithMtime(t, filepath.Join(viewDir, "empty.txt"), nil, mtime)
		writeFileWithMtime(t, filepath.Join(viewDir, "gone.txt"), []byte("gone"), mtime)
		for i := 0; i < 40; i++ {
			dir := filepath.Join(viewDir, fmt.Sprintf("d%d", i%4))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			body := bytes.Repeat([]byte{byte(i)}, (40-i)*16<<10)
			writeFileWithMtime(t, filepath.Join(dir, fmt.Sprintf("f%02d.bin", i)), body, mtime)
		}
		// The two trees are built at different moments; pin the directories' mtimes too, or a
		// second boundary between the builds makes the entries differ for no scan reason.
		for i := 0; i < 4; i++ {
			at := time.Unix(mtime, 0)
			if err := os.Chtimes(filepath.Join(viewDir, fmt.Sprintf("d%d", i)), at, at); err != nil {
				t.Fatalf("chtimes: %v", err)
			}
		}
		hints, err := e.loadScanHints(viewID)
		if err != nil {
			t.Fatalf("loadScanHints: %v", err)
		}
		key := normpath.Key("periodic.txt")
		h := hints[key]
		h.periodic = true
		hints[key] = h

		var once sync.Once
		beforeHashHook = func() {
			once.Do(func() { _ = os.Remove(filepath.Join(viewDir, "gone.txt")) })
		}
		defer func() { beforeHashHook = nil }()

		entries, unreadable, err := e.scanView(context.Background(), viewID, hints)
		if err != nil {
			t.Fatalf("scanView(workers=%d): %v", workers, err)
		}
		// Two trees are two sets of directories: their identities differ wherever the platform
		// reports one.
		for i := range entries {
			entries[i].dirID = fileIdent{}
		}
		return entries, unreadable
	}

	serialEntries, serialProtected := scan(1)
	parallelEntries, parallelProtected := scan(8)
	if !reflect.DeepEqual(serialEntries, parallelEntries) {
		t.Errorf("parallel scan entries differ from the serial scan:\nserial:   %v\nparallel: %v", serialEntries, parallelEntries)
	}
	if !reflect.DeepEqual(serialProtected, parallelProtected) {
		t.Errorf("parallel protected set %v, want the serial one %v", parallelProtected, serialProtected)
	}
	if _, ok := findEntry(parallelEntries, "gone.txt"); ok {
		t.Error("a file removed before its read was surfaced")
	}
	if len(parallelEntries) < 40 {
		t.Errorf("scanned %d entries, want the whole tree", len(parallelEntries))
	}
}
