package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

// seedFreshCreates queues n uploads of never-uploaded files under dir, none of them on disk, with
// the pending baselines a scan writes for them.
func seedFreshCreates(t *testing.T, st *store.Store, dir string, n int) []string {
	t.Helper()
	var paths []string
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("%s/f%03d.txt", dir, i)
		if err := st.PutBaseline(7, p, store.Baseline{FileType: "file", LocalHash: "h", LocalSize: 1, State: store.StatePending}); err != nil {
			t.Fatalf("seed baseline: %v", err)
		}
		if _, err := st.Enqueue(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: p, LocalHash: "h", LocalSize: 1}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		paths = append(paths, p)
	}
	return paths
}

func sweepEngine(t *testing.T, c *pushClient) (*Engine, *store.Store) {
	t.Helper()
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	e.log = discardLogger()
	stubClock(e)
	return e, st
}

// TestSweepDropsVanishedFreshCreatesInBulk pins the fix: a deleted subtree of never-uploaded
// files settles from one listing of their parent, not from four probes per file - the first
// vanished create the drain meets triggers the sweep, which drops its siblings in bulk.
func TestSweepDropsVanishedFreshCreatesInBulk(t *testing.T) {
	c := &pushClient{
		queryNodeErrByPath: map[string]error{},
		listResult:         map[string][]actions.Node{"a/b": {{Name: "kept.txt", FileID: "k"}}},
	}
	e, st := sweepEngine(t, c)
	e.limits.DrainBatch = 4
	const n = 60
	for _, p := range seedFreshCreates(t, st, "a/b", n) {
		c.queryNodeErrByPath[p] = actions.ErrPathError
	}
	_ = e.drainQueue(context.Background())
	if left := queued(t, st); left > e.limits.DrainBatch {
		t.Fatalf("%d of %d vanished creates still queued; want all but the first window settled by the sweep", left, n)
	}
	if probes := len(c.queryNodeCalls); probes > 2*e.limits.DrainBatch {
		t.Errorf("%d per-file probes for %d vanished creates; want only the first window's", probes, n)
	}
	if _, err := st.GetBaseline(7, "a/b/f059.txt"); !isNotFound(err) {
		t.Errorf("a swept create kept its pending baseline: %v", err)
	}
}

// TestSweepLeavesWhatItCannotProve pins every refusal: each of these stays queued for the per-op
// path, which decides it against the server node itself.
func TestSweepLeavesWhatItCannotProve(t *testing.T) {
	for _, tc := range []struct {
		name    string
		listing []actions.Node
		setup   func(t *testing.T, e *Engine, st *store.Store)
	}{
		{name: "the leaf is on the server", listing: []actions.Node{{Name: "F000.TXT", FileID: "peer"}}},
		{name: "a nameless child", listing: []actions.Node{{FileID: "x"}}},
		{name: "the source is still on disk", setup: func(t *testing.T, e *Engine, _ *store.Store) {
			abs, err := e.abs(7, "a/b/f000.txt")
			if err != nil {
				t.Fatalf("abs: %v", err)
			}
			if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.WriteFile(abs, []byte("x"), 0o644); err != nil {
				t.Fatalf("write: %v", err)
			}
		}},
		{name: "the baseline has server facts", setup: func(t *testing.T, _ *Engine, st *store.Store) {
			if err := st.PutBaseline(7, "a/b/f000.txt", store.Baseline{FileType: "file", ServerHash: "s", State: store.StatePending}); err != nil {
				t.Fatalf("PutBaseline: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &pushClient{listResult: map[string][]actions.Node{"a/b": tc.listing}}
			e, st := sweepEngine(t, c)
			seedFreshCreates(t, st, "a/b", 1)
			if tc.setup != nil {
				tc.setup(t, e, st)
			}
			if err := e.sweepVanished(context.Background()); err != nil {
				t.Fatalf("sweepVanished: %v", err)
			}
			if queued(t, st) != 1 {
				t.Fatal("the sweep dropped an op it could not prove needs nothing from the server")
			}
		})
	}
}

// TestSweepKeepsFIFOOrder pins the serialisation guard: a vanished create queued behind an earlier
// op on an overlapping path (here a peer's download of the parent directory's subtree, and an
// inbound download of the same path) is not acked ahead of it.
func TestSweepKeepsFIFOOrder(t *testing.T) {
	c := &pushClient{listResult: map[string][]actions.Node{"a/b": {}, "a/c": {}}}
	e, st := sweepEngine(t, c)
	for _, op := range []store.Op{
		{Type: store.OpDownload, Direction: store.DirInbound, ViewID: 7, Path: "a/b/f000.txt", FileID: "peer"},
		{Type: store.OpRemove, Direction: store.DirInbound, ViewID: 7, Path: "a/c"},
	} {
		if _, err := st.Enqueue(op); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	seedFreshCreates(t, st, "a/b", 2) // f000 overlaps the download, f001 does not
	seedFreshCreates(t, st, "a/c", 1) // under the queued remove of a/c
	if err := e.sweepVanished(context.Background()); err != nil {
		t.Fatalf("sweepVanished: %v", err)
	}
	ops, err := st.PendingOps()
	if err != nil {
		t.Fatalf("PendingOps: %v", err)
	}
	left := map[string]bool{}
	for _, qo := range ops {
		if qo.Type == store.OpUpload {
			left[qo.Path] = true
		}
	}
	if !left["a/b/f000.txt"] || !left["a/c/f000.txt"] || left["a/b/f001.txt"] {
		t.Fatalf("uploads left = %v; want only the two behind an overlapping op", left)
	}
}

// TestSweepLeavesAnIDlessModify pins the create classification: an upload with no file id that
// still records a synced base is a modify of something the server held, not a fresh create.
func TestSweepLeavesAnIDlessModify(t *testing.T) {
	c := &pushClient{listResult: map[string][]actions.Node{"a/b": {}}}
	e, st := sweepEngine(t, c)
	if err := st.PutBaseline(7, "a/b/m.txt", store.Baseline{FileType: "file", LocalHash: "h", State: store.StatePending}); err != nil {
		t.Fatalf("PutBaseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: "a/b/m.txt", LocalHash: "h", BaseWasSynced: true}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if err := e.sweepVanished(context.Background()); err != nil {
		t.Fatalf("sweepVanished: %v", err)
	}
	if queued(t, st) != 1 {
		t.Fatal("the sweep dropped an id-less modify as if it were a fresh create")
	}
}

// TestSweepStopsOnATerminalListingError pins the error path: a broken connection ends the sweep
// with that error, for the drain's own handling, and drops nothing - no re-dial per directory.
func TestSweepStopsOnATerminalListingError(t *testing.T) {
	c := &pushClient{listErr: actions.ErrConnBroken}
	e, st := sweepEngine(t, c)
	seedFreshCreates(t, st, "a/b", 3)
	if err := e.sweepVanished(context.Background()); !errors.Is(err, actions.ErrConnBroken) {
		t.Fatalf("sweepVanished = %v, want the broken connection", err)
	}
	if queued(t, st) != 3 {
		t.Fatal("the sweep dropped ops without a listing")
	}
}

// seedFreshMkdir queues the create of a directory the server never held, with its pending
// baseline, and does not create it on disk.
func seedFreshMkdir(t *testing.T, st *store.Store, dir string) {
	t.Helper()
	if err := st.PutBaseline(7, dir, store.Baseline{FileType: "dir", State: store.StatePending}); err != nil {
		t.Fatalf("seed dir baseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{Type: store.OpMkdir, Direction: store.DirOutbound, ViewID: 7, Path: dir}); err != nil {
		t.Fatalf("Enqueue mkdir: %v", err)
	}
}

// TestVanishedMkdirIsNotCreatedOnTheServer pins the root cause of the live backlog: a queued
// mkdir of a directory the user deleted used to be created on the server anyway, so every
// never-uploaded file beneath it had a live server parent to be probed against. It is dropped,
// with its pending baseline, and the server is never asked.
func TestVanishedMkdirIsNotCreatedOnTheServer(t *testing.T) {
	c := &pushClient{}
	e, st := sweepEngine(t, c)
	seedFreshMkdir(t, st, "a")
	_ = e.drainQueue(context.Background())
	if len(c.mkdirs) != 0 {
		t.Fatalf("created %d directories on the server for a directory gone from disk", len(c.mkdirs))
	}
	if queued(t, st) != 0 {
		t.Fatal("the vanished mkdir is still queued")
	}
	if _, err := st.GetBaseline(7, "a"); !isNotFound(err) {
		t.Errorf("the vanished mkdir kept its pending baseline: %v", err)
	}
}

// TestSweepDropsAVanishedMkdirWithItsFiles pins the bulk path for the same shape: the mkdir and
// the never-uploaded files beneath it go together, the files proved absent by the listing of the
// nearest ancestor the server holds, which omits the directory.
func TestSweepDropsAVanishedMkdirWithItsFiles(t *testing.T) {
	c := &pushClient{
		listErrByPath: map[string]error{"a/b": actions.ErrPathError},
		listResult:    map[string][]actions.Node{"a": {{Name: "other", FileID: "o"}}},
	}
	e, st := sweepEngine(t, c)
	seedFreshMkdir(t, st, "a/b")
	seedFreshCreates(t, st, "a/b", 5)
	if err := e.sweepVanished(context.Background()); err != nil {
		t.Fatalf("sweepVanished: %v", err)
	}
	if left := queued(t, st); left != 0 {
		t.Fatalf("%d ops left; want the vanished mkdir and its files all dropped", left)
	}
	if len(c.mkdirs) != 0 || len(c.queryNodeCalls) != 0 {
		t.Errorf("asked the server %d mkdirs and %d probes; want none", len(c.mkdirs), len(c.queryNodeCalls))
	}
}

// TestSweepDoesNotReadATimeoutAsAnAbsentParent pins the absent-parent proof: a directory that
// path-errors while its parent still lists it is a timeout, and its files stay queued.
func TestSweepDoesNotReadATimeoutAsAnAbsentParent(t *testing.T) {
	c := &pushClient{
		listErrByPath: map[string]error{"a/b": actions.ErrPathError},
		listResult:    map[string][]actions.Node{"a": {{Name: "b", FileID: "d", IsDir: true}}},
	}
	e, st := sweepEngine(t, c)
	seedFreshCreates(t, st, "a/b", 3)
	if err := e.sweepVanished(context.Background()); err != nil {
		t.Fatalf("sweepVanished: %v", err)
	}
	if queued(t, st) != 3 {
		t.Fatal("the sweep read a path-erroring directory its parent still lists as absent")
	}
}

// TestVanishedMkdirOverAPeerDirectoryIsNotDropped pins the review finding: a cold start skips a
// path a queued op owns, so a vanished mkdir whose path a peer's directory occupies is not dropped
// unseen - it takes the ordinary path, which adopts the directory it finds.
func TestVanishedMkdirOverAPeerDirectoryIsNotDropped(t *testing.T) {
	c := &pushClient{listResult: map[string][]actions.Node{viewRootPath: {{Name: "a", FileID: "peer", IsDir: true}}}}
	e, st := sweepEngine(t, c)
	seedFreshMkdir(t, st, "a")
	_ = e.drainQueue(context.Background())
	if len(c.mkdirs) != 1 {
		t.Fatalf("mkdir calls = %d; want the ordinary path taken for an occupied path", len(c.mkdirs))
	}
}

// TestSweepKeepsFilesUnderAKeptMkdir pins the FIFO dependency: when the sweep keeps a vanished
// mkdir (a peer's directory occupies its path), the files queued beneath it stay queued too, even
// though their own leaves are absent.
func TestSweepKeepsFilesUnderAKeptMkdir(t *testing.T) {
	c := &pushClient{listResult: map[string][]actions.Node{
		"a":   {{Name: "b", FileID: "peer", IsDir: true}},
		"a/b": {},
	}}
	e, st := sweepEngine(t, c)
	seedFreshMkdir(t, st, "a/b")
	seedFreshCreates(t, st, "a/b", 3)
	if err := e.sweepVanished(context.Background()); err != nil {
		t.Fatalf("sweepVanished: %v", err)
	}
	if left := queued(t, st); left != 4 {
		t.Fatalf("%d ops left; want the kept mkdir and all 3 files beneath it", left)
	}
}

// TestVanishedMkdirUnderAHugeParentTakesTheOrdinaryPath pins the r21 review finding: a parent past
// the listing bound proves nothing, and the mkdir must not wait on a proof it can never get.
func TestVanishedMkdirUnderAHugeParentTakesTheOrdinaryPath(t *testing.T) {
	big := make([]actions.Node, vanishedSweepMaxChildren)
	for i := range big {
		big[i] = actions.Node{Name: fmt.Sprintf("n%d", i), FileID: fmt.Sprintf("id%d", i)}
	}
	c := &pushClient{listResult: map[string][]actions.Node{viewRootPath: big}}
	e, st := sweepEngine(t, c)
	seedFreshMkdir(t, st, "a")
	_ = e.drainQueue(context.Background())
	if len(c.mkdirs) != 1 {
		t.Fatalf("mkdir calls = %d; want the ordinary path when the listing proves nothing", len(c.mkdirs))
	}
}
