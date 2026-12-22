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
