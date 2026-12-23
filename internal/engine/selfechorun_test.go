package engine

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

func echo(sync int64, action, id, path string) actions.Event {
	return actions.Event{SyncID: sync, Action: action, FileID: id, Path: path, CommitterSessionID: "self"}
}

// TestSelfEchoRunIsOneTransaction pins the cost: a run of echoes commits once, however long.
func TestSelfEchoRunIsOneTransaction(t *testing.T) {
	e, st := newReconcileEngine(t, "self")
	batches := countBatches(e)
	st.TakeWriteStats()
	var evs []actions.Event
	for i := range 50 {
		evs = append(evs, echo(int64(i+1), "create", fmt.Sprintf("id%d", i), fmt.Sprintf("f%d", i)))
	}
	if _, cur, err := e.reconcile(5, evs, 0); err != nil || cur != 50 {
		t.Fatalf("reconcile = cursor %d, %v; want 50, nil", cur, err)
	}
	if n := st.TakeWriteStats().Count; *batches != 1 || n != 1 {
		t.Errorf("batches = %d, write transactions = %d; want 1 and 1", *batches, n)
	}
	for i := range 50 {
		if b, err := st.GetBaseline(5, fmt.Sprintf("f%d", i)); err != nil || b.State != store.StateSynced {
			t.Fatalf("f%d = %+v, %v; want synced", i, b, err)
		}
	}
}

// TestSelfEchoRunKeepsOrder pins that a run sees its own earlier writes and is applied before the
// event that ends it.
func TestSelfEchoRunKeepsOrder(t *testing.T) {
	e, st := newReconcileEngine(t, "self")
	batches := countBatches(e)
	ops, _, err := e.reconcile(5, []actions.Event{
		echo(1, "create", "a1", "a"),
		echo(2, "delete", "a1", "a"),
		echo(3, "create", "a2", "a"), // the path's next node
		echo(4, "delete", "a1", "a"), // a late echo that must not drop it
		echo(5, "create", "m", "from"),
		{SyncID: 6, Action: "move", FileID: "m", FromPath: "from", Path: "to", CommitterSessionID: "self"},
		echo(7, "create", "r", "r"),
		{SyncID: 8, Action: "delete", FileID: "r", Path: "r", CommitterSessionID: "peer"},
		echo(9, "create", "z", "z"),
	}, 0)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if *batches != 3 {
		t.Errorf("batches = %d, want 3 (a move and a peer's event each end a run)", *batches)
	}
	for path, id := range map[string]string{"a": "a2", "to": "m", "z": "z"} {
		if b, err := st.GetBaseline(5, path); err != nil || b.FileID != id {
			t.Errorf("%s = %+v, %v; want node %s", path, b, err, id)
		}
	}
	if _, err := st.GetBaseline(5, "from"); !isNotFound(err) {
		t.Errorf("the move's source is still tracked: %v", err)
	}
	if len(ops) != 1 || ops[0].Type != store.OpRemove || ops[0].Path != "r" {
		t.Fatalf("ops = %+v, want the peer's remove of r", ops)
	}
	if b, err := st.GetBaseline(5, "r"); err != nil || b.State != store.StatePending {
		t.Errorf("r = %+v, %v; want pending: the peer's delete came after our echo", b, err)
	}
}

// TestSelfEchoRunIsAtomic pins that a failed run writes nothing and leaves the cursor, so the page
// is replayed whole.
func TestSelfEchoRunIsAtomic(t *testing.T) {
	e, st := newReconcileEngine(t, "self")
	inner, boom := e.batchStore, errors.New("boom")
	e.batchStore = func(fn func(*store.Batch) error) error {
		return inner(func(b *store.Batch) error {
			if err := fn(b); err != nil {
				return err
			}
			return boom
		})
	}
	evs := []actions.Event{echo(4, "create", "a", "a"), echo(5, "create", "b", "b")}
	if _, cur, err := e.reconcile(5, evs, 3); !errors.Is(err, boom) || cur != 3 {
		t.Fatalf("reconcile = cursor %d, %v; want 3, boom", cur, err)
	}
	if _, err := st.GetBaseline(5, "a"); !isNotFound(err) {
		t.Errorf("a failed run left a record: %v", err)
	}
	e.batchStore = inner
	if _, cur, err := e.reconcile(5, evs, 3); err != nil || cur != 5 {
		t.Fatalf("replay = cursor %d, %v; want 5, nil", cur, err)
	}
}

// BenchmarkSelfEchoPage folds a 2000-event page of our own echoes over tracked files, one
// transaction per event against one per run.
func BenchmarkSelfEchoPage(b *testing.B) {
	const files, page = 100_000, 2_000
	for _, each := range []bool{true, false} {
		b.Run(map[bool]string{true: "each", false: "run"}[each], func(b *testing.B) {
			st, err := store.Open(filepath.Join(b.TempDir(), "state.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = st.Close() })
			name := func(i int) string { return fmt.Sprintf("dir%04d/some/longer/path/file%06d.txt", i%997, i) }
			if err := st.Batch(func(w *store.Batch) error {
				for i := range files {
					if err := w.PutBaseline(5, name(i), store.Baseline{FileID: fmt.Sprint(i), LocalHash: "h", ServerHash: "h", State: store.StateSynced}); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			e := &Engine{store: st, batchStore: st.Batch, log: discardLogger()}
			b.ResetTimer()
			for n := range b.N {
				evs := make([]actions.Event, page)
				for i := range evs {
					f := (n*page + i) * 7919 % files
					evs[i] = echo(int64(n*page+i+1), "modify", fmt.Sprint(f), name(f))
				}
				if !each {
					if err := e.applySelfEchoes(5, evs); err != nil {
						b.Fatal(err)
					}
					continue
				}
				for _, ev := range evs {
					if err := e.applySelfEcho(st, 5, ev); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(b.N*page)/b.Elapsed().Seconds(), "events/s")
		})
	}
}
