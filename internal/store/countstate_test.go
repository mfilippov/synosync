package store

import (
	"errors"
	"slices"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// TestCountBaselinesInStateCountsOnlyThatState pins the status unresolved count's cheap
// walk: it counts exactly the view's records in the state, is not fooled by the state's
// literal appearing in another field, reports an undecodable candidate as skipped, stays in
// its own view, and stops when check fails.
func TestCountBaselinesInStateCountsOnlyThatState(t *testing.T) {
	s, _ := openTemp(t)
	put := func(view uint64, path string, b Baseline) {
		t.Helper()
		if err := s.PutBaseline(view, path, b); err != nil {
			t.Fatalf("PutBaseline %q: %v", path, err)
		}
	}
	put(1, "a", Baseline{State: StateConflict})
	put(1, "b", Baseline{State: StateSynced})
	put(1, "c", Baseline{State: StateSynced, LocalHash: string(StateConflict)}) // literal in another field
	put(1, "d", Baseline{State: StatePending})
	put(1, "e", Baseline{State: StateConflict})
	put(2, "f", Baseline{State: StateConflict}) // another view
	if err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketFiles)
		if err := b.Put(append(viewPrefix(1), "x-candidate"...), []byte(`{"state":"conflict"`)); err != nil {
			return err
		}
		return b.Put(append(viewPrefix(1), "y-other"...), []byte(`{corrupt`))
	}); err != nil {
		t.Fatalf("plant corrupt records: %v", err)
	}

	n, skipped, err := s.CountBaselinesInState(1, StateConflict, func() error { return nil })
	if err != nil {
		t.Fatalf("CountBaselinesInState: %v", err)
	}
	if n != 2 || !slices.Equal(skipped, []string{"x-candidate"}) {
		t.Fatalf("CountBaselinesInState = %d, skipped %v; want 2, [x-candidate]", n, skipped)
	}

	stop := errors.New("stop")
	if _, _, err := s.CountBaselinesInState(1, StateConflict, func() error { return stop }); !errors.Is(err, stop) {
		t.Fatalf("CountBaselinesInState with a failing check = %v, want %v", err, stop)
	}
}
