package store

import "testing"

// TestTakeWriteStatsCountsAndResets pins the write-cost counters the drain timing line reads:
// every write transaction is counted once, the costs are non-negative, and a take resets them.
func TestTakeWriteStatsCountsAndResets(t *testing.T) {
	s, _ := openTemp(t)
	s.TakeWriteStats() // drop whatever Open's bootstrap wrote
	for _, p := range []string{"a", "b", "c"} {
		if _, err := s.Enqueue(sampleOp(p)); err != nil {
			t.Fatalf("Enqueue %q: %v", p, err)
		}
	}
	w := s.TakeWriteStats()
	if w.Count != 3 {
		t.Fatalf("Count = %d, want 3", w.Count)
	}
	if w.Wait < 0 || w.Run < 0 || w.Commit <= 0 || w.MaxCommit <= 0 || w.MaxCommit > w.Commit {
		t.Fatalf("implausible costs %+v", w)
	}
	if again := s.TakeWriteStats(); again.Count != 0 || again.Commit != 0 {
		t.Fatalf("second take = %+v, want zero", again)
	}
}
