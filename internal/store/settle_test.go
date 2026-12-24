package store

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// settleFixture queues n removes, each with its baseline, and returns their seqs.
func settleFixture(tb testing.TB, s *Store, n int) []uint64 {
	tb.Helper()
	seqs := make([]uint64, n)
	if err := s.Batch(func(b *Batch) error {
		for i := range seqs {
			p := fmt.Sprintf("d/f%d", i)
			if err := b.PutBaseline(1, p, Baseline{FileID: fmt.Sprintf("n%d", i)}); err != nil {
				return err
			}
			var err error
			if seqs[i], err = b.Enqueue(Op{Type: OpRemove, Direction: DirOutbound, ViewID: 1, Path: p}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		tb.Fatalf("seed: %v", err)
	}
	return seqs
}

// TestSettleRemoveSharesOneCommit pins the group commit: removes that arrive while another holds
// the lead land in one transaction, each with its baseline, index entry and queued op gone.
func TestSettleRemoveSharesOneCommit(t *testing.T) {
	s, _ := openTemp(t)
	const n = 12
	seqs := settleFixture(t, s, n)
	s.TakeWriteStats()

	s.settles.lead.Lock() // a commit is under way
	var wg sync.WaitGroup
	for i, seq := range seqs {
		wg.Go(func() {
			if err := s.SettleRemove(1, fmt.Sprintf("d/f%d", i), seq); err != nil {
				t.Errorf("SettleRemove %d: %v", i, err)
			}
		})
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		s.settles.mu.Lock()
		waiting := len(s.settles.pending)
		s.settles.mu.Unlock()
		if waiting == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d removes joined the group", waiting, n)
		}
	}
	s.settles.lead.Unlock()
	wg.Wait()

	if got := s.TakeWriteStats().Count; got != 1 {
		t.Errorf("%d removes took %d commits, want 1", n, got)
	}
	if left, err := s.PendingLen(); err != nil || left != 0 {
		t.Errorf("%d ops still queued (%v)", left, err)
	}
	for i := range n {
		if _, err := s.GetBaseline(1, fmt.Sprintf("d/f%d", i)); err == nil {
			t.Errorf("baseline %d survived", i)
		}
		if _, err := s.PathByID(1, fmt.Sprintf("n%d", i)); err == nil {
			t.Errorf("index entry %d survived", i)
		}
	}
}

// TestSettleRemoveReportsAFailedCommit pins that nobody in a group is told its remove is settled
// when nothing was committed.
func TestSettleRemoveReportsAFailedCommit(t *testing.T) {
	s, _ := openTemp(t)
	seqs := settleFixture(t, s, 4)
	if err := s.db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	s.settles.lead.Lock()
	var wg sync.WaitGroup
	for i, seq := range seqs {
		wg.Go(func() {
			if err := s.SettleRemove(1, fmt.Sprintf("d/f%d", i), seq); err == nil {
				t.Errorf("remove %d reported settled on a closed database", i)
			}
		})
	}
	time.Sleep(20 * time.Millisecond)
	s.settles.lead.Unlock()
	wg.Wait()
}

// TestSettleRemoveInsideABatchPanics pins the reentrancy guard ahead of the lead lock.
func TestSettleRemoveInsideABatchPanics(t *testing.T) {
	s, _ := openTemp(t)
	defer func() {
		if recover() == nil {
			t.Error("no panic; a settle inside a Batch deadlocks")
		}
	}()
	_ = s.Batch(func(*Batch) error { return s.SettleRemove(1, "a", 1) })
}

// BenchmarkSettleRemove compares the old two commits per remove with the shared one, at the
// default install's 12 concurrent applies.
func BenchmarkSettleRemove(b *testing.B) {
	for _, bc := range []struct {
		name   string
		settle func(s *Store, path string, seq uint64) error
	}{
		{"separate", func(s *Store, path string, seq uint64) error {
			if err := s.DeleteBaseline(1, path); err != nil {
				return err
			}
			return s.Ack(seq)
		}},
		{"shared", func(s *Store, path string, seq uint64) error { return s.SettleRemove(1, path, seq) }},
	} {
		b.Run(bc.name, func(b *testing.B) {
			s := planBenchStore(b)
			seqs := settleFixture(b, s, b.N)
			next := make(chan int)
			var wg sync.WaitGroup
			b.ResetTimer()
			for range 12 {
				wg.Go(func() {
					for i := range next {
						if err := bc.settle(s, fmt.Sprintf("d/f%d", i), seqs[i]); err != nil {
							b.Error(err)
						}
					}
				})
			}
			for i := range b.N {
				next <- i
			}
			close(next)
			wg.Wait()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "removes/s")
		})
	}
}
