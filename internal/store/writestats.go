package store

import (
	"sync/atomic"
	"time"
)

// WriteStats splits the store's write transactions since the last TakeWriteStats into their
// three costs: waiting for bbolt's single writer lock, running the caller's mutation, and the
// commit (page writes and the fsync). The drain timing line reports them, so a drain bound by
// its per-op commits says so instead of hiding inside the apply time.
type WriteStats struct {
	Count                      int64
	Wait, Run, Commit          time.Duration
	MaxWait, MaxRun, MaxCommit time.Duration
}

// writeStats is the lock-free accumulator behind WriteStats.
type writeStats struct {
	count                      atomic.Int64
	wait, run, commit          atomic.Int64
	maxWait, maxRun, maxCommit atomic.Int64
}

func storeMax(m *atomic.Int64, v int64) {
	for {
		cur := m.Load()
		if v <= cur || m.CompareAndSwap(cur, v) {
			return
		}
	}
}

// record adds one write transaction: entered at start, its callback ran from in to out, and
// it returned at done. A transaction whose callback never ran (bbolt refused it up front) is
// not counted.
func (w *writeStats) record(start, in, out, done time.Time) {
	if in.IsZero() {
		return
	}
	wait, run, commit := int64(in.Sub(start)), int64(out.Sub(in)), int64(done.Sub(out))
	w.count.Add(1)
	w.wait.Add(wait)
	w.run.Add(run)
	w.commit.Add(commit)
	storeMax(&w.maxWait, wait)
	storeMax(&w.maxRun, run)
	storeMax(&w.maxCommit, commit)
}

// TakeWriteStats returns the write-transaction costs accumulated since the previous call and
// resets them. The fields are swapped one by one, so a transaction finishing mid-call may split
// across two results; the numbers are a trend for a log line, not an audit.
func (s *Store) TakeWriteStats() WriteStats {
	w := &s.writes
	return WriteStats{
		Count:     w.count.Swap(0),
		Wait:      time.Duration(w.wait.Swap(0)),
		Run:       time.Duration(w.run.Swap(0)),
		Commit:    time.Duration(w.commit.Swap(0)),
		MaxWait:   time.Duration(w.maxWait.Swap(0)),
		MaxRun:    time.Duration(w.maxRun.Swap(0)),
		MaxCommit: time.Duration(w.maxCommit.Swap(0)),
	}
}
