package store

// Group commit for finished removes.
//
// A remove used to end in two transactions, its baseline's drop and its queue ack, and bolt
// commits one transaction at a time with an fsync each: measured at 4.3 ms per commit, that capped
// a mass delete at about 115 removes per second whatever the server could do. SettleRemove puts
// both writes in one transaction and shares it between the removes that finish together. Nobody
// waits for company: whoever finds no commit running starts one, and the calls arriving meanwhile
// form the next. A call still returns only once its own writes are durable.

import (
	"fmt"
	"sync"

	bolt "go.etcd.io/bbolt"
)

// settleCall is one remove waiting for its commit. done and err are guarded by settleGroup.lead.
type settleCall struct {
	viewID uint64
	path   string
	seq    uint64
	done   bool
	err    error
}

// settleGroup collects the calls the next shared transaction will carry.
type settleGroup struct {
	lead    sync.Mutex // held by the call committing for the others
	mu      sync.Mutex // guards pending
	pending []*settleCall
}

// SettleRemove records a remove the server has performed: it drops the baseline at viewID/path
// (DeleteBaseline) and acks the queued op seq (Ack), both or neither. Concurrent calls share a
// transaction. A shared transaction that fails is retried call by call, so one bad record fails
// only its own remove.
func (s *Store) SettleRemove(viewID uint64, path string, seq uint64) error {
	// Checked before the lead lock, not only in update: a Batch closure waiting here for a leader
	// that itself waits for the closure's transaction would hang silently (reentrancy.go).
	s.batch.check("a write")
	g := &s.settles
	c := &settleCall{viewID: viewID, path: path, seq: seq}
	g.mu.Lock()
	g.pending = append(g.pending, c)
	g.mu.Unlock()

	g.lead.Lock()
	defer g.lead.Unlock()
	if c.done {
		return c.err // an earlier leader carried it
	}
	g.mu.Lock()
	group := g.pending
	g.pending = nil
	g.mu.Unlock()
	err := s.settleTogether(group)
	for _, m := range group {
		if err != nil && len(group) > 1 {
			m.err = s.settleTogether([]*settleCall{m})
		} else {
			m.err = err
		}
		m.done = true
	}
	return c.err
}

// settleTogether runs the calls' writes in one transaction.
func (s *Store) settleTogether(group []*settleCall) error {
	return s.update(func(tx *bolt.Tx) error {
		for _, c := range group {
			if err := deleteBaselineTx(tx, c.viewID, c.path); err != nil {
				return err
			}
			if err := ackTx(tx, c.seq); err != nil {
				return fmt.Errorf("store: settle remove %d/%q: %w", c.viewID, c.path, err)
			}
		}
		return nil
	})
}
