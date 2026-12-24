package engine

// This file bounds how long one drain keeps the loop to itself.
//
// The loop scans the disk, drains the queue and polls the server, in that order, on one
// goroutine. A drain that ran the whole backlog first therefore left the client blind for as long
// as the backlog lasted: hours, after a mass local delete, in which neither a new local file nor a
// peer's change was even noticed. So a pass over the queue runs in time SLICES. When a slice is
// spent and work remains, the drain returns, the loop scans and pulls (pullChanges, not the
// long poll, which would hold), and the next drain RESUMES the same pass.
//
// Noticing a change is half of it: it is enqueued behind the backlog. The resumed drain therefore
// first runs the FRESH lane - the ops enqueued since the slice yielded - ahead of the backlog, but
// only those no older queued op overlaps. The order the serialisation invariant fixes
// (serialize.go) is the order of overlapping ops, and that order is kept; independent ops were
// never ordered against each other.
//
// What a resumed pass carries over is its cursor, its end and the dead outputs, and
// the last outlive the pass (drainResume.earlier). The blocked keys are rebuilt from the queue
// itself: every op still queued at or below the cursor is one an earlier slice left, so its keys
// are exactly the blocked set, whatever the scan and the poll did to the queue in between.

import (
	"context"
	"slices"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

const (
	// drainSliceMin is the shortest slice; see startDrainSlice.
	drainSliceMin = 5 * time.Minute
	// drainSliceMax is the longest slice worth its delay in noticing a change; only a gap long
	// enough for drainSliceShare to ask for more exceeds it.
	drainSliceMax = 10 * time.Minute
	// drainSliceWant is how many gaps a slice should last, up to drainSliceMax: the scan and the
	// pull then take a sixth of the time.
	drainSliceWant = 5
	// drainSliceShare is how many gaps a slice lasts at least, however long the gap: the scan and
	// the pull never take more than a third of the time.
	drainSliceShare = 2
	// pullBudget bounds one gap's event pull, so that a log far behind does not stop the queue for
	// as long as reading it to the end takes.
	pullBudget = 2 * time.Minute
	// freshLaneMax bounds the ops one resume considers for the fresh lane; the rest keep their
	// place in the queue.
	freshLaneMax = 10_000
	// queuedPage is how many ops eachQueuedUpTo reads at a time.
	queuedPage = 4_096
)

// drainSliceState is the running slice and the pass an exhausted one left unfinished.
type drainSliceState struct {
	end  time.Time     // when the running slice is spent; zero = unbounded
	gap  time.Duration // how long the scan and the pull between the last two slices took
	owed *drainResume  // nil = the next drain starts a new pass and nothing is fresh
	// pullFrom is the view the next gap's event pull starts with.
	pullFrom int64
}

// drainResume is where an unfinished pass goes on.
type drainResume struct {
	newPass  bool        // the pass ended with newer ops unvisited: start another from the head
	afterSeq uint64      // the last op the pass has visited
	passEnd  uint64      // the last op of the pass, fixed when it first yielded
	tail     uint64      // the newest op when it yielded: anything later is fresh
	dead     deadOutputs // doom marks of the pass (executor.go)
	earlier  []deadUpTo  // marks earlier passes left, each with its own reach
	at       time.Time   // when it yielded
}

// deadUpTo is the doom marks of a pass that ended after visiting upTo. The feeders they name have
// left the queue for good, so an op past upTo, which that pass never reached, must still see them;
// an op before it was already ordered ahead of those feeders and must not.
type deadUpTo struct {
	upTo  uint64
	marks deadOutputs
}

// drainOwed reports whether the last drain left ops it has not visited.
func (e *Engine) drainOwed() bool { return e.drainSlice.owed != nil }

// drainSliceSpent reports whether the running slice has used its time. A streaming cold start is
// never sliced: it interleaves its own work between windows (coldIngest).
func (e *Engine) drainSliceSpent() bool { return e.drainSliceSpentIn(0) }

// drainSliceSpentIn reports whether the running slice will have used its time d from now.
func (e *Engine) drainSliceSpentIn(d time.Duration) bool {
	return e.coldIngest == nil && !e.drainSlice.end.IsZero() && !e.now().Add(d).Before(e.drainSlice.end)
}

func (e *Engine) startDrainSlice() {
	e.drainSlice.end = e.now().Add(drainSliceLen(e.drainSlice.gap))
}

// drainSliceLen is how long a slice lasts when the gap before it took gap.
func drainSliceLen(gap time.Duration) time.Duration {
	return max(drainSliceMin, min(drainSliceWant*gap, drainSliceMax), drainSliceShare*gap)
}

// takeDrainResume returns the pass to resume, if any, and clears it: a drain that fails before it
// yields again leaves nothing owed, and the next one starts a new pass from the queue's head.
func (e *Engine) takeDrainResume() *drainResume {
	r := e.drainSlice.owed
	e.drainSlice.owed = nil
	if r == nil {
		return nil
	}
	if e.coldIngest != nil {
		// A cold start's own pass begins at the head, but owes the same doom marks.
		return r.next()
	}
	e.drainSlice.gap = e.now().Sub(r.at)
	return r
}

// next returns the pass that follows r from the head of the queue, owing the marks r leaves.
func (r *drainResume) next() *drainResume {
	n := &drainResume{newPass: true, earlier: r.earlier}
	switch {
	case r.afterSeq == 0:
		n.dead = r.dead // only the fresh lane ran: its marks have nothing to wait for
	case len(r.dead.keys) > 0:
		n.earlier = append(n.earlier, deadUpTo{upTo: r.afterSeq, marks: r.dead})
	}
	return n
}

// pageLimit is the last op the pass's next window may hold: its end, or before that the nearest
// point where an earlier pass's marks start to count. 0 = no limit.
func (r *drainResume) pageLimit() uint64 {
	limit := r.passEnd
	for _, d := range r.earlier {
		if limit == 0 || d.upTo < limit {
			limit = d.upTo
		}
	}
	return limit
}

// advance moves the pass past seq, taking over the earlier marks whose reach begins there.
func (r *drainResume) advance(seq uint64) {
	r.afterSeq = seq
	var ahead []deadUpTo
	for _, d := range r.earlier {
		if d.upTo <= seq {
			r.dead.merge(d.marks)
		} else {
			ahead = append(ahead, d)
		}
	}
	r.earlier = ahead
}

// marked reports whether any pass left a doom mark for the node.
func (r *drainResume) marked(fileID string) bool {
	return len(r.dead.keys[fileID]) > 0 ||
		slices.ContainsFunc(r.earlier, func(d deadUpTo) bool { return len(d.marks.keys[fileID]) > 0 })
}

// merge adds other's marks to d.
func (d *deadOutputs) merge(other deadOutputs) {
	for id, keys := range other.keys {
		for k := range keys {
			d.add(id, k)
		}
	}
}

// yieldDrain records what the pass leaves unvisited, if anything. The first yield fixes the pass's
// end: without one, ops arriving faster than they drain would keep one pass going forever, and the
// ops it failed would never see the next.
func (e *Engine) yieldDrain(r drainResume) error {
	tail, err := e.store.LastQueuedSeq()
	if err != nil {
		return err
	}
	visited := r.afterSeq
	if tail <= visited {
		return nil
	}
	r.newPass = false
	switch {
	case r.passEnd == 0:
		r.passEnd = tail
	case visited >= r.passEnd:
		r = *r.next()
	}
	r.tail, r.at = tail, e.now()
	e.drainSlice.owed = &r
	e.log.Info("engine: pausing the queue to look for new changes; it resumes after that",
		"visited_up_to", visited, "newest", tail)
	return nil
}

// eachQueuedUpTo calls fn for every op queued at or below last, in order. It reads the queue a
// page at a time, so fn may read the store (a scan's own read transaction must not nest another)
// and a large backlog is never held whole.
func (e *Engine) eachQueuedUpTo(ctx context.Context, last uint64, fn func(store.QueuedOp) error) error {
	for after := uint64(0); after < last; {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := e.store.PendingOpsNFrom(after, queuedPage)
		if err != nil || len(page) == 0 {
			return err
		}
		for _, qo := range page {
			if qo.Seq > last {
				return nil
			}
			if err := fn(qo); err != nil {
				return err
			}
		}
		after = page[len(page)-1].Seq
	}
	return nil
}

// resumeDrain runs the fresh lane of a resumed pass and returns the keys its earlier slices left
// blocked. laneErr is a fresh op's failure, which the pass outlives; err means the blocked keys are
// unknown, and the pass must not go on without them.
func (e *Engine) resumeDrain(ctx context.Context, r *drainResume) (blocked blockedKeys, laneErr, err error) {
	if e.coldIngest != nil {
		return blockedKeys{}, nil, nil // a pass from the head, with no lane ahead of it
	}
	if laneErr = e.drainFresh(ctx, r); laneErr != nil && isTerminal(laneErr) {
		return blockedKeys{}, nil, laneErr
	}
	dirs := make(map[uint64]string)
	err = e.eachQueuedUpTo(ctx, r.afterSeq, func(qo store.QueuedOp) error {
		blocked.add(e.opSerializeKeys(e.viewDir(qo.ViewID, dirs), qo.Op))
		return nil
	})
	return blocked, laneErr, err
}

// drainFresh applies the ops enqueued since the pass yielded that no older queued op overlaps, in
// their own order. The others, and those that fail, stay queued for a pass to reach.
//
// Only runnable ops reach the scheduler: it also dooms renames behind a dead feeder and settles
// dead marks, and an op merely held back must take part in neither. The lane keeps its own dead
// marks for the same reason, and adds them to the pass's when it is done.
func (e *Engine) drainFresh(ctx context.Context, r *drainResume) error {
	fresh, err := e.store.PendingOpsNFrom(r.tail, freshLaneMax)
	if err != nil || len(fresh) == 0 {
		return err
	}
	run, err := e.freshRunnable(ctx, fresh, r)
	if err != nil {
		return err
	}
	var (
		firstErr error
		blocked  blockedKeys
		dead     deadOutputs
	)
	start := e.now()
	ran := 0
	for ran < len(run) && ctx.Err() == nil && e.now().Sub(start) < drainSliceMin {
		end := min(ran+max(e.limits.DrainBatch, 1), len(run))
		if derr := e.drainBatch(ctx, run[ran:end], &blocked, &dead); derr != nil {
			if isTerminal(derr) {
				return derr
			}
			if firstErr == nil {
				firstErr = derr
			}
		}
		ran = end
	}
	r.dead.merge(dead)
	e.log.Info("engine: ran new changes ahead of the backlog",
		"new", len(fresh), "ran", ran, "behind_older_ops", len(fresh)-len(run),
		"elapsed", e.now().Sub(start).Round(time.Millisecond))
	return firstErr
}

// nodeKey names a server node within a view.
type nodeKey struct {
	view uint64
	id   string
}

// freshRunnable returns the fresh ops nothing must run before: no op at or below r.tail overlaps
// them, nor does a fresh op held back ahead of them, and the pass holds no dead mark for their
// node (whether that dooms them depends on what the backlog still places).
//
// Overlap here is wider than the scheduler's, because the two ops may be hours apart instead of
// one window: besides the declared paths it compares the path each node is CURRENTLY indexed at,
// which several inbound applies also touch (serialize.go's accepted gap), and it treats two ops
// naming the same node as overlapping wherever their paths point.
func (e *Engine) freshRunnable(ctx context.Context, fresh []store.QueuedOp, r *drainResume) ([]store.QueuedOp, error) {
	dirs := make(map[uint64]string)
	keysOf := func(qo store.QueuedOp) ([]string, error) {
		dir := e.viewDir(qo.ViewID, dirs)
		keys := serializeKeys(dir, qo.Op)
		if qo.FileID == "" {
			return keys, nil
		}
		cur, err := e.store.PathByID(qo.ViewID, qo.FileID)
		switch {
		case isNotFound(err):
			return keys, nil
		case err != nil:
			return nil, err
		}
		return append(keys, cleanKey(dir, cur)), nil
	}
	var index blockedKeys // the fresh ops' keys, to pick out the older ops that matter
	freshKeys := make([][]string, len(fresh))
	freshNodes := make(map[nodeKey]bool)
	for i, qo := range fresh {
		keys, err := keysOf(qo)
		if err != nil {
			return nil, err
		}
		freshKeys[i] = keys
		index.add(keys)
		if qo.FileID != "" {
			freshNodes[nodeKey{qo.ViewID, qo.FileID}] = true
		}
	}
	var held blockedKeys // keys of every op that must run first and has not
	heldNodes := make(map[nodeKey]bool)
	err := e.eachQueuedUpTo(ctx, r.tail, func(qo store.QueuedOp) error {
		keys := serializeKeys(e.viewDir(qo.ViewID, dirs), qo.Op)
		if qo.Direction == store.DirInbound {
			var err error
			if keys, err = keysOf(qo); err != nil {
				return err
			}
		}
		if index.conflicts(keys) {
			held.add(keys)
		}
		if k := (nodeKey{qo.ViewID, qo.FileID}); qo.FileID != "" && freshNodes[k] {
			heldNodes[k] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var run []store.QueuedOp
	for i, qo := range fresh {
		node := nodeKey{qo.ViewID, qo.FileID}
		hold := held.conflicts(freshKeys[i])
		if qo.FileID != "" {
			hold = hold || heldNodes[node] || r.marked(qo.FileID)
		}
		if !hold {
			run = append(run, qo)
			continue
		}
		held.add(freshKeys[i])
		if qo.FileID != "" {
			heldNodes[node] = true
		}
	}
	return run, nil
}

// pullChanges is the poll of a cycle whose drain yielded: it pulls each subscribed view's events
// from its own cursor and queues them, without the long poll that would hold the loop, and
// without a drain of its own - the resumed one runs them first. It reads for pullBudget at
// most, over all views; the per-page cursor carries the rest to the next gap, which starts with the
// view after the last one reached, so a busy view cannot keep the others from being read.
func (e *Engine) pullChanges(ctx context.Context) error {
	subs, err := e.pollSubscriptions(ctx)
	if err != nil {
		return err
	}
	first := max(0, slices.IndexFunc(subs, func(s actions.Subscription) bool { return s.ViewID >= e.drainSlice.pullFrom }))
	until := e.now().Add(pullBudget)
	for i := range subs {
		if i > 0 && !e.now().Before(until) {
			break
		}
		s := subs[(first+i)%len(subs)]
		e.drainSlice.pullFrom = subs[(first+i+1)%len(subs)].ViewID
		if err := e.pullView(ctx, uint64(s.ViewID), until); err != nil { // #nosec G115 -- a view_id is a non-negative identifier
			if isTerminal(err) {
				return err
			}
			e.log.Warn("engine: pulling a view's changes failed; it is retried after the next slice",
				"view", s.ViewID, "err", err)
		}
	}
	return nil
}
