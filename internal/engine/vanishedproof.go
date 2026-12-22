package engine

// This file carries the vanished-create sweep's server-side proof (vanishedsweep.go): which of
// its candidates have nothing on the server at their path.
//
// It asks from the TOP down. A directory its parent's complete listing omits is absent, and so is
// everything beneath it, with no turn of its own; only a directory the parent does list is listed
// in turn. Asking each directory first and climbing on failure cost one failing listing per
// absent directory - 86 000 of them for one deleted tree, where the server held two of the
// parents.
//
// That makes one omission answer for a whole subtree, so the omission is not taken on one
// observation. The topmost missing directory (the ROOT of the absence) is also probed by path,
// which no truncated listing can hide it from, and both observations are repeated at least
// absenceStreakMinAge apart: 28672 also reports a server-side timeout, and a condition that
// answers wrongly once does not do so twice a minute apart (absencestreak.go's rule). The wait is
// one per sweep for all its roots together, holds no worker, and is only paid for a backlog large
// enough to be worth it; a smaller one stays on the per-op path.

import (
	"context"
	"errors"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/normpath"
	"github.com/mfilippov/synosync/internal/store"
)

// missingRootWaitMin is how many candidates must hang on unconfirmed roots for the sweep to wait
// out the second observation.
const missingRootWaitMin = 256

// serverDirKey names one directory of one view.
type serverDirKey struct {
	view uint64
	dir  string
}

// serverDirAnswer is what the server said about a directory: its complete listing, that it is
// absent (root names the topmost missing directory it lies at or under), or an error, which
// proves nothing.
type serverDirAnswer struct {
	names map[string]struct{}
	root  string
	err   error
}

func (a serverDirAnswer) absent() bool { return a.root != "" }

// serverDirMemo shares the answers of one proof between its directories and workers.
type serverDirMemo struct {
	e       *Engine
	lists   atomic.Int64
	mu      sync.Mutex
	answers map[serverDirKey]*serverDirEntry
}

type serverDirEntry struct {
	once sync.Once
	ans  serverDirAnswer
}

func newServerDirMemo(e *Engine) *serverDirMemo {
	return &serverDirMemo{e: e, answers: make(map[serverDirKey]*serverDirEntry)}
}

// serverParent is the directory `list` is asked for the siblings of p.
func serverParent(p string) string { return serverListPath(path.Dir(p)) }

// provesNothing reports whether err is an answer that merely fails to prove anything about one
// directory, as opposed to a lost connection, session or context.
func provesNothing(err error) bool {
	return errors.Is(err, errIncompleteListing) || errors.Is(err, actions.ErrPathError)
}

// state returns dir's answer, resolving each directory once. The recursion climbs strictly
// towards the view root, so one entry's once never waits on itself.
func (m *serverDirMemo) state(ctx context.Context, view uint64, dir string) serverDirAnswer {
	k := serverDirKey{view, dir}
	m.mu.Lock()
	en := m.answers[k]
	if en == nil {
		en = &serverDirEntry{}
		m.answers[k] = en
	}
	m.mu.Unlock()
	en.once.Do(func() { en.ans = m.resolve(ctx, view, dir) })
	return en.ans
}

// held reports whether this proof resolved k and found it is not a topmost missing directory. Call
// it once the proof's workers are done.
func (m *serverDirMemo) held(k serverDirKey) bool {
	en := m.answers[k]
	return en != nil && en.ans.err == nil && en.ans.root != k.dir
}

func (m *serverDirMemo) resolve(ctx context.Context, view uint64, dir string) serverDirAnswer {
	if dir != viewRootPath {
		up := m.state(ctx, view, serverParent(dir))
		switch {
		case up.absent():
			return serverDirAnswer{root: up.root}
		case up.err != nil && !provesNothing(up.err):
			return serverDirAnswer{err: up.err}
		case up.err == nil:
			if _, there := up.names[normpath.Key(path.Base(dir))]; !there {
				return serverDirAnswer{root: dir}
			}
		}
		// Listed by its parent, or the parent proves nothing: ask the directory itself.
	}
	m.lists.Add(1)
	names, err := m.e.completeListing(ctx, int64(view), dir) // #nosec G115 -- a view_id is a non-negative identifier
	return serverDirAnswer{names: names, err: err}
}

// sweepProof is the proof's figures for the sweep's log line.
type sweepProof struct {
	lists    int64 // listings asked
	present  int   // candidates whose path the server holds
	roots    int   // confirmed topmost missing directories
	unproved int   // candidates left because an answer or a root was not proved
}

// missingRoot is what the sweep has observed of one topmost missing directory.
type missingRoot struct {
	first, last time.Time
}

// proveServerAbsence returns the candidates the server provably holds nothing for. An error that
// is not an answer (a lost connection, a cancelled context) ends the proof; what was proved
// before it is still returned.
func (e *Engine) proveServerAbsence(ctx context.Context, cands []sweepCandidate) ([]sweepCandidate, sweepProof, error) {
	var proof sweepProof
	memo := newServerDirMemo(e)
	// A file asks about its parent; a directory about itself, because the files queued beneath it
	// rest on its absence.
	asked := func(c sweepCandidate) serverDirKey {
		if c.qo.Type == store.OpMkdir {
			return serverDirKey{c.qo.ViewID, c.qo.Path}
		}
		return serverDirKey{c.qo.ViewID, c.parent}
	}
	byDir := make(map[serverDirKey][]sweepCandidate)
	var order []serverDirKey
	for _, c := range cands {
		k := asked(c)
		if _, ok := byDir[k]; !ok {
			order = append(order, k)
		}
		byDir[k] = append(byDir[k], c)
	}
	err := e.forEachDir(ctx, order, func(ctx context.Context, k serverDirKey) error {
		if a := memo.state(ctx, k.view, k.dir); a.err != nil && !provesNothing(a.err) {
			return a.err
		}
		return nil
	})
	var droppable []sweepCandidate
	under := make(map[serverDirKey][]sweepCandidate) // by the root of their absence
	if err == nil {
		for _, k := range order {
			a := memo.state(ctx, k.view, k.dir)
			switch {
			case a.err != nil:
				proof.unproved += len(byDir[k])
			case a.absent():
				r := serverDirKey{k.view, a.root}
				under[r] = append(under[r], byDir[k]...)
			default:
				for _, c := range byDir[k] {
					// The directory is there: so is a mkdir's own path, and any leaf it lists.
					_, there := a.names[normpath.Key(path.Base(c.qo.Path))]
					if there || c.qo.Type == store.OpMkdir {
						proof.present++
						continue
					}
					droppable = append(droppable, c)
				}
			}
		}
		var confirmed map[serverDirKey]bool
		confirmed, err = e.confirmMissingRoots(ctx, memo, under)
		for r, cs := range under {
			if confirmed[r] {
				proof.roots++
				droppable = append(droppable, cs...)
			} else {
				proof.unproved += len(cs)
			}
		}
	}
	proof.lists = memo.lists.Load()
	return droppable, proof, err
}

// confirmMissingRoots returns the roots observed missing twice, at least absenceStreakMinAge
// apart. The first observation is memo's listing plus a probe of the root's own path; a second
// one lists afresh. Observations carry over between sweeps for absenceStreakMaxSpan, so a backlog
// taken in several sweeps waits once.
func (e *Engine) confirmMissingRoots(ctx context.Context, memo *serverDirMemo, under map[serverDirKey][]sweepCandidate) (map[serverDirKey]bool, error) {
	seen := e.vanishedSweep.roots
	if seen == nil {
		seen = make(map[serverDirKey]missingRoot)
		e.vanishedSweep.roots = seen
	}
	for k, r := range seen {
		if e.now().Sub(r.last) > absenceStreakMaxSpan || memo.held(k) {
			delete(seen, k)
		}
	}
	roots := make([]serverDirKey, 0, len(under))
	for k := range under {
		roots = append(roots, k)
	}
	if err := e.observeMissingRoots(ctx, memo, roots, seen); err != nil {
		return nil, err
	}
	settled := func(k serverDirKey) bool {
		r, ok := seen[k]
		apart := r.last.Sub(r.first)
		return ok && apart >= absenceStreakMinAge && apart <= absenceStreakMaxSpan && e.now().Sub(r.last) <= absenceStreakMaxSpan
	}
	var waiting []serverDirKey
	hanging := 0
	var newest time.Time
	for _, k := range roots {
		if r, ok := seen[k]; ok && !settled(k) {
			waiting = append(waiting, k)
			hanging += len(under[k])
			if r.first.After(newest) {
				newest = r.first
			}
		}
	}
	if hanging >= missingRootWaitMin {
		switch err := e.sweepWait(ctx, newest.Add(absenceStreakMinAge+time.Second).Sub(e.now())); {
		case errors.Is(err, errScanPaused):
			// A pause is waiting for the drain to yield: leave these roots unconfirmed.
		case err != nil:
			return nil, err
		default:
			again := newServerDirMemo(e)
			err := e.observeMissingRoots(ctx, again, waiting, seen)
			memo.lists.Add(again.lists.Load())
			if err != nil {
				return nil, err
			}
		}
	}
	confirmed := make(map[serverDirKey]bool)
	for _, k := range roots {
		if settled(k) {
			confirmed[k] = true
		}
	}
	return confirmed, nil
}

// observeMissingRoots records one observation of each root in seen: memo still places it as the
// topmost missing directory, and a probe of its own path answers with the path-error sentinel.
// Any other answer ends that root's run.
func (e *Engine) observeMissingRoots(ctx context.Context, memo *serverDirMemo, roots []serverDirKey, seen map[serverDirKey]missingRoot) error {
	var mu sync.Mutex
	return e.forEachDir(ctx, roots, func(ctx context.Context, k serverDirKey) error {
		a := memo.state(ctx, k.view, k.dir)
		if a.err != nil && !provesNothing(a.err) {
			return a.err
		}
		missing := false
		if a.root == k.dir {
			perr := e.withWorker(ctx, func(c syncClient) error {
				_, qerr := c.QueryNode(ctx, int64(k.view), k.dir) // #nosec G115 -- a view_id is a non-negative identifier
				return qerr
			})
			if perr != nil && !errors.Is(perr, actions.ErrPathError) {
				return perr
			}
			missing = perr != nil
		}
		mu.Lock()
		defer mu.Unlock()
		if !missing {
			delete(seen, k)
			return nil
		}
		r, ok := seen[k]
		now := e.now()
		switch {
		case !ok || now.Sub(r.last) > absenceStreakMaxSpan:
			r.first = now
		case now.Sub(r.first) > absenceStreakMaxSpan:
			r.first = r.last // the pair that counts is a recent one
		}
		r.last = now
		seen[k] = r
		return nil
	})
}

// forEachDir runs fn over keys on as many goroutines as there are workers, stopping at the first
// error: that is a lost connection or context, and waiting out a re-dial per directory would help
// nothing.
func (e *Engine) forEachDir(ctx context.Context, keys []serverDirKey, fn func(context.Context, serverDirKey) error) error {
	fctx, stop := context.WithCancel(ctx)
	defer stop()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
	)
	work := make(chan serverDirKey)
	for range max(e.limits.Workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range work {
				if fctx.Err() != nil {
					continue
				}
				if err := fn(fctx, k); err != nil {
					once.Do(func() { first = err })
					stop()
				}
			}
		}()
	}
	for _, k := range keys {
		if fctx.Err() != nil {
			break
		}
		work <- k
	}
	close(work)
	wg.Wait()
	if first == nil {
		first = ctx.Err()
	}
	return first
}

// sweepWait waits out d between two observations, cut short by the context or a pause request.
func (e *Engine) sweepWait(ctx context.Context, d time.Duration) error {
	if e.sweepSleep != nil {
		return e.sweepSleep(ctx, d)
	}
	wctx, stop := e.pauseAwareCtx(ctx)
	defer stop()
	if err := sleepCtx(wctx, d); err != nil {
		return context.Cause(wctx)
	}
	return nil
}

// vanishedPeek is how many of a window's fresh creates sweepAhead checks on disk.
const vanishedPeek = 32

// sweepAhead reports whether the window ops opens on a mass local delete - its first vanishedPeek
// fresh creates are all gone from disk - and a sweep may run now, so the backlog is dropped
// before the per-op path spends minutes on this window. An ordinary upload backlog costs one stat
// per window.
func (e *Engine) sweepAhead(ops []store.QueuedOp) bool {
	gone := 0
	for _, qo := range ops {
		if !freshCreateShape(qo.Op) && !freshMkdirShape(qo.Op) {
			continue
		}
		if !e.localTargetGone(qo.ViewID, qo.Path) {
			return false
		}
		if gone++; gone == vanishedPeek {
			break
		}
	}
	if gone < vanishedPeek {
		return false
	}
	e.stuckMu.Lock()
	defer e.stuckMu.Unlock()
	e.vanishedSweep.wanted = true
	return e.vanishedSweepDueLocked(e.now())
}
