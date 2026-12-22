package engine

// This file carries the vanished-create sweep: dropping, in bulk, queued uploads of files that
// never reached the server and are gone from disk.
//
// A queued FRESH create (no server file id, no server facts on its baseline) whose source the
// user deleted needs no server work of its own: nothing was ever pushed. The one thing the drain
// still asks the server about is a remote create that reconcile DEFERRED to this upload's
// keep-both funnel (reconcile.go: a create arriving for a path with a queued upload is skipped
// on the promise the upload will resolve it) and that nothing local records. The per-op path
// answers that with direct probes of every path, twice, in two passes a minute apart - four
// server turns per file. A deleted subtree of a million never-uploaded files took a day of them.
//
// The sweep answers the same question per DIRECTORY instead: one listing of the parent
// serves every queued vanished create beneath it, and the drops commit a few thousand per
// transaction. The listing is taken as complete when it carries an enumeration, has fewer than
// vanishedSweepMaxChildren children (list was measured returning 10 000 children in one reply,
// with no paging or truncation, INTEGRATION.md) and holds no nameless child. That is the
// accepted assumption, and its cost if it is ever wrong is bounded: a deferred remote file at
// the path stays on the server - never deleted, never overwritten - and is only missing locally
// until a cold start's catalog walk brings it down.
//
// Everything else stays on the per-op path, unchanged: an op with server facts (a modify, a
// rename), a source still on disk, a parent that does not list cleanly or lists the leaf, a big
// directory, and any op queued behind an earlier op on an overlapping path (the sweep acks out of
// FIFO order only where FIFO order could not matter).
//
// A fresh mkdir of a directory gone from disk is a candidate too, proved the same way (its parent
// lists no node at its path): the files queued beneath it wait on it in FIFO, so they drop with
// it - each only once every candidate mkdir above it has, in queue order.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/normpath"
	"github.com/mfilippov/synosync/internal/store"
)

const (
	// vanishedSweepMaxChildren is the listing size the sweep trusts as complete: the measured
	// bound (a 10 000-child directory listed whole). A bigger directory keeps the per-op probes.
	vanishedSweepMaxChildren = 10_000
	// vanishedSweepMaxOps bounds one sweep, so the drain resumes between sweeps of a huge
	// backlog; a sweep that hit it runs again at the next window.
	vanishedSweepMaxOps = 100_000
	// vanishedSweepCommitEvery is how many drops one transaction commits.
	vanishedSweepCommitEvery = 2_000
	// vanishedSweepEvery spaces sweeps that found nothing more to do, so a queue whose vanished
	// creates all need the per-op path is not rescanned every window.
	vanishedSweepEvery = 10 * time.Minute
)

// vanishedSweepState is the sweep's trigger and pacing, guarded by stuckMu (wanted is set from
// apply goroutines, the rest by the drain goroutine).
type vanishedSweepState struct {
	wanted bool      // a vanished fresh create reached the per-op path since the last sweep
	again  bool      // the last sweep stopped at vanishedSweepMaxOps
	last   time.Time // when the last sweep ran
}

// wantVanishedSweep records that a vanished fresh create reached the per-op path, so the next
// window boundary sweeps the queue for its siblings.
func (e *Engine) wantVanishedSweep() {
	e.stuckMu.Lock()
	e.vanishedSweep.wanted = true
	e.stuckMu.Unlock()
}

// sweepCandidate is one queued vanished fresh create the sweep may drop.
type sweepCandidate struct {
	qo     store.QueuedOp
	parent string   // the server-side parent the leaf must be absent from
	deps   []uint64 // seqs of earlier candidate mkdirs above it: it is dropped only after they are
}

// maybeSweepVanished runs the sweep at a window boundary when it is wanted and due.
func (e *Engine) maybeSweepVanished(ctx context.Context) error {
	now := e.now()
	e.stuckMu.Lock()
	st := e.vanishedSweep
	due := st.again || (st.wanted && (st.last.IsZero() || now.Sub(st.last) >= vanishedSweepEvery))
	if due {
		e.vanishedSweep.wanted, e.vanishedSweep.again, e.vanishedSweep.last = false, false, now
	}
	e.stuckMu.Unlock()
	if !due {
		return nil
	}
	return e.sweepVanished(ctx)
}

// sweepVanished drops the queued vanished fresh creates it can prove need nothing from the
// server; see the file comment for what it proves and what it leaves to the per-op path.
func (e *Engine) sweepVanished(ctx context.Context) error {
	start := e.now()
	var stats sweepStats
	cands, capped, err := e.vanishedSweepCandidates(ctx, &stats)
	scanned := len(cands)
	if err != nil {
		return fmt.Errorf("engine: vanished-create sweep: %w", err)
	}
	if cands, err = e.keepVanishedSources(ctx, cands); err != nil {
		return err
	}
	if len(cands) == 0 {
		e.log.Info("engine: vanished-create sweep found nothing to drop", "candidates", scanned,
			"ops_scanned", stats.scanned, "uploads", stats.uploads, "not_create", stats.notCreate,
			"ineligible_view", stats.ineligible, "behind_earlier_op", stats.overlapped, "left_out", stats.examples)
		return nil
	}
	droppable, dirs, present, lerr := e.listVanishedParents(ctx, cands)
	dropped, err := e.dropVanishedCreates(ctx, droppable)
	if err == nil {
		err = lerr
	}
	if capped && dropped > 0 {
		// More of the backlog lies past the cap, and this sweep made progress: run again at the
		// next window. A capped sweep that dropped nothing waits its interval instead.
		e.stuckMu.Lock()
		e.vanishedSweep.again = true
		e.stuckMu.Unlock()
	}
	e.log.Info("engine: dropped queued uploads of never-uploaded files that are gone from disk",
		"dropped", dropped, "candidates", scanned, "source_gone", len(cands), "dirs_listed", dirs, "still_on_server", present,
		"ops_scanned", stats.scanned, "uploads", stats.uploads, "not_create", stats.notCreate,
		"ineligible_view", stats.ineligible, "behind_earlier_op", stats.overlapped, "left_out", stats.examples,
		"elapsed", e.now().Sub(start).Round(time.Millisecond))
	return err
}

// vanishedSweepCandidates reads the queue once, in order, and returns the outbound fresh-create
// uploads no EARLIER op overlaps (same path, ancestor or descendant - the serialisation rule),
// so acking them ahead of the drain changes no order the drain would observe. Paths are tracked
// by hash: a collision only makes an op look overlapped, which keeps it on the per-op path.
// sweepStats counts what the candidate scan saw and why it left ops out, for the sweep's log line.
type sweepStats struct {
	scanned, uploads, notCreate, ineligible, overlapped int
	examples                                            []string // a few left-out uploads, with why
}

func (s *sweepStats) example(why, p string) {
	if len(s.examples) < 3 {
		s.examples = append(s.examples, why+": "+p)
	}
}

func (e *Engine) vanishedSweepCandidates(ctx context.Context, stats *sweepStats) ([]sweepCandidate, bool, error) {
	views, err := e.store.ListViews()
	if err != nil {
		return nil, false, err
	}
	dirs := make(map[uint64]string, len(views))
	eligible := make(map[uint64]bool, len(views)) // synced and writable: what the drain would push
	for _, v := range views {
		e.viewDir(v.ViewID, dirs)
		eligible[v.ViewID] = !e.viewSuppressed(v.ViewID) && !isReadOnlyView(v.Privilege)
	}
	seed := maphash.MakeSeed()
	h := func(s string) uint64 { return maphash.String(seed, s) }
	sep := string(filepath.Separator)
	// Only ops the sweep leaves queued order a candidate: a candidate is dropped together with
	// the ones it covers (the files under a vanished mkdir), and one it ends up keeping orders
	// nothing that matters - every op it would order is a vanished create the server never saw.
	// Two candidates on the SAME path would share one baseline, so the later one is kept.
	prior := make(map[uint64]struct{})     // keys of earlier ops the sweep leaves queued
	priorDir := make(map[uint64]struct{})  // strict ancestors of those keys
	candExact := make(map[uint64]struct{}) // keys of earlier candidates
	candBelow := make(map[uint64]struct{}) // strict ancestors of earlier candidates' keys
	candMkdir := make(map[uint64]uint64)   // key -> seq of earlier candidate mkdirs
	var byIDDownloads []store.QueuedOp     // inbound downloads whose byid path may add a key
	var cands []sweepCandidate
	capped := false
	err = e.store.ScanPending(func(qo store.QueuedOp) error {
		viewDir, known := dirs[qo.ViewID]
		if !known {
			viewDir = fmt.Sprint(qo.ViewID)
		}
		keys := serializeKeys(viewDir, qo.Op)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		stats.scanned++
		isUpload := qo.Direction == store.DirOutbound && qo.Type == store.OpUpload
		isMkdir := freshMkdirShape(qo.Op)
		if isUpload {
			stats.uploads++
		}
		candidate := false
		switch {
		case !isUpload && !isMkdir:
		case !known || !eligible[qo.ViewID]:
			stats.ineligible++
		case isUpload && !freshCreateShape(qo.Op):
			stats.notCreate++
			stats.example(fmt.Sprintf("not a fresh create (file_id=%t base_synced=%t base_hash=%t)", qo.FileID != "", qo.BaseWasSynced, qo.BaseLocalHash != ""), qo.Path)
		default:
			k := keys[0]
			why := ""
			if _, ok := prior[h(k)]; ok {
				why = "an earlier op on the same path"
			} else if _, ok := candExact[h(k)]; ok {
				why = "an earlier vanished create of the same path"
			} else if _, ok := candBelow[h(k)]; ok {
				why = "an earlier vanished create beneath it"
			} else if _, ok := priorDir[h(k)]; ok {
				why = "an earlier op beneath it"
			} else {
				for a := k; ; {
					i := strings.LastIndex(a, sep)
					if i <= 0 {
						break
					}
					a = a[:i]
					if _, ok := prior[h(a)]; ok {
						why = "an earlier op on ancestor " + a
						break
					}
				}
				if _, ok := prior[h(sep)]; ok && why == "" {
					why = "an earlier op on the root"
				}
			}
			if why != "" {
				stats.overlapped++
				stats.example(why, qo.Path)
				break
			}
			parent := path.Dir(qo.Path)
			if parent == "." || parent == "/" {
				parent = viewRootPath
			}
			var deps []uint64
			for a := k; ; {
				i := strings.LastIndex(a, sep)
				if i <= 0 {
					break
				}
				a = a[:i]
				if s, ok := candMkdir[h(a)]; ok {
					deps = append(deps, s)
				}
				candBelow[h(a)] = struct{}{}
			}
			cands = append(cands, sweepCandidate{qo: qo, parent: parent, deps: deps})
			candExact[h(k)] = struct{}{}
			if isMkdir {
				candMkdir[h(k)] = qo.Seq
			}
			candidate = true
			if len(cands) >= vanishedSweepMaxOps {
				// Later ops cannot overlap an EARLIER candidate in a way that matters (FIFO
				// runs them after it), so the scan can stop here.
				capped = true
				return errSweepCapped
			}
		}
		for _, k := range keys {
			if candidate {
				break
			}
			prior[h(k)] = struct{}{}
			for a := k; ; {
				i := strings.LastIndex(a, sep)
				if i <= 0 {
					priorDir[h(sep)] = struct{}{}
					break
				}
				a = a[:i]
				priorDir[h(a)] = struct{}{}
			}
		}
		if qo.Direction == store.DirInbound && qo.Type == store.OpDownload && qo.FileID != "" {
			byIDDownloads = append(byIDDownloads, qo)
		}
		return nil
	})
	if err != nil && !errors.Is(err, errSweepCapped) {
		return nil, false, err
	}
	return dropByIDOverlaps(e, cands, byIDDownloads, dirs), capped, nil
}

// dropByIDOverlaps removes candidates an earlier inbound download overlaps through its byid
// current path - the extra serialisation key opSerializeKeys adds, read after the scan so no
// store read runs inside its transaction.
func dropByIDOverlaps(e *Engine, cands []sweepCandidate, downloads []store.QueuedOp, dirs map[uint64]string) []sweepCandidate {
	if len(downloads) == 0 || len(cands) == 0 {
		return cands
	}
	type extra struct {
		seq uint64
		key string
	}
	var extras []extra
	for _, d := range downloads {
		cur, err := e.store.PathByID(d.ViewID, d.FileID)
		switch {
		case isNotFound(err):
		case err != nil:
			// Unknown current path: treat the download as overlapping everything after it.
			extras = append(extras, extra{seq: d.Seq, key: string(filepath.Separator)})
		case cur != d.Path:
			extras = append(extras, extra{seq: d.Seq, key: cleanKey(dirs[d.ViewID], cur)})
		}
	}
	if len(extras) == 0 {
		return cands
	}
	kept := cands[:0]
	for _, c := range cands {
		k := cleanKey(dirs[c.qo.ViewID], c.qo.Path)
		ok := true
		for _, x := range extras {
			if x.seq < c.qo.Seq && pathsOverlap(x.key, k) {
				ok = false
				break
			}
		}
		if ok {
			kept = append(kept, c)
		}
	}
	return kept
}

// freshCreateShape reports whether op is an outbound upload of a file the server never held.
func freshCreateShape(op store.Op) bool {
	return op.Direction == store.DirOutbound && op.Type == store.OpUpload && uploadIsCreate(op) &&
		op.NewPath == "" && containable(op.Path)
}

// keepVanishedSources returns the candidates whose source is gone from disk. A directory found
// missing answers for everything beneath it, so a deleted subtree costs one stat per directory
// rather than an open per file; a source whose directory still exists is checked the way the
// upload itself would open it.
func (e *Engine) keepVanishedSources(ctx context.Context, cands []sweepCandidate) ([]sweepCandidate, error) {
	gone := make(map[string]bool) // absolute directory -> missing
	var dirGone func(dir string) bool
	dirGone = func(dir string) bool {
		if g, ok := gone[dir]; ok {
			return g
		}
		rel, err := filepath.Rel(e.syncRoot, dir)
		if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return false // the sync root, or outside it: never "gone"
		}
		g := false
		if parent := filepath.Dir(dir); parent != dir && dirGone(parent) {
			g = true
		} else if _, serr := os.Lstat(e.onDiskAbs(dir)); os.IsNotExist(serr) {
			g = true // an unreadable directory (any other error) is no proof
		}
		gone[dir] = g
		return g
	}
	kept := cands[:0]
	for i, c := range cands {
		if i%1024 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		abs, err := e.abs(c.qo.ViewID, c.qo.Path)
		if err != nil {
			continue
		}
		if c.qo.Type == store.OpMkdir {
			if dirGone(abs) {
				kept = append(kept, c)
			}
			continue
		}
		if dirGone(filepath.Dir(abs)) || e.uploadSourceGone(abs) {
			kept = append(kept, c)
		}
	}
	return kept, nil
}

// listVanishedParents lists each candidate's parent once, over the worker pool, and returns the
// candidates whose leaf the complete listing does not hold, with how many directories it listed
// and how many leaves it found still on the server.
func (e *Engine) listVanishedParents(ctx context.Context, cands []sweepCandidate) ([]sweepCandidate, int, int, error) {
	type dirKey struct {
		view   uint64
		parent string
	}
	byDir := make(map[dirKey][]sweepCandidate)
	var order []dirKey
	for _, c := range cands {
		k := dirKey{c.qo.ViewID, c.parent}
		if _, ok := byDir[k]; !ok {
			order = append(order, k)
		}
		byDir[k] = append(byDir[k], c)
	}
	var (
		mu        sync.Mutex
		droppable []sweepCandidate
		listed    int
		present   int
		terminal  error
		wg        sync.WaitGroup
	)
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	memo := &serverDirMemo{answers: make(map[serverDirKey]serverDirAnswer)}
	work := make(chan dirKey)
	workers := max(e.limits.Workers, 1)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range work {
				names, absent, lerr := memo.listOrAbsent(lctx, e, k.view, k.parent)
				if lerr != nil {
					if !errors.Is(lerr, errIncompleteListing) && !errors.Is(lerr, actions.ErrPathError) {
						// Not an answer about this directory: the connection, the session or the
						// context is gone. Stop the sweep (the drain handles the error) rather than
						// wait out a re-dial for every remaining directory.
						mu.Lock()
						if terminal == nil {
							terminal = lerr
						}
						mu.Unlock()
						stop()
					}
					continue
				}
				var drop []sweepCandidate
				found := 0
				for _, c := range byDir[k] {
					if _, there := names[normpath.Key(path.Base(c.qo.Path))]; there && !absent {
						found++
						continue
					}
					drop = append(drop, c)
				}
				mu.Lock()
				listed++
				present += found
				droppable = append(droppable, drop...)
				mu.Unlock()
			}
		}()
	}
	for _, k := range order {
		if lctx.Err() != nil {
			break
		}
		work <- k
	}
	close(work)
	wg.Wait()
	if terminal == nil {
		terminal = ctx.Err()
	}
	return droppable, listed, present, terminal
}

// completeListing lists dir and returns its children's folded names when the listing is one the
// sweep trusts as complete (see the file comment), or the error that made it untrusted.
func (e *Engine) completeListing(ctx context.Context, viewID int64, dir string) (map[string]struct{}, error) {
	var names map[string]struct{}
	err := e.withWorker(ctx, func(c syncClient) error {
		pc, ok := c.(outboundClient)
		if !ok {
			return errNoOutbound
		}
		children, listed, lerr := pc.List(ctx, viewID, dir)
		if lerr != nil {
			return lerr
		}
		if !listed || len(children) >= vanishedSweepMaxChildren {
			return errIncompleteListing
		}
		names = make(map[string]struct{}, len(children))
		for _, ch := range children {
			if ch.Name == "" {
				return errIncompleteListing
			}
			names[normpath.Key(ch.Name)] = struct{}{}
		}
		return nil
	})
	return names, err
}

var errIncompleteListing = errors.New("engine: listing not trusted as complete")

// errSweepCapped stops the candidate scan once it holds vanishedSweepMaxOps candidates.
var errSweepCapped = errors.New("engine: vanished-create sweep reached its cap")

// dropVanishedCreates drops each op and its pending baseline in transactions of
// vanishedSweepCommitEvery, re-checking inside the transaction that the queue record is still
// the one decided on and that the baseline still carries no server facts.
func (e *Engine) dropVanishedCreates(ctx context.Context, cands []sweepCandidate) (int, error) {
	dropped := 0
	// In queue order, so a candidate mkdir commits before the files beneath it, and a file whose
	// mkdir stayed queued (rejected anywhere above) stays queued too.
	slices.SortFunc(cands, func(a, b sweepCandidate) int { return cmp.Compare(a.qo.Seq, b.qo.Seq) })
	done := make(map[uint64]bool)
	for start := 0; start < len(cands); start += vanishedSweepCommitEvery {
		if err := ctx.Err(); err != nil {
			return dropped, err
		}
		chunk := cands[start:min(start+vanishedSweepCommitEvery, len(cands))]
		var acked []uint64
		err := e.store.Batch(func(b *store.Batch) error {
			acked = acked[:0]
			for _, c := range chunk {
				op := c.qo.Op
				if slices.ContainsFunc(c.deps, func(s uint64) bool { return !done[s] }) {
					continue // an earlier mkdir above it was not dropped
				}
				bl, berr := b.GetBaseline(op.ViewID, op.Path)
				isDir := op.Type == store.OpMkdir
				if berr != nil || !pendingFreshRecord(bl, isDir) || (!isDir && bl.LocalHash != op.LocalHash) {
					// Missing, unreadable, or not the pending record this create wrote - the server
					// may know the path, or another op owns it now: the per-op path decides.
					continue
				}
				ok, aerr := b.AckIfMatch(c.qo.Seq, op)
				if aerr != nil {
					return aerr
				}
				if !ok {
					continue
				}
				if derr := b.DeleteBaseline(op.ViewID, op.Path); derr != nil {
					return derr
				}
				acked = append(acked, c.qo.Seq)
				done[c.qo.Seq] = true // seen by the files beneath it, in this chunk or a later one
			}
			return nil
		})
		if err != nil {
			return dropped, err
		}
		for _, seq := range acked {
			e.clearOpFailures(seq)
		}
		dropped += len(acked)
		e.drainTiming.vanishedDropped.Add(int64(len(acked)))
	}
	return dropped, nil
}

// freshMkdirShape reports whether op is an outbound create of a directory the server never held.
func freshMkdirShape(op store.Op) bool {
	return op.Direction == store.DirOutbound && op.Type == store.OpMkdir && op.FileID == "" && containable(op.Path)
}

// pendingFreshRecord reports whether bl is the pending record a fresh create of kind wrote: no
// server facts, so the server never acknowledged anything at the path.
func pendingFreshRecord(bl store.Baseline, isDir bool) bool {
	return bl.State == store.StatePending && bl.FileType == fileType(isDir) && bl.FileID == "" && bl.ServerHash == ""
}

// dropVanishedMkdir acks a fresh mkdir whose local directory is gone, dropping its pending
// baseline in the same transaction (a baseline the server has since given facts is left for the
// next scan to reconcile).
func (e *Engine) dropVanishedMkdir(qo store.QueuedOp) error {
	op := qo.Op
	err := e.store.Batch(func(b *store.Batch) error {
		acked, aerr := b.AckIfMatch(qo.Seq, op)
		if aerr != nil || !acked {
			return aerr
		}
		bl, berr := b.GetBaseline(op.ViewID, op.Path)
		if berr == nil && pendingFreshRecord(bl, true) {
			return b.DeleteBaseline(op.ViewID, op.Path)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("engine: drop vanished mkdir %d/%q: %w", op.ViewID, op.Path, err)
	}
	e.log.Debug("engine: mkdir target vanished before apply; dropping op", "view", op.ViewID, "path", op.Path)
	return errDeadLettered
}

// serverDirKey and serverDirAnswer memoise, for one sweep, what the server said about a
// directory: its complete listing, or that it is absent - proved by the complete listing of the
// nearest ancestor that lists, which omits the next component down. A directory that path-errors
// is the shape the vanished mkdirs leave behind, and its never-uploaded files are absent with it.
type serverDirKey struct {
	view uint64
	dir  string
}

type serverDirAnswer struct {
	names  map[string]struct{}
	absent bool
	err    error
}

type serverDirMemo struct {
	mu      sync.Mutex
	answers map[serverDirKey]serverDirAnswer
}

// listOrAbsent returns dir's complete listing, or absent=true when the server provably holds no
// directory there (see serverDirAnswer); anything else is an error and proves nothing.
func (m *serverDirMemo) listOrAbsent(ctx context.Context, e *Engine, view uint64, dir string) (map[string]struct{}, bool, error) {
	k := serverDirKey{view, dir}
	m.mu.Lock()
	a, ok := m.answers[k]
	m.mu.Unlock()
	if ok {
		return a.names, a.absent, a.err
	}
	a = m.resolve(ctx, e, view, dir)
	if ctx.Err() == nil {
		m.mu.Lock()
		m.answers[k] = a
		m.mu.Unlock()
	}
	return a.names, a.absent, a.err
}

func (m *serverDirMemo) resolve(ctx context.Context, e *Engine, view uint64, dir string) serverDirAnswer {
	names, err := e.completeListing(ctx, int64(view), dir) // #nosec G115 -- a view_id is a non-negative identifier
	if err == nil || !errors.Is(err, actions.ErrPathError) || dir == viewRootPath {
		return serverDirAnswer{names: names, err: err}
	}
	parent := path.Dir(dir)
	if parent == "." || parent == "/" {
		parent = viewRootPath
	}
	pnames, pabsent, perr := m.listOrAbsent(ctx, e, view, parent)
	switch {
	case perr != nil && !errors.Is(perr, errIncompleteListing) && !errors.Is(perr, actions.ErrPathError):
		return serverDirAnswer{err: perr} // the connection or the context, not an answer
	case perr != nil:
		return serverDirAnswer{err: err}
	case pabsent:
		return serverDirAnswer{absent: true}
	}
	if _, there := pnames[normpath.Key(path.Base(dir))]; there {
		// The parent lists it, yet it path-errored: a timeout, not an absence.
		return serverDirAnswer{err: err}
	}
	return serverDirAnswer{absent: true}
}

// errServerOccupied reports that the server holds a node where a vanished create was to go.
var errServerOccupied = errors.New("engine: the server holds a node at the vanished create's path")

// serverHoldsNothingAt returns nil when the complete listing of p's parent omits it, or the
// parent itself is provably absent; errServerOccupied when the server holds something there, and
// the listing's error when it proves nothing.
func (e *Engine) serverHoldsNothingAt(ctx context.Context, viewID uint64, p string) error {
	parent := path.Dir(p)
	if parent == "." || parent == "/" {
		parent = viewRootPath
	}
	memo := &serverDirMemo{answers: make(map[serverDirKey]serverDirAnswer)}
	names, absent, err := memo.listOrAbsent(ctx, e, viewID, parent)
	switch {
	case err != nil:
		return err
	case absent:
		return nil
	}
	if _, there := names[normpath.Key(path.Base(p))]; there {
		return errServerOccupied
	}
	return nil
}
