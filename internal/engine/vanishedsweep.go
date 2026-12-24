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
// The sweep answers the same question per DIRECTORY instead, from the top down (vanishedproof.go):
// one listing of a parent serves every queued vanished create in it, a directory the server never
// held answers for its whole subtree, and the drops commit a few thousand per transaction. The listing is taken as complete when it carries an enumeration, has fewer than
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
	"time"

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
	// vanishedSweepMinYield is how many drops make a capped sweep worth repeating at once.
	vanishedSweepMinYield = 1_000
	// vanishedSweepEvery spaces sweeps that found nothing more to do, so a queue whose vanished
	// creates all need the per-op path is not rescanned every window.
	vanishedSweepEvery = 10 * time.Minute
)

// vanishedSweepState is the sweep's trigger and pacing, guarded by stuckMu (wanted is set from
// apply goroutines, the rest by the drain goroutine).
type vanishedSweepState struct {
	wanted bool                         // a vanished fresh create reached the per-op path since the last sweep
	again  bool                         // the last sweep stopped at vanishedSweepMaxOps
	last   time.Time                    // when the last sweep ran
	roots  map[serverDirKey]missingRoot // absent roots observed so far; drain goroutine only
	// asked holds the directories the server was found to hold in sweeps the slice cut short; the
	// next sweep asks the others first. stalled: the last sweep was cut short with nothing to show
	// for it. Both are the drain goroutine's only.
	asked   map[serverDirKey]struct{}
	stalled bool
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

// vanishedSweepDueLocked reports whether a sweep may run now. Callers hold stuckMu.
func (e *Engine) vanishedSweepDueLocked(now time.Time) bool {
	st := &e.vanishedSweep
	return st.again || (st.wanted && (st.last.IsZero() || now.Sub(st.last) >= vanishedSweepEvery))
}

// maybeSweepVanished runs the sweep at a window boundary when it is wanted and due, and again for
// as long as each one stops at its cap: one window of the per-op path between two sweeps cost
// minutes on ops the next sweep would have dropped in bulk. The drain slice bounds the run, between
// sweeps here and between server requests inside one (vanishedproof.go).
func (e *Engine) maybeSweepVanished(ctx context.Context) error {
	for ctx.Err() == nil && !e.drainSliceSpent() {
		now := e.now()
		e.stuckMu.Lock()
		due := e.vanishedSweepDueLocked(now)
		if due {
			e.vanishedSweep.wanted, e.vanishedSweep.again, e.vanishedSweep.last = false, false, now
		}
		e.stuckMu.Unlock()
		if !due {
			return nil
		}
		if err := e.sweepVanished(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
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
	droppable, proof, lerr := e.proveServerAbsence(ctx, cands)
	dropped, err := e.dropVanishedCreates(ctx, droppable)
	if err == nil {
		err = lerr
	}
	if e.sweepResumes(proof, dropped) || (capped && dropped >= vanishedSweepMinYield) {
		// More of the backlog lies past the cap, and this sweep made real progress: run again at
		// once. So it does when the slice cut it short. A capped sweep stuck behind ops it cannot
		// drop waits its interval instead, rather than re-reading the same prefix.
		e.stuckMu.Lock()
		e.vanishedSweep.again = true
		e.stuckMu.Unlock()
	}
	e.log.Info("engine: dropped queued uploads of never-uploaded files that are gone from disk",
		"dropped", dropped, "candidates", scanned, "source_gone", len(cands), "dirs_listed", proof.lists, "still_on_server", proof.present,
		"missing_roots", proof.roots, "unproved", proof.unproved, "cut_short", proof.cut,
		"ops_scanned", stats.scanned, "uploads", stats.uploads, "not_create", stats.notCreate,
		"ineligible_view", stats.ineligible, "behind_earlier_op", stats.overlapped, "left_out", stats.examples,
		"elapsed", e.now().Sub(start).Round(time.Millisecond))
	return err
}

// sweepResumes reports whether a sweep the slice cut short goes on at once, in this slice or the
// next, and keeps what that needs.
//
// It must not do so without end: while it is due, the pass does not get past a window of vanished
// creates. So it goes on only if it dropped something or asked a directory no earlier sweep of the
// run had, both of which run out. One without either gets a single retry with a whole slice to
// itself - it may have started too late to confirm its roots - and then waits its interval.
func (e *Engine) sweepResumes(proof sweepProof, dropped int) bool {
	st := &e.vanishedSweep
	switch {
	case !proof.cut:
		st.asked, st.stalled = nil, false
		return false
	case dropped > 0 || proof.newlyAsked > 0:
		st.stalled = false
		return true
	case st.stalled:
		st.asked, st.stalled = nil, false
		return false
	}
	st.stalled = true
	e.drainSlice.end = e.now() // too little of it is left for a proof
	return true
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
	cands, err = e.dropByIDOverlaps(ctx, cands, byIDDownloads, dirs)
	return cands, capped, err
}

// dropByIDOverlaps removes candidates an earlier inbound download overlaps through its byid
// current path - the extra serialisation key opSerializeKeys adds, read after the scan so no
// store read runs inside its transaction. Both lists are in queue order, so one pass indexes each
// download's path before the first candidate behind it.
func (e *Engine) dropByIDOverlaps(ctx context.Context, cands []sweepCandidate, downloads []store.QueuedOp, dirs map[uint64]string) ([]sweepCandidate, error) {
	if len(downloads) == 0 {
		return cands, nil
	}
	var earlier blockedKeys
	next := 0
	kept := cands[:0]
	for i, c := range cands {
		if i%1024 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		for ; next < len(downloads) && downloads[next].Seq < c.qo.Seq; next++ {
			if next%1024 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			d := downloads[next]
			cur, err := e.store.PathByID(d.ViewID, d.FileID)
			switch {
			case isNotFound(err):
			case err != nil:
				// Unknown current path: treat the download as overlapping everything after it.
				earlier.add([]string{string(filepath.Separator)})
			case cur != d.Path:
				earlier.add([]string{cleanKey(dirs[d.ViewID], cur)})
			}
		}
		if !earlier.conflicts([]string{cleanKey(dirs[c.qo.ViewID], c.qo.Path)}) {
			kept = append(kept, c)
		}
	}
	return kept, nil
}

// freshCreateShape reports whether op is an outbound upload of a file the server never held.
func freshCreateShape(op store.Op) bool {
	return op.Direction == store.DirOutbound && op.Type == store.OpUpload && uploadIsCreate(op) &&
		op.NewPath == "" && containable(op.Path)
}

// keepVanishedSources returns the candidates whose source is gone from disk: some directory above
// it is missing, or its own directory does not list its name in any spelling. A name that is listed,
// whatever kind it is now, and a path that cannot be checked stay with the per-op path.
func (e *Engine) keepVanishedSources(ctx context.Context, cands []sweepCandidate) ([]sweepCandidate, error) {
	disk := sweepDisk{e: e, dirs: make(map[string]*sweepDir)}
	type viewName struct {
		name string
		err  error
	}
	views := make(map[uint64]viewName)
	kept := cands[:0]
	for i, c := range cands {
		if i%64 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		v, ok := views[c.qo.ViewID]
		if !ok {
			v.name, v.err = e.viewComponent(c.qo.ViewID)
			views[c.qo.ViewID] = v
		}
		if v.err != nil {
			continue
		}
		rel, err := relComponent(c.qo.ViewID, c.qo.Path)
		if err != nil {
			continue
		}
		abs := filepath.Join(e.syncRoot, v.name, rel)
		if c.qo.Type == store.OpMkdir {
			if disk.dir(abs).state == dirMissing {
				kept = append(kept, c)
			}
			continue
		}
		if disk.lacks(filepath.Dir(abs), filepath.Base(abs)) {
			kept = append(kept, c)
		}
	}
	return kept, nil
}

// sweepDisk answers what one sweep asks the disk, once per directory: a deleted subtree costs one
// stat per directory and a file none. It applies abs's no-follow rule on the way down - nothing is
// looked up beneath a component that redirects or cannot be read.
type sweepDisk struct {
	e    *Engine
	dirs map[string]*sweepDir // by absolute path
}

type dirState int

const (
	dirUnknown dirState = iota // redirects, or an error: proves nothing
	dirPresent
	dirMissing
)

type sweepDir struct {
	state dirState
	names map[string]struct{} // folded names it lists; nil until asked for
}

// dir returns what is known of the absolute path abs, which lies under the sync root.
func (d *sweepDisk) dir(abs string) *sweepDir {
	if s, ok := d.dirs[abs]; ok {
		return s
	}
	s := &sweepDir{state: dirPresent}
	if abs != filepath.Clean(d.e.syncRoot) { // the root itself is the operator's own, and never "gone"
		if up := filepath.Dir(abs); up == abs {
			s.state = dirUnknown
		} else if s.state = d.dir(up).state; s.state == dirPresent {
			s.state = d.probe(abs)
		}
	}
	d.dirs[abs] = s
	return s
}

func (d *sweepDisk) probe(abs string) dirState {
	resolved := abs
	fi, err := d.e.lstatPath(abs)
	if os.IsNotExist(err) {
		// It may be there in another Unicode spelling.
		if resolved, err = d.e.onDiskAbsNoSymlink(abs); err != nil {
			return dirUnknown
		}
		fi, err = d.e.lstatPath(resolved)
	}
	switch {
	case os.IsNotExist(err):
		return dirMissing
	case err != nil || pathRedirects(resolved, fi.Mode()):
		return dirUnknown
	}
	return dirPresent
}

// lacks reports whether nothing named leaf is in dir, or dir itself is missing.
func (d *sweepDisk) lacks(dir, leaf string) bool {
	s := d.dir(dir)
	if s.state == dirPresent && s.names == nil {
		entries, err := os.ReadDir(d.e.onDiskAbs(dir))
		if err != nil {
			s.state = dirUnknown
		}
		s.names = make(map[string]struct{}, len(entries))
		for _, en := range entries {
			s.names[normpath.Key(en.Name())] = struct{}{}
		}
	}
	if s.state != dirPresent {
		return s.state == dirMissing
	}
	_, there := s.names[normpath.Key(leaf)]
	return !there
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

// errServerOccupied reports that the server holds a node where a vanished create was to go.
var errServerOccupied = errors.New("engine: the server holds a node at the vanished create's path")

// serverHoldsNothingAt returns nil when the complete listing of p's parent omits it, or the
// parent itself is provably absent; errServerOccupied when the server holds something there, and
// the listing's error when it proves nothing.
func (e *Engine) serverHoldsNothingAt(ctx context.Context, viewID uint64, p string) error {
	ans := newServerDirMemo(e).state(ctx, viewID, serverParent(p))
	switch {
	case ans.err != nil:
		return ans.err
	case ans.absent():
		return nil
	}
	if _, there := ans.names[normpath.Key(path.Base(p))]; there {
		return errServerOccupied
	}
	return nil
}
