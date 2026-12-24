package engine

// What a local scan pass is doing, for a pass long enough that an operator asks.
//
// A scan says nothing until it ends, and on a large tree it can run for minutes or (when
// many files must be re-read) far longer, with nothing queued and nothing moving: a live
// 2.5-million-entry tree spent 47 minutes and 156 GB of reads in one pass, and nothing but
// the process's own I/O counters showed it was alive or why it read that much. The stats
// name the cause of every content read: a file the store has no hash for, one whose size
// or mtime moved, or this pass's share of the periodic full re-hash.

import "time"

// hashReason is why the scan read a regular file's content instead of reusing the
// baseline's hash.
type hashReason int

const (
	hashNone      hashReason = iota // reused the baseline hash; nothing read
	hashFull                        // a full re-hash pass: no hints at all
	hashUntracked                   // no baseline hash for the path
	hashChanged                     // size or mtime differ from the baseline
	hashPeriodic                    // this pass's share of the periodic re-hash
	hashReasons
)

// scanProgressEvery is how often a running scan reports, and the length a pass must reach
// before its summary is logged at all: a quick pass on an ordinary tree stays silent. It is a
// var solely so tests can shorten it.
var scanProgressEvery = time.Minute

// scanStats accumulates one scanViewFrom pass. The walk callback is sequential, so it needs
// no lock.
type scanStats struct {
	start, lastReport time.Time
	files, bytes      [hashReasons]int64
}

func newScanStats() *scanStats {
	now := time.Now()
	return &scanStats{start: now, lastReport: now}
}

// hashed records one file whose content the scan read, and why.
func (s *scanStats) hashed(r hashReason, size int64) {
	s.files[r]++
	s.bytes[r] += size
}

// maybeReport logs a progress line when scanProgressEvery has passed since the last one.
// at names the file just hashed, if any: on a pass stuck reading large files it is the
// only hint at which subtree is being read.
func (s *scanStats) maybeReport(e *Engine, viewID uint64, walked int, at string) {
	now := time.Now()
	if now.Sub(s.lastReport) < scanProgressEvery {
		return
	}
	s.lastReport = now
	args := append([]any{"view", viewID, "walked", walked}, s.attrs(now)...)
	if at != "" {
		args = append(args, "last_hashed", at)
	}
	e.log.Info("engine: local scan in progress", args...)
}

// done logs the pass summary when the pass was long enough to have reported progress.
func (s *scanStats) done(e *Engine, viewID uint64, walked int) {
	now := time.Now()
	if now.Sub(s.start) < scanProgressEvery {
		return
	}
	args := append([]any{"view", viewID, "walked", walked}, s.attrs(now)...)
	e.log.Info("engine: local scan done", args...)
}

func (s *scanStats) attrs(now time.Time) []any {
	const mib = 1 << 20
	return []any{
		"elapsed", now.Sub(s.start).Round(time.Second),
		"hashed_untracked", s.files[hashUntracked], "hashed_untracked_mib", s.bytes[hashUntracked] / mib,
		"hashed_changed", s.files[hashChanged], "hashed_changed_mib", s.bytes[hashChanged] / mib,
		"hashed_periodic", s.files[hashPeriodic], "hashed_periodic_mib", s.bytes[hashPeriodic] / mib,
		"hashed_full", s.files[hashFull], "hashed_full_mib", s.bytes[hashFull] / mib,
	}
}
