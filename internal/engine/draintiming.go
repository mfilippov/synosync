package engine

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mfilippov/synosync/internal/store"
)

// drainStage names one timed step of a queue drain. The first group is generic (every op
// type, timed by the scheduler); the upload group splits applyUploadOut into its turns, so a
// slow drain names the step it spends its time in instead of leaving it to guesswork.
type drainStage int

const (
	stagePage     drainStage = iota // PendingOpsNFrom: reading one window of the queue
	stagePredWait                   // dispatch until the op's serialisation predecessors finish
	stageSlotWait                   // predecessors done until a drain slot frees up
	stageApply                      // applyOp, slot held
	stageSettle                     // settleBatchOutcomes after the batch barrier
	stageBatch                      // drainBatch wall time, barrier included

	stageUpPrep    // relocation check, parent id, divergence base: store reads
	stageUpLease   // waiting for a worker connection
	stageUpHeld    // the worker connection held (open through recover)
	stageUpOpen    // openUploadSource
	stageUpProbe   // guardUploadTarget: the QueryNode turn
	stageUpRead    // reading and hashing the source
	stageUpSend    // the upload turn(s)
	stageUpRecover // recoverUploadFileID
	stageUpCommit  // markSynced
	stageUpAck     // the queue ack

	numDrainStages
)

var drainStageNames = [numDrainStages]string{
	"page", "pred_wait", "slot_wait", "apply", "settle", "batch",
	"up_prep", "up_lease", "up_held", "up_open", "up_probe", "up_read", "up_send", "up_recover",
	"up_commit", "up_ack",
}

// drainTimingEvery is how often a drain logs its timing line; a var so tests can drive it.
var drainTimingEvery = time.Minute

// stageStat accumulates one stage's samples: how many, their sum and the largest.
type stageStat struct {
	n, sum, max atomic.Int64
}

func (s *stageStat) add(d time.Duration) {
	ns := int64(d)
	s.n.Add(1)
	s.sum.Add(ns)
	for {
		m := s.max.Load()
		if ns <= m || s.max.CompareAndSwap(m, ns) {
			return
		}
	}
}

// take returns the stage's samples and resets it. The three loads are not one atomic
// snapshot, so a sample landing mid-take can split across two lines: harmless for a log
// line that is read as a trend.
func (s *stageStat) take() (n int64, sum, max time.Duration) {
	return s.n.Swap(0), time.Duration(s.sum.Swap(0)), time.Duration(s.max.Swap(0))
}

// drainTiming is the per-engine collector behind the "engine: drain timing" log line. It only
// observes: every method is safe to call concurrently and none changes what the drain does.
type drainTiming struct {
	stages [numDrainStages]stageStat
	mu     sync.Mutex // serialises report, so one interval is logged once
	since  time.Time  // start of the current interval; guarded by mu
	// vanishedDropped counts uploads dropped because their source vanished (a local delete),
	// logged as one figure per interval rather than one line per file.
	vanishedDropped atomic.Int64
}

// begin starts a drain's first interval: samples and store writes left from before it (an idle
// drain's page read, the scan's enqueues) are dropped, so the first line covers this drain only.
func (t *drainTiming) begin(st *store.Store) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.stages {
		t.stages[i].take()
	}
	if st != nil {
		st.TakeWriteStats()
	}
	t.since = time.Now()
}

// observe records one sample for stage.
func (t *drainTiming) observe(stage drainStage, d time.Duration) { t.stages[stage].add(d) }

// observeSince times a stage from start to now.
func (t *drainTiming) observeSince(stage drainStage, start time.Time) {
	t.observe(stage, time.Since(start))
}

// maybeReport logs the interval's timing once drainTimingEvery has passed since the last line;
// force logs whatever has accumulated (the end of a drain), so a short drain still says where
// its time went. An interval with no applied op logs nothing and drops its samples.
//
// It writes two lines: "engine: drain timing" (the scheduler and the store's write costs) and,
// when uploads ran, "engine: upload timing" (each upload turn). Stages nest - apply contains the
// upload stages, up_held contains open through recover - and run in parallel, so a total above
// the window is expected: compare a stage's total with its siblings, not with the window.
func (t *drainTiming) maybeReport(log *slog.Logger, st *store.Store, force bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if t.since.IsZero() {
		t.since = now
	}
	if !force && now.Sub(t.since) < drainTimingEvery {
		return
	}
	window := now.Sub(t.since)
	t.since = now
	dropped := t.vanishedDropped.Swap(0)
	if t.stages[stageApply].n.Load() == 0 {
		for i := range t.stages {
			t.stages[i].take()
		}
		if st != nil {
			st.TakeWriteStats()
		}
		return
	}
	drain := []any{"window", window.Round(time.Second)}
	upload := []any{"window", window.Round(time.Second)}
	for i := range t.stages {
		n, sum, max := t.stages[i].take()
		if n == 0 {
			continue
		}
		if drainStage(i) >= stageUpPrep {
			upload = append(upload, drainStageNames[i], stageSummary(n, sum, max))
		} else {
			drain = append(drain, drainStageNames[i], stageSummary(n, sum, max))
		}
	}
	if st != nil {
		if w := st.TakeWriteStats(); w.Count > 0 {
			drain = append(drain,
				"store_lock_wait", stageSummary(w.Count, w.Wait, w.MaxWait),
				"store_tx_run", stageSummary(w.Count, w.Run, w.MaxRun),
				"store_commit", stageSummary(w.Count, w.Commit, w.MaxCommit))
		}
	}
	if dropped > 0 {
		drain = append(drain, "vanished_uploads_dropped", dropped)
	}
	log.Info("engine: drain timing", drain...)
	if len(upload) > 2 {
		log.Info("engine: upload timing", upload...)
	}
}

// stageSummary renders a stage as count, mean and max in milliseconds, and its total in seconds
// so sibling stages' shares can be compared directly.
func stageSummary(n int64, sum, max time.Duration) string {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return fmt.Sprintf("n=%d avg=%.2fms max=%.1fms total=%.1fs", n, ms(sum/time.Duration(n)), ms(max), sum.Seconds())
}
