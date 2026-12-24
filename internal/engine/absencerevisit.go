package engine

// This file carries the absence re-check: a short extra drain pass over the outbound ops whose
// absence proof is waiting for its second, corroborating probe.
//
// The proof (absencestreak.go) needs absentNodeConfirmations path-error probes in DIFFERENT drain
// passes, at least absenceStreakMinAge and at most absenceStreakMaxSpan apart. An op normally gets
// its next probe on the next pass - and a pass over a large queue lasts hours, so the second probe
// always landed past the span and restarted the run at one: the proof could never complete. Live,
// a deleted 1.7M-entry subtree left a million vanished uploads that no pass could resolve, each
// re-probing the server every pass for as long as the backlog lasted.
//
// The re-check gives those ops their next probe inside the span instead. It changes nothing about
// what the proof is: it opens its own drain pass (beginDrainPass), so the probes it issues are in
// a different pass from the ones they corroborate, and it re-runs an op only once the wall-clock
// floor has passed since that op's last probe.
//
// Scope. Only an outbound upload or remove is re-checked, and only after it RAN and failed with
// an absence proof still counting (errAbsenceInconclusive, errUploadTargetAbsenceUnproved). Both
// serialise on keys fixed by the op itself (serialize.go), so running one ahead of the main pass's
// order keeps the queue's serialisation: it ran, so none of its predecessors was still failing -
// drainBatch skips an op behind a failed one rather than running it - and every op queued behind
// it on an overlapping path sits at a higher seq and was skipped this pass, so the re-check runs it
// first, exactly as FIFO order would. Renames (whose doom and feeder state is carried across
// windows), downloads (whose keys follow the on-disk spelling) and every inbound op stay with the
// main passes.
//
// Cadence. A re-check pass runs at most once per absenceRevisitEvery. Each one advances the drain
// pass, and a settled absence verdict expires absenceVerdictMaxAge passes after its last probe:
// re-check passes every few seconds (one per window) would age an ancestor's settled verdict out
// before the deep file under it came round again, so a deep vanished chain could never converge.

import (
	"context"
	"errors"
	"time"

	"github.com/mfilippov/synosync/internal/store"
)

// absenceRevisitEvery is the minimum spacing of two re-check passes, and absenceRevisitAfter how
// long after an op's last probe it becomes due: past absenceStreakMinAge, so its next probe counts,
// and with the period far inside absenceStreakMaxSpan, so the run is still continuous. An op
// re-checked late in one pass is due again one or two passes later, which keeps the ancestor
// verdicts its walk re-probes within absenceVerdictMaxAge.
const (
	absenceRevisitEvery = absenceStreakMinAge + 15*time.Second
	absenceRevisitAfter = absenceStreakMinAge + 5*time.Second
)

// absenceRevisitMaxTries bounds how many re-checks one op gets. Each missing ancestor is a rung of
// the absence walk that needs its own two probes, so a lone vanished file under d missing
// directories settles after d+1 re-checks (measured: depth 1, 3, 6 took 2, 4, 7); siblings share
// rungs, so in a mass delete most settle in one or two. The bound covers 23 missing levels; an op
// that keeps failing for another reason (a node that really does time out every probe) then falls
// back to the main passes rather than being re-run every absenceRevisitEvery for as long as the
// backlog lasts.
const absenceRevisitMaxTries = 24

// errAbsenceInconclusive marks an absence proof still gathering its corroborating probes - the
// outcome the re-check exists for. absenceCorroboratedByNodeProbe and the walk that defers to an
// unproved ancestor wrap it.
var errAbsenceInconclusive = errors.New("engine: absence awaits a corroborating probe")

// absenceRevisit is one op waiting for its re-check: when its last probe ran and how many
// re-checks it has had.
type absenceRevisit struct {
	probed time.Time
	tries  int
}

// awaitsAbsenceProof reports whether err is an absence proof that more probes can complete.
func awaitsAbsenceProof(err error) bool {
	return errors.Is(err, errAbsenceInconclusive) || errors.Is(err, errUploadTargetAbsenceUnproved)
}

// revisitableOp reports whether qo is an op the re-check may run ahead of the main pass's order:
// an outbound upload or remove (see the file comment).
func revisitableOp(qo store.QueuedOp) bool {
	return qo.Direction == store.DirOutbound && (qo.Type == store.OpUpload || qo.Type == store.OpRemove)
}

// noteAbsenceRevisit records how qo failed after it RAN. An eligible op awaiting an absence proof
// is entered for a re-check, or re-entered with one more try counted if it was already there (a
// re-check that ran it and failed the same way again); any other failure takes it out of the set.
func (e *Engine) noteAbsenceRevisit(qo store.QueuedOp, err error) {
	e.stuckMu.Lock()
	defer e.stuckMu.Unlock()
	if !revisitableOp(qo) || !awaitsAbsenceProof(err) {
		delete(e.absenceRevisits, qo.Seq)
		return
	}
	if e.absenceRevisits == nil {
		e.absenceRevisits = make(map[uint64]absenceRevisit)
	}
	r, again := e.absenceRevisits[qo.Seq]
	if again {
		r.tries++
	}
	r.probed = e.now()
	e.absenceRevisits[qo.Seq] = r
}

// dueAbsenceRevisits returns the seqs whose re-check is due. An entry whose probe is already past
// the span (the re-check could not run in time) or that used its tries is dropped: the next main
// pass gives it its ordinary retry.
func (e *Engine) dueAbsenceRevisits() []uint64 {
	now := e.now()
	e.stuckMu.Lock()
	defer e.stuckMu.Unlock()
	var due []uint64
	for seq, r := range e.absenceRevisits {
		age := now.Sub(r.probed)
		switch {
		case age > absenceStreakMaxSpan || r.tries >= absenceRevisitMaxTries:
			delete(e.absenceRevisits, seq)
		case age >= absenceRevisitAfter:
			due = append(due, seq)
		}
	}
	return due
}

// revisitAbsences runs the due re-checks as one extra drain pass, at most once per
// absenceRevisitEvery. It is called between the main pass's windows, so a re-check never overlaps
// a window's batch. A re-checked op that fails the same way again is re-entered by drainBatch; one
// that settles leaves the queue as it would on any pass.
//
// The drain slice bounds it like the main pass: past the slice's end no further batch starts. The
// first one always runs, or windows that each outlast a slice would never let a proof complete. What
// is left keeps the time of its last probe, so the next slice re-checks it if that is still inside
// the span.
func (e *Engine) revisitAbsences(ctx context.Context) error {
	now := e.now()
	if !e.lastAbsenceRevisit.IsZero() && now.Sub(e.lastAbsenceRevisit) < absenceRevisitEvery {
		return nil
	}
	due := e.dueAbsenceRevisits()
	if len(due) == 0 {
		return nil
	}
	e.lastAbsenceRevisit = now
	ops, err := e.store.QueuedOpsBySeq(due)
	if err != nil {
		return err
	}
	if len(ops) == 0 {
		return nil
	}
	e.beginDrainPass()
	var (
		blocked  blockedKeys
		dead     deadOutputs
		firstErr error
	)
	ran := 0
	for start := 0; start < len(ops); start += e.limits.DrainBatch {
		if start > 0 && e.drainSliceSpent() {
			break
		}
		end := min(start+e.limits.DrainBatch, len(ops))
		ran = end
		if err := e.drainBatch(ctx, ops[start:end], &blocked, &dead); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if isTerminal(err) {
				return err
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	if left, lerr := e.store.QueuedOpsBySeq(due); lerr == nil {
		e.log.Info("engine: re-checked ops awaiting an absence proof",
			"ops", ran, "settled", len(ops)-len(left), "left_for_next_slice", len(ops)-ran)
	}
	return firstErr
}
