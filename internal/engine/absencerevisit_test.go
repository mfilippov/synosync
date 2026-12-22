package engine

import (
	"context"
	"fmt"
	"path"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

// seedVanishedCreate queues a fresh create whose local source is gone and that the server never
// received: the parent listing omits it and its own path answers the path-error sentinel. That is
// the shape a large local delete leaves behind for every not-yet-pushed file under it.
func seedVanishedCreate(t *testing.T) (*Engine, *store.Store, func(time.Duration)) {
	t.Helper()
	c := &pushClient{
		queryNodeErrByPath: map[string]error{"gone.txt": actions.ErrPathError},
		listResult:         map[string][]actions.Node{viewRootPath: {{Name: "other", FileID: "fo"}}},
	}
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	advance := stubClock(e)
	if err := st.PutBaseline(7, "gone.txt", store.Baseline{
		FileType: "file", LocalHash: "h1", LocalSize: 5, State: store.StatePending,
	}); err != nil {
		t.Fatalf("seed baseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{
		Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: "gone.txt",
		LocalHash: "h1", LocalSize: 5, LocalMTime: 100,
		// A synced base keeps it on the per-op path: the bulk sweep (vanishedsweep.go) takes
		// only fresh creates, and this fixture exercises the re-check itself.
		BaseWasSynced: true,
	}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	return e, st, advance
}

func queued(t *testing.T, st *store.Store) int {
	t.Helper()
	n, err := st.PendingLen()
	if err != nil {
		t.Fatalf("PendingLen: %v", err)
	}
	return n
}

// TestAbsenceRecheckSettlesAVanishedCreateInsideTheSpan pins the live fix: the vanished create's
// absence needs a second, corroborating probe in a later pass, and the re-check gives it one a
// minute and a quarter later - past the wall-clock floor, inside the span - so it settles without
// waiting for a main pass that, over a large queue, would come hours later.
func TestAbsenceRecheckSettlesAVanishedCreateInsideTheSpan(t *testing.T) {
	e, st, advance := seedVanishedCreate(t)
	ctx := context.Background()

	_ = e.drainQueue(ctx) // first probe: one confirmation, the op stays queued
	if queued(t, st) != 1 {
		t.Fatalf("a single probe settled the absence; want it left for corroboration")
	}

	advance(absenceRevisitAfter - time.Second)
	if err := e.revisitAbsences(ctx); err != nil {
		t.Fatalf("revisitAbsences before the floor: %v", err)
	}
	if queued(t, st) != 1 {
		t.Fatalf("the re-check ran before absenceRevisitAfter; its probe could not have counted")
	}

	advance(time.Second)
	_ = e.revisitAbsences(ctx)
	if n := queued(t, st); n != 0 {
		t.Fatalf("after the re-check %d op(s) remain; want the corroborated vanished create resolved", n)
	}
	if _, err := st.GetBaseline(7, "gone.txt"); !isNotFound(err) {
		t.Errorf("GetBaseline after the resolved vanished create = %v, want the pending record dropped", err)
	}
}

// TestAbsenceProofCannotCompleteAcrossLongPasses documents the failure the re-check exists for:
// with only main passes, each further apart than absenceStreakMaxSpan as on a large queue, every
// probe restarts the run and the vanished create never settles.
func TestAbsenceProofCannotCompleteAcrossLongPasses(t *testing.T) {
	e, st, advance := seedVanishedCreate(t)
	for i := 0; i < 5; i++ {
		_ = e.drainQueue(context.Background())
		advance(absenceStreakMaxSpan + time.Minute)
	}
	if queued(t, st) != 1 {
		t.Fatalf("the op settled across passes past the span; the corroboration rule changed")
	}
	if due := e.dueAbsenceRevisits(); len(due) != 0 {
		t.Errorf("a re-check past the span is due: %v; it would restart the run, not continue it", due)
	}
}

// TestAbsenceRecheckGivesUpAfterItsTries pins the bound and the scope: an op whose probes keep
// failing is re-checked at most absenceRevisitMaxTries times, then left to the main passes, and only
// an outbound upload or remove still gathering an absence proof is entered at all.
func TestAbsenceRecheckGivesUpAfterItsTries(t *testing.T) {
	e, _, advance := seedVanishedCreate(t)
	upload := store.QueuedOp{Seq: 42, Op: store.Op{Type: store.OpUpload, Direction: store.DirOutbound, Path: "x"}}
	pending := fmt.Errorf("probe: %w", errAbsenceInconclusive)
	e.noteAbsenceRevisit(upload, pending)
	for i := 0; i < absenceRevisitMaxTries; i++ {
		advance(absenceRevisitAfter)
		if due := e.dueAbsenceRevisits(); len(due) != 1 {
			t.Fatalf("try %d: due = %v, want the op", i+1, due)
		}
		e.noteAbsenceRevisit(upload, pending) // the re-check ran it and it failed the same way
	}
	advance(absenceRevisitAfter)
	if due := e.dueAbsenceRevisits(); len(due) != 0 {
		t.Fatalf("due after %d tries = %v, want none", absenceRevisitMaxTries, due)
	}

	for _, tc := range []struct {
		name string
		qo   store.QueuedOp
		err  error
	}{
		{"another failure", store.QueuedOp{Seq: 43, Op: upload.Op}, errNoOutbound},
		{"a bare path error", store.QueuedOp{Seq: 44, Op: upload.Op}, actions.ErrPathError},
		{"a rename", store.QueuedOp{Seq: 45, Op: store.Op{Type: store.OpRename, Direction: store.DirOutbound, Path: "x", NewPath: "y"}}, pending},
		{"an inbound op", store.QueuedOp{Seq: 46, Op: store.Op{Type: store.OpRemove, Direction: store.DirInbound, Path: "x"}}, pending},
	} {
		e.noteAbsenceRevisit(tc.qo, tc.err)
		advance(absenceRevisitAfter)
		if due := e.dueAbsenceRevisits(); len(due) != 0 {
			t.Errorf("%s was entered for a re-check: %v", tc.name, due)
		}
	}
}

// TestAbsenceRecheckSettlesADeepVanishedCreate pins that the tries bound covers a vanished file
// several missing directories deep: every missing ancestor is a rung that needs its own two
// probes, one level per re-check, so depth d settles after d+1 re-checks.
func TestAbsenceRecheckSettlesADeepVanishedCreate(t *testing.T) {
	const depth = 6
	e, st, advance := seedDeepVanishedCreate(t, depth)
	_ = e.drainQueue(context.Background())
	for i := 1; i <= absenceRevisitMaxTries; i++ {
		advance(absenceRevisitEvery)
		_ = e.revisitAbsences(context.Background())
		if queued(t, st) == 0 {
			if i != depth+1 {
				t.Errorf("settled after %d re-checks, want %d (one per missing level plus the file)", i, depth+1)
			}
			return
		}
	}
	t.Fatalf("a vanished file %d missing levels deep never settled within the re-check bound", depth)
}

// TestAbsenceRecheckPassesAreSpaced pins the cadence: re-check passes run at most once per
// absenceRevisitEvery however often they are asked for, so they cannot advance the drain pass fast
// enough to age a settled ancestor verdict out from under a deep chain.
func TestAbsenceRecheckPassesAreSpaced(t *testing.T) {
	e, st, advance := seedDeepVanishedCreate(t, 3) // needs several re-checks, so it stays due
	ctx := context.Background()
	_ = e.drainQueue(ctx)
	advance(absenceRevisitAfter)
	_ = e.revisitAbsences(ctx)
	if queued(t, st) != 1 {
		t.Fatalf("the deep chain settled on its first re-check; the test needs one still due")
	}
	first := e.drainPass
	advance(absenceRevisitAfter) // due again, but inside the period
	_ = e.revisitAbsences(ctx)
	if e.drainPass != first {
		t.Fatalf("a re-check pass ran %s after the last one; want at most one per %s",
			absenceRevisitAfter, absenceRevisitEvery)
	}
}

// seedDeepVanishedCreate queues a vanished create depth directories deep, every one of them
// missing on the server too.
func seedDeepVanishedCreate(t *testing.T, depth int) (*Engine, *store.Store, func(time.Duration)) {
	t.Helper()
	qe, le := map[string]error{}, map[string]error{}
	var dirs []string
	p := ""
	for i := 0; i < depth; i++ {
		p = path.Join(p, fmt.Sprintf("d%d", i))
		dirs = append(dirs, p)
		qe[p], le[p] = actions.ErrPathError, actions.ErrPathError
	}
	file := p + "/f.txt"
	qe[file] = actions.ErrPathError
	c := &pushClient{queryNodeErrByPath: qe, listErrByPath: le,
		listResult: map[string][]actions.Node{viewRootPath: {{Name: "other", FileID: "fo"}}}}
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	e.log = discardLogger()
	advance := stubClock(e)
	for i, d := range dirs {
		if err := st.PutBaseline(7, d, store.Baseline{FileType: "dir", FileID: fmt.Sprintf("dir%d", i), State: store.StateSynced}); err != nil {
			t.Fatalf("seed dir baseline: %v", err)
		}
	}
	if err := st.PutBaseline(7, file, store.Baseline{FileType: "file", LocalHash: "h1", LocalSize: 5, State: store.StatePending}); err != nil {
		t.Fatalf("seed baseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: file, LocalHash: "h1", LocalSize: 5, BaseWasSynced: true}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	return e, st, advance
}

// TestAbsenceRecheckSettlesAVanishedRemove pins the remove side: a local delete whose node the
// server no longer has needs the same second probe, and its failure must carry the
// still-corroborating sentinel so the re-check, not a main pass hours later, gives it that probe.
func TestAbsenceRecheckSettlesAVanishedRemove(t *testing.T) {
	c := &pushClient{
		removeErr:          actions.ErrPathError,
		listResult:         map[string][]actions.Node{"docs": {{Name: "other.txt", FileID: "fo"}}},
		queryNodeErrByPath: map[string]error{"docs/f.txt": actions.ErrPathError},
	}
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	e.log = discardLogger()
	advance := stubClock(e)
	seedRemoveOpAt(t, st, "docs/f.txt")
	ctx := context.Background()

	_ = e.drainQueue(ctx)
	if queued(t, st) != 1 {
		t.Fatalf("one probe settled the remove; the corroboration rule is not under test")
	}
	if due := len(e.absenceRevisits); due != 1 {
		t.Fatalf("the unproved remove was not entered for a re-check (%d entries)", due)
	}
	advance(absenceRevisitEvery)
	if err := e.revisitAbsences(ctx); err != nil {
		t.Fatalf("revisitAbsences: %v", err)
	}
	if queued(t, st) != 0 {
		t.Fatalf("the re-check left the corroborated remove queued")
	}
}
