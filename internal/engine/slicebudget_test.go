package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

// slowClient is a server on which every listing and probe takes turn of the test's clock.
type slowClient struct {
	*pushClient
	turn func()
}

func (c *slowClient) QueryNode(ctx context.Context, view int64, p string) (actions.Node, error) {
	c.turn()
	return c.pushClient.QueryNode(ctx, view, p)
}

func (c *slowClient) List(ctx context.Context, view int64, p string) ([]actions.Node, bool, error) {
	c.turn()
	return c.pushClient.List(ctx, view, p)
}

const slowTurn = 10 * time.Second

// slowEngine is an engine with one worker against pc, each of whose turns takes slowTurn. late
// counts the turns that began after the running slice was spent.
func slowEngine(t *testing.T, pc *pushClient) (e *Engine, st *store.Store, advance func(time.Duration), late *int) {
	t.Helper()
	e, st, _ = outboundEngine(t, pc, "Photos", "root1")
	e.log = discardLogger()
	e.limits.Workers, e.limits.DrainBatch = 1, 2
	var mu sync.Mutex
	at := time.Unix(1_750_000_000, 0)
	e.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return at }
	advance = func(d time.Duration) { mu.Lock(); defer mu.Unlock(); at = at.Add(d) }
	e.sweepSleep = func(_ context.Context, d time.Duration) error { advance(d); return nil }
	late = new(int)
	var lateMu sync.Mutex
	e.transport = &concTransport{client: &slowClient{pushClient: pc, turn: func() {
		lateMu.Lock()
		defer lateMu.Unlock()
		if e.drainSliceSpent() {
			*late++
		}
		advance(slowTurn)
	}}}
	return e, st, advance, late
}

// TestAbsenceRecheckStopsWithTheSlice pins the bound: a large set of due re-checks runs until the
// slice is spent, plus at most the batch in hand, and the rest stay due for the next slice.
func TestAbsenceRecheckStopsWithTheSlice(t *testing.T) {
	const n = 100
	pc := &pushClient{
		queryNodeErrByPath: map[string]error{},
		listResult:         map[string][]actions.Node{viewRootPath: {{Name: "other", FileID: "fo"}}},
	}
	e, st, advance, _ := slowEngine(t, pc)
	for i := range n {
		p := fmt.Sprintf("g%03d.txt", i)
		pc.queryNodeErrByPath[p] = actions.ErrPathError
		if err := st.PutBaseline(7, p, store.Baseline{FileType: "file", LocalHash: "h", LocalSize: 1, State: store.StatePending}); err != nil {
			t.Fatalf("PutBaseline: %v", err)
		}
		op := store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: p, LocalHash: "h", LocalSize: 1, BaseWasSynced: true}
		seq, err := st.Enqueue(op)
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		e.noteAbsenceRevisit(store.QueuedOp{Seq: seq, Op: op}, errAbsenceInconclusive)
	}
	advance(absenceRevisitAfter)
	e.startDrainSlice()
	end := e.drainSlice.end
	_ = e.revisitAbsences(context.Background())
	if over := e.now().Sub(end); over < 0 || over > 2*time.Minute {
		t.Errorf("the re-check ended %s after the slice; want it to use the slice and at most one batch more", over)
	}
	if due := len(e.dueAbsenceRevisits()); due == 0 {
		t.Error("nothing is left due; the unprocessed re-checks were lost")
	}

	// A slice already spent still gets one batch, so a proof cannot starve.
	advance(absenceRevisitEvery)
	probes := len(pc.queryNodeCalls)
	_ = e.revisitAbsences(context.Background())
	if len(pc.queryNodeCalls) == probes {
		t.Error("a re-check pass in a spent slice ran nothing")
	}
}

// sweepSlices runs the sweep one slice after another until it no longer asks to go on, and
// returns how many slices that took.
func sweepSlices(t *testing.T, e *Engine) int {
	t.Helper()
	e.wantVanishedSweep()
	for n := 1; n <= 100; n++ {
		e.startDrainSlice()
		if err := e.maybeSweepVanished(context.Background()); err != nil {
			t.Fatalf("maybeSweepVanished: %v", err)
		}
		if !e.vanishedSweep.again {
			return n
		}
	}
	t.Fatal("the sweep never stopped asking for another slice")
	return 0
}

// TestSweepStopsWithTheSliceAndGoesOn pins the bound on vanished files spread over many
// directories the server holds: once the slice is spent only the directory in hand is finished
// (its parent's listing may have used the last of it), and later sweeps do the rest.
func TestSweepStopsWithTheSliceAndGoesOn(t *testing.T) {
	const dirs = 100
	pc := &pushClient{listResult: map[string][]actions.Node{}}
	for i := range dirs {
		pc.listResult[fmt.Sprintf("d%03d", i)] = []actions.Node{{Name: "kept", FileID: "k"}}
	}
	listAncestors(pc)
	e, st, _, late := slowEngine(t, pc)
	for i := range dirs {
		seedFreshCreates(t, st, fmt.Sprintf("d%03d", i), 1)
	}
	n := sweepSlices(t, e)
	if n < 2 {
		t.Errorf("the sweep took %d slice(s); the test needs one that outlasts a slice", n)
	}
	if *late > n {
		t.Errorf("%d requests began after a slice was spent, over %d slices; want at most one each", *late, n)
	}
	if left := queued(t, st); left != 0 {
		t.Errorf("%d vanished creates left", left)
	}
}

// TestCutShortSweepGetsPastWhatItCannotDrop pins the progress rule: directories whose files the
// server does hold yield nothing, so sweeps that re-read them every slice would never reach the
// droppable ones behind, nor let the queue go on.
func TestCutShortSweepGetsPastWhatItCannotDrop(t *testing.T) {
	const present, free = 60, 20
	pc := &pushClient{listResult: map[string][]actions.Node{}}
	for i := range present + free {
		name := "f000.txt"
		if i >= present {
			name = "kept"
		}
		pc.listResult[fmt.Sprintf("d%03d", i)] = []actions.Node{{Name: name, FileID: "k"}}
	}
	listAncestors(pc)
	e, st, _, late := slowEngine(t, pc)
	for i := range present + free {
		seedFreshCreates(t, st, fmt.Sprintf("d%03d", i), 1)
	}
	n := sweepSlices(t, e)
	if left := queued(t, st); left != present {
		t.Errorf("%d creates left, want the %d the server holds a node for", left, present)
	}
	if *late > n {
		t.Errorf("%d requests began after a slice was spent, over %d slices; want at most one each", *late, n)
	}
}

// TestSweepLateInASliceConfirmsRootsInTheNext pins the retry: a sweep with no time left for the
// second observation drops nothing on one, and the next slice completes the proof.
func TestSweepLateInASliceConfirmsRootsInTheNext(t *testing.T) {
	pc := &pushClient{
		queryNodeErrByPath: map[string]error{"gone": actions.ErrPathError},
		listResult:         map[string][]actions.Node{viewRootPath: {{Name: "other", FileID: "o"}}},
	}
	e, st, advance, late := slowEngine(t, pc)
	seedFreshCreates(t, st, "gone/deep", missingRootWaitMin)
	e.wantVanishedSweep()
	e.startDrainSlice()
	advance(drainSliceMin - 50*time.Second)
	if err := e.maybeSweepVanished(context.Background()); err != nil {
		t.Fatalf("maybeSweepVanished: %v", err)
	}
	if left := queued(t, st); left != missingRootWaitMin {
		t.Fatalf("%d creates left after one observation of their root, want all %d", left, missingRootWaitMin)
	}
	if !e.drainSliceSpent() || !e.vanishedSweep.again {
		t.Fatalf("spent = %t, again = %t; want the slice given up and the sweep resumed in the next", e.drainSliceSpent(), e.vanishedSweep.again)
	}
	sweepSlices(t, e)
	if left := queued(t, st); left != 0 || *late != 0 {
		t.Errorf("%d creates left, %d late requests; want none", left, *late)
	}
}

// TestSweepWithoutProgressGivesUp pins the other end of the retry: roots too many to observe
// twice in a slice do not hold the queue for good.
func TestSweepWithoutProgressGivesUp(t *testing.T) {
	e := &Engine{now: time.Now}
	cut := sweepProof{cut: true}
	if !e.sweepResumes(cut, 0) || e.sweepResumes(cut, 0) {
		t.Error("a sweep cut short without progress must be retried exactly once")
	}
	if !e.sweepResumes(cut, 1) || !e.sweepResumes(sweepProof{cut: true, newlyAsked: 1}, 0) {
		t.Error("a sweep cut short with progress must go on")
	}
	if e.sweepResumes(sweepProof{}, 5) {
		t.Error("a finished sweep must not go on")
	}
}

// TestCutShortSweepKeepsItsError pins that a lost connection still ends a sliced sweep.
func TestCutShortSweepKeepsItsError(t *testing.T) {
	e, st, _, _ := slowEngine(t, &pushClient{listErr: actions.ErrConnBroken})
	seedFreshCreates(t, st, "a", 3)
	e.wantVanishedSweep()
	e.startDrainSlice()
	if err := e.maybeSweepVanished(context.Background()); !errors.Is(err, actions.ErrConnBroken) {
		t.Fatalf("maybeSweepVanished = %v, want the broken connection", err)
	}
}
