package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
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

// TestReplacedOpKeepsItsPlace pins the order behind a download the server turned out to hold as a
// directory: the mkdir that replaces it runs before the queued rename of the same node, in the
// next pass and in a pass resumed right after the conversion.
func TestReplacedOpKeepsItsPlace(t *testing.T) {
	for _, sliced := range []bool{false, true} {
		t.Run(fmt.Sprintf("sliced=%t", sliced), func(t *testing.T) {
			pc := &pushClient{
				downloadErr: actions.ErrPathError,
				queryNode:   map[string]actions.Node{"photos": {Name: "photos", FileID: "fdir", IsDir: true}},
			}
			e, st, advance, _ := slowEngine(t, pc)
			e.limits.DrainBatch = 1
			if sliced {
				inner := e.transport.(*concTransport).client.(*slowClient)
				turn := inner.turn
				inner.turn = func() { turn(); advance(drainSliceMin) }
			}
			for _, op := range []store.Op{
				{Type: store.OpDownload, Direction: store.DirInbound, ViewID: 7, Path: "photos", FileID: "fdir"},
				{Type: store.OpRename, Direction: store.DirInbound, ViewID: 7, Path: "photos", NewPath: "pics", FileID: "fdir", IsDir: true},
			} {
				if _, err := st.Enqueue(op); err != nil {
					t.Fatalf("Enqueue: %v", err)
				}
			}
			_ = e.drainQueue(context.Background())
			if e.drainOwed() != sliced {
				t.Fatalf("owed = %t after the conversion, want %t", e.drainOwed(), sliced)
			}
			for i := 0; i < 5 && queued(t, st) > 0; i++ {
				_ = e.drainQueue(context.Background())
			}
			if left := queued(t, st); left != 0 {
				t.Fatalf("%d ops left", left)
			}
			if p, err := st.PathByID(7, "fdir"); err != nil || p != "pics" {
				t.Errorf("the node is tracked at %q (%v), want pics", p, err)
			}
			abs, err := e.abs(7, "pics")
			if err != nil {
				t.Fatalf("abs: %v", err)
			}
			if fi, err := os.Stat(abs); err != nil || !fi.IsDir() {
				t.Errorf("pics is not a directory on disk: %v", err)
			}
		})
	}
}

// pullClient answers every pull with one event after a minute and records which view was asked.
type pullClient struct {
	*pushClient
	tick  func()
	views []int64
}

func (c *pullClient) PullEvent(_ context.Context, view, _, since int64) ([]actions.Event, int64, error) {
	c.tick()
	c.views = append(c.views, view)
	return []actions.Event{{SyncID: since + 1, Action: "unknown", Path: "e"}}, since + 1, nil
}

// TestPullChangesSharesTheBudget pins the bound over several busy views: none is started once the
// budget is spent, and the next gap goes on with the one that was not reached.
func TestPullChangesSharesTheBudget(t *testing.T) {
	pc := &pushClient{}
	e, st, advance, _ := slowEngine(t, pc)
	c := &pullClient{pushClient: pc, tick: func() { advance(time.Minute) }}
	e.transport = &concTransport{client: c}
	v, err := st.GetView(7)
	if err != nil {
		t.Fatalf("GetView: %v", err)
	}
	v.InitialSyncDone = true
	for _, id := range []uint64{7, 8, 9} {
		v.Name = fmt.Sprintf("v%d", id)
		if err := st.PutView(id, v); err != nil {
			t.Fatalf("PutView: %v", err)
		}
	}
	for range 4 {
		e.lastViewRefresh = e.now()
		if err := e.pullChanges(context.Background()); err != nil {
			t.Fatalf("pullChanges: %v", err)
		}
	}
	if want := []int64{7, 7, 8, 8, 9, 9, 7, 7}; !slices.Equal(c.views, want) {
		t.Errorf("views pulled = %v, want %v", c.views, want)
	}
}

// TestByIDOverlapsFollowQueueOrder pins the relocated-download check: only a download AHEAD of a
// candidate, and only one whose current path overlaps it, keeps the candidate queued.
func TestByIDOverlapsFollowQueueOrder(t *testing.T) {
	e, st, _, _ := slowEngine(t, &pushClient{})
	for id, p := range map[string]string{"n1": "a/moved", "n2": "b"} {
		if err := st.PutBaseline(7, p, store.Baseline{FileType: "dir", FileID: id, State: store.StateSynced}); err != nil {
			t.Fatalf("PutBaseline: %v", err)
		}
	}
	cand := func(seq uint64, p string) sweepCandidate {
		return sweepCandidate{qo: store.QueuedOp{Seq: seq, Op: store.Op{ViewID: 7, Path: p}}}
	}
	down := func(seq uint64, id string) store.QueuedOp {
		return store.QueuedOp{Seq: seq, Op: store.Op{ViewID: 7, Path: "old-" + id, FileID: id}}
	}
	dirs := map[uint64]string{7: "Photos"}
	got, err := e.dropByIDOverlaps(context.Background(),
		[]sweepCandidate{cand(1, "a/moved/x"), cand(3, "a/moved/y"), cand(4, "a/z"), cand(5, "b/x"), cand(7, "b/y")},
		[]store.QueuedOp{down(2, "n1"), down(6, "n2"), down(8, "unknown")}, dirs)
	if err != nil {
		t.Fatalf("dropByIDOverlaps: %v", err)
	}
	var seqs []uint64
	for _, c := range got {
		seqs = append(seqs, c.qo.Seq)
	}
	if want := []uint64{1, 4, 5}; !slices.Equal(seqs, want) {
		t.Errorf("kept %v, want %v", seqs, want)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := e.dropByIDOverlaps(ctx, []sweepCandidate{cand(3, "a")}, []store.QueuedOp{down(2, "n1")}, dirs); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled check returned %v", err)
	}
}

// TestVanishedSourcesCostOneCheckPerDirectory pins the disk side of the sweep: files under one
// missing folder share its check, and a present folder answers for its files by one listing.
func TestVanishedSourcesCostOneCheckPerDirectory(t *testing.T) {
	e, st, _, _ := slowEngine(t, &pushClient{})
	here, err := e.abs(7, "here/kept.txt")
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(here), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(here, []byte("x"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	stats := 0
	e.lstat = func(p string) (os.FileInfo, error) { stats++; return os.Lstat(p) }
	var cands []sweepCandidate
	add := func(p string) {
		cands = append(cands, sweepCandidate{qo: store.QueuedOp{Op: store.Op{Type: store.OpUpload, ViewID: 7, Path: p}}})
	}
	for i := range 500 {
		add(fmt.Sprintf("gone/deep/f%d", i))
		add(fmt.Sprintf("here/f%d", i))
	}
	add("here/kept.txt")
	add("../escape")
	kept, err := e.keepVanishedSources(context.Background(), cands)
	if err != nil {
		t.Fatalf("keepVanishedSources: %v", err)
	}
	if len(kept) != 1000 {
		t.Errorf("%d candidates kept, want the 1000 vanished ones", len(kept))
	}
	if stats > 10 {
		t.Errorf("%d stats for three directories", stats)
	}
	_ = st
}
