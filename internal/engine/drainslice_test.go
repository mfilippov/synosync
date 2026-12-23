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

// sliceClient is a server on which every mkdir takes a minute of the test's clock, so a drain of
// a few directories outlasts its slice.
type sliceClient struct {
	*pushClient
	tick  func()
	mu    sync.Mutex
	fail  map[string]bool
	made  []string
	polls int
	pulls int
	log   int64 // the event log's head; each pull takes a minute and returns one event
}

func (c *sliceClient) Mkdir(_ context.Context, _, name string, _, _ int64) (actions.Node, error) {
	c.tick()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fail[name] {
		return actions.Node{}, errors.New("transient")
	}
	c.made = append(c.made, name)
	return actions.Node{FileID: "id-" + name, IsDir: true}, nil
}

func (c *sliceClient) LongPoll(context.Context, []actions.Subscription, int) ([]int64, error) {
	c.polls++
	return nil, nil
}

func (c *sliceClient) PullEvent(_ context.Context, _, _, since int64) ([]actions.Event, int64, error) {
	c.pulls++
	if since >= c.log {
		return nil, since, nil
	}
	c.tick()
	return []actions.Event{{SyncID: since + 1, Action: "unknown", Path: "e"}}, since + 1, nil
}

func sliceEngine(t *testing.T) (*Engine, *store.Store, *sliceClient, func(paths ...string)) {
	t.Helper()
	c := &sliceClient{pushClient: &pushClient{}, fail: map[string]bool{}}
	e, st, viewDir := outboundEngine(t, c.pushClient, "Photos", "root1")
	e.transport = &concTransport{client: c}
	e.log = discardLogger()
	e.limits.DrainBatch = 2
	var mu sync.Mutex
	at := time.Unix(1_750_000_000, 0)
	e.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return at }
	c.tick = func() { mu.Lock(); defer mu.Unlock(); at = at.Add(time.Minute) }
	enqueue := func(paths ...string) {
		t.Helper()
		for _, p := range paths {
			if err := os.MkdirAll(filepath.Join(viewDir, filepath.FromSlash(p)), 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := st.PutBaseline(7, p, store.Baseline{FileType: "dir", State: store.StatePending}); err != nil {
				t.Fatalf("PutBaseline: %v", err)
			}
			if _, err := st.Enqueue(store.Op{Type: store.OpMkdir, Direction: store.DirOutbound, ViewID: 7, Path: p}); err != nil {
				t.Fatalf("Enqueue: %v", err)
			}
		}
	}
	return e, st, c, enqueue
}

func backlog(n int) []string {
	var out []string
	for i := range n {
		out = append(out, fmt.Sprintf("d%02d", i))
	}
	return out
}

// TestDrainYieldsAndRunsNewChangesFirst pins the point of slicing: a drain with a long backlog
// returns, an independent change enqueued meanwhile runs ahead of what is left, one that depends
// on the backlog still waits for it, and the pass then finishes from where it stopped.
func TestDrainYieldsAndRunsNewChangesFirst(t *testing.T) {
	e, st, c, enqueue := sliceEngine(t)
	enqueue(backlog(20)...)
	if err := e.drainQueue(context.Background()); err != nil {
		t.Fatalf("drainQueue: %v", err)
	}
	done := len(c.made)
	if !e.drainOwed() || done == 0 || done == 20 {
		t.Fatalf("owed = %t after %d of 20 ops; want the drain to yield part-way", e.drainOwed(), done)
	}
	enqueue("fresh", "d19/child")
	for i := 0; e.drainOwed(); i++ {
		if i > 20 {
			t.Fatal("the pass never finished")
		}
		if err := e.drainQueue(context.Background()); err != nil {
			t.Fatalf("drainQueue: %v", err)
		}
	}
	if left := queued(t, st); left != 0 {
		t.Fatalf("%d ops left", left)
	}
	if c.made[done] != "fresh" {
		t.Errorf("order after the yield = %v; want the independent new change first", c.made[done:])
	}
	if slices.Index(c.made, "child") < slices.Index(c.made, "d19") {
		t.Errorf("order = %v; the new child ran ahead of the queued create of its parent", c.made)
	}
	if len(c.made) != 22 {
		t.Errorf("%d creates for 22 ops: %v", len(c.made), c.made)
	}
}

// TestResumedPassKeepsBlockedOrder pins the rebuilt blocked keys: an op an earlier slice left
// queued still holds back its dependants in a later one.
func TestResumedPassKeepsBlockedOrder(t *testing.T) {
	e, st, c, enqueue := sliceEngine(t)
	c.fail["d00"] = true
	enqueue(append(backlog(20), "d00/child")...)
	_ = e.drainQueue(context.Background())
	if !e.drainOwed() {
		t.Fatal("the drain did not yield")
	}
	probe := *e.drainSlice.owed
	blocked, _, err := e.resumeDrain(context.Background(), &probe)
	if err != nil || !blocked.conflicts(serializeKeys("Photos", store.Op{Path: "d00/child"})) || blocked.conflicts(serializeKeys("Photos", store.Op{Path: "d01"})) {
		t.Fatalf("resumed blocked keys = %+v (%v); want exactly the failed op's", blocked, err)
	}
	c.mu.Lock()
	c.fail["d00"] = false // it would succeed now, but only the next pass retries it
	c.mu.Unlock()
	for e.drainOwed() {
		_ = e.drainQueue(context.Background())
	}
	if slices.Contains(c.made, "child") {
		t.Fatalf("the child ran in the pass its parent failed in: %v", c.made)
	}
	if left := queued(t, st); left != 2 {
		t.Fatalf("%d ops left; want the failed parent and its child", left)
	}
	for i := 0; i < 5 && queued(t, st) > 0; i++ {
		_ = e.drainQueue(context.Background())
	}
	if p, ch := slices.Index(c.made, "d00"), slices.Index(c.made, "child"); p < 0 || ch < p {
		t.Fatalf("order = %v; want the parent, then the child", c.made)
	}
}

// TestCyclePullsWithoutHoldingWhileOwed pins the loop: a yielded drain is followed by a pull of
// the views' events, not by the long poll, which would hold the rest of the queue.
func TestCyclePullsWithoutHoldingWhileOwed(t *testing.T) {
	e, st, c, enqueue := sliceEngine(t)
	v, err := st.GetView(7)
	if err != nil {
		t.Fatalf("GetView: %v", err)
	}
	v.InitialSyncDone = true
	if err := st.PutView(7, v); err != nil {
		t.Fatalf("PutView: %v", err)
	}
	e.lastScan, e.lastViewRefresh, e.scanInterval = e.now(), e.now(), 24*time.Hour
	enqueue(backlog(20)...)
	if err := e.cycle(context.Background()); err != nil {
		t.Fatalf("cycle: %v", err)
	}
	if !e.drainOwed() || c.pulls != 1 || c.polls != 0 {
		t.Fatalf("owed = %t, pulls = %d, long polls = %d; want a pull and no long poll", e.drainOwed(), c.pulls, c.polls)
	}
	for i := 0; c.polls == 0; i++ {
		if i > 20 {
			t.Fatal("the loop never got back to the long poll")
		}
		e.lastViewRefresh = e.now()
		if err := e.cycle(context.Background()); err != nil {
			t.Fatalf("cycle: %v", err)
		}
	}
	if left := queued(t, st); left != 0 {
		t.Fatalf("long-polled with %d ops still to run", left)
	}
}

// TestFreshLaneHoldsBackWhatOlderOpsTouch pins every kind of overlap the lane compares: declared
// paths, the same node under another path, a node's currently indexed path, and all of them again
// through a fresh op that is itself held back.
func TestFreshLaneHoldsBackWhatOlderOpsTouch(t *testing.T) {
	e, st, _, _ := sliceEngine(t)
	if err := st.PutBaseline(7, "moved/now", store.Baseline{FileID: "n2", FileType: "dir", State: store.StateSynced}); err != nil {
		t.Fatalf("PutBaseline: %v", err)
	}
	add := func(op store.Op) uint64 {
		op.ViewID = 7
		seq, err := st.Enqueue(op)
		if err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
		return seq
	}
	add(store.Op{Type: store.OpRemove, Direction: store.DirOutbound, Path: "tree/a", FileID: "n1"})
	tail := add(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, Path: "moved/now/f.txt"})
	for _, op := range []store.Op{
		{Type: store.OpRemove, Direction: store.DirInbound, Path: "tree"},
		{Type: store.OpDownload, Direction: store.DirInbound, Path: "elsewhere/x", FileID: "n1"},
		{Type: store.OpMkdir, Direction: store.DirInbound, Path: "moved-again", FileID: "n2"},
		{Type: store.OpDownload, Direction: store.DirInbound, Path: "free/x", FileID: "n9"},
		// behind a FRESH op that is itself held back, by path and by node
		{Type: store.OpUpload, Direction: store.DirOutbound, Path: "elsewhere/x/y"},
		{Type: store.OpRemove, Direction: store.DirInbound, Path: "third/place", FileID: "n2"},
		// its node has a dead mark from the running pass
		{Type: store.OpRename, Direction: store.DirInbound, Path: "r/from", NewPath: "r/to", FileID: "n3"},
	} {
		add(op)
	}
	fresh, err := st.PendingOpsNFrom(tail, 0)
	if err != nil {
		t.Fatalf("PendingOpsNFrom: %v", err)
	}
	var dead deadOutputs
	dead.add("n3", "whatever")
	run, err := e.freshRunnable(context.Background(), fresh, &drainResume{tail: tail, dead: dead})
	if err != nil {
		t.Fatalf("freshRunnable: %v", err)
	}
	var got []string
	for _, qo := range run {
		got = append(got, qo.Path)
	}
	if !slices.Equal(got, []string{"free/x"}) {
		t.Errorf("runnable = %v, want only free/x", got)
	}
}

// TestPassEndsDespiteArrivals pins the fixed end of a sliced pass: while new ops that must wait for
// the backlog keep arriving, an op the pass failed still gets its next pass.
func TestPassEndsDespiteArrivals(t *testing.T) {
	e, _, c, enqueue := sliceEngine(t)
	c.fail["d00"] = true
	enqueue(backlog(20)...)
	_ = e.drainQueue(context.Background())
	c.mu.Lock()
	c.fail["d00"] = false
	c.mu.Unlock()
	for i := range 30 {
		for j := range 12 { // more than one slice drains
			enqueue(fmt.Sprintf("d19/n%02d-%02d", i, j))
		}
		_ = e.drainQueue(context.Background())
		if slices.Contains(c.made, "d00") {
			return
		}
	}
	t.Fatal("the failed op was never retried while new ops kept arriving")
}

// TestDeadFeederSurvivesThePassBoundary pins the doom marks of a sliced pass: a rename the pass
// never reached is judged against the feeder that died in it, and an op ordered ahead of that
// feeder is not.
func TestDeadFeederSurvivesThePassBoundary(t *testing.T) {
	e, st, _, enqueue := sliceEngine(t)
	enqueue(backlog(3)...)
	last, err := st.LastQueuedSeq()
	if err != nil {
		t.Fatalf("LastQueuedSeq: %v", err)
	}
	pass := drainResume{afterSeq: last - 1, passEnd: last - 1}
	pass.dead.add("n1", "k")
	if err := e.yieldDrain(pass); err != nil {
		t.Fatalf("yieldDrain: %v", err)
	}
	r := e.takeDrainResume()
	if r == nil || !r.newPass || r.afterSeq != 0 {
		t.Fatalf("resume = %+v, want a new pass from the head", r)
	}
	if run, err := e.freshRunnable(context.Background(), []store.QueuedOp{{Seq: last + 1, Op: store.Op{
		Type: store.OpRename, Direction: store.DirInbound, ViewID: 7, Path: "x", NewPath: "y", FileID: "n1",
	}}}, r); err != nil || len(run) != 0 {
		t.Errorf("runnable = %v (%v); want the rename of the dead node held", run, err)
	}
	if r.dead.has("n1", "k") || r.pageLimit() != last-1 {
		t.Errorf("mark active at the head (limit %d); want it only past %d", r.pageLimit(), last-1)
	}
	r.advance(last - 1)
	if !r.dead.has("n1", "k") || r.pageLimit() != 0 {
		t.Error("the mark did not take effect past the end of the pass that made it")
	}
}

// TestDeadFeederSurvivesAColdStart pins the marks across a cold start that begins between two
// slices: its own pass starts at the head and may be cut short, and the marks outlive both.
func TestDeadFeederSurvivesAColdStart(t *testing.T) {
	e, st, _, enqueue := sliceEngine(t)
	enqueue(backlog(6)...)
	last, err := st.LastQueuedSeq()
	if err != nil {
		t.Fatalf("LastQueuedSeq: %v", err)
	}
	pass := drainResume{afterSeq: last - 1}
	pass.dead.add("n1", "k")
	if err := e.yieldDrain(pass); err != nil {
		t.Fatalf("yieldDrain: %v", err)
	}
	windows := 0
	e.coldIngest = func() bool { windows++; return windows > 1 } // one window, then the walk is done
	if err := e.drainQueue(context.Background()); err != nil {
		t.Fatalf("drainQueue: %v", err)
	}
	e.coldIngest = nil
	r := e.takeDrainResume()
	if r == nil {
		t.Fatal("the cold start's pass dropped the marks")
	}
	if !r.marked("n1") || r.pageLimit() != last-1 || r.afterSeq >= last-1 {
		t.Errorf("resume = %+v; want the mark kept for ops past %d", r, last-1)
	}

	// A second takeover, before the first marks' reach begins, keeps each generation's own reach.
	r.dead.add("n2", "k")
	cut := r.afterSeq
	r = r.next()
	if r.pageLimit() != cut {
		t.Fatalf("limit = %d, want the newer marks to count past %d", r.pageLimit(), cut)
	}
	r.advance(cut)
	if !r.dead.has("n2", "k") || r.dead.has("n1", "k") || r.pageLimit() != last-1 {
		t.Errorf("past %d: dead = %+v, limit %d; want only the newer mark active", cut, r.dead, r.pageLimit())
	}
}

// TestLaneMarksCountFromTheHead pins the marks of a pass that was taken over before its cursor
// moved: only the fresh lane had run, and its marks are active at once.
func TestLaneMarksCountFromTheHead(t *testing.T) {
	r := &drainResume{newPass: true}
	r.dead.add("n1", "k")
	n := r.next()
	if !n.dead.has("n1", "k") || n.pageLimit() != 0 {
		t.Fatalf("next = %+v (limit %d); want the mark active from the head", n, n.pageLimit())
	}
}

// TestPullChangesIsBounded pins the other half of sharing the loop: a long event backlog is read a
// budget at a time, from the cursor the last pull committed, so it cannot stop the queue.
func TestPullChangesIsBounded(t *testing.T) {
	e, st, c, _ := sliceEngine(t)
	v, err := st.GetView(7)
	if err != nil {
		t.Fatalf("GetView: %v", err)
	}
	v.InitialSyncDone = true
	if err := st.PutView(7, v); err != nil {
		t.Fatalf("PutView: %v", err)
	}
	c.log = 5
	for i, want := range []int64{2, 4, 5} { // two one-minute pages fill the budget
		e.lastViewRefresh = e.now()
		if err := e.pullChanges(context.Background()); err != nil {
			t.Fatalf("pullChanges: %v", err)
		}
		if got, err := e.cursor(7); err != nil || got != want {
			t.Fatalf("cursor after pull %d = %d (%v), want %d", i, got, err, want)
		}
	}
}

// TestDrainSliceLen pins how a slice follows the gap before it.
func TestDrainSliceLen(t *testing.T) {
	for _, tc := range []struct{ gap, want time.Duration }{
		{0, 5 * time.Minute},
		{30 * time.Second, 5 * time.Minute},
		{90 * time.Second, 450 * time.Second},
		{3 * time.Minute, 10 * time.Minute},
		{20 * time.Minute, 40 * time.Minute},
	} {
		if got := drainSliceLen(tc.gap); got != tc.want {
			t.Errorf("drainSliceLen(%v) = %v, want %v", tc.gap, got, tc.want)
		}
	}
}
