package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/store"
)

// seedVanishedSiblings queues n vanished fresh creates under dir, every directory of which is
// missing on the server too.
func seedVanishedSiblings(t *testing.T, dir string, n int) (*Engine, *store.Store, *pushClient, func(time.Duration)) {
	t.Helper()
	qe, le := map[string]error{}, map[string]error{}
	for d := dir; d != "."; d = pathDir(d) {
		qe[d], le[d] = actions.ErrPathError, actions.ErrPathError
	}
	c := &pushClient{queryNodeErrByPath: qe, listErrByPath: le,
		listResult: map[string][]actions.Node{viewRootPath: {{Name: "other", FileID: "fo"}}}}
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	e.log = discardLogger()
	advance := stubClock(e)
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("%s/f%03d.txt", dir, i)
		qe[p] = actions.ErrPathError
		if err := st.PutBaseline(7, p, store.Baseline{FileType: "file", LocalHash: "h", LocalSize: 1, State: store.StatePending}); err != nil {
			t.Fatalf("seed baseline: %v", err)
		}
		if _, err := st.Enqueue(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: p, LocalHash: "h", LocalSize: 1, BaseWasSynced: true}); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	return e, st, c, advance
}

func pathDir(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[:i]
		}
	}
	return "."
}

func countCalls(calls []string, p string) int {
	n := 0
	for _, c := range calls {
		if c == p {
			n++
		}
	}
	return n
}

// TestVanishedSiblingsShareTheirAncestorAnswers pins the saving: under a mass delete, siblings
// under a missing directory chain list and probe each ancestor once per pass, not once per file,
// while every file's own path is still probed fresh, both times, per visit. The proof is unchanged:
// all of them settle on the re-check exactly as without the cache.
func TestVanishedSiblingsShareTheirAncestorAnswers(t *testing.T) {
	const n = 40
	e, st, c, advance := seedVanishedSiblings(t, "a/b", n)
	ctx := context.Background()

	_ = e.drainQueue(ctx)
	if queued(t, st) != n {
		t.Fatalf("queued = %d after the first visit, want all %d awaiting corroboration", queued(t, st), n)
	}
	for _, d := range []string{"a/b", "a"} {
		if got := countCalls(c.listCalls, d); got != 1 {
			t.Errorf("listed %q %d times in one pass, want once for all %d siblings", d, got, n)
		}
		if got := countCalls(c.queryNodeCalls, d); got > 1 {
			t.Errorf("probed %q %d times in one pass, want at most once", d, got)
		}
	}
	for i := 0; i < n; i++ {
		p := fmt.Sprintf("a/b/f%03d.txt", i)
		if got := countCalls(c.queryNodeCalls, p); got < 1 || got > 2 {
			t.Fatalf("probed %q %d times on its first visit, want its own probes (one, or two once the walk reaches it) issued fresh", p, got)
		}
	}

	for i := 0; i < absenceRevisitMaxTries && queued(t, st) > 0; i++ {
		advance(absenceRevisitEvery)
		if err := e.revisitAbsences(ctx); err != nil && queued(t, st) == 0 {
			t.Fatalf("revisitAbsences: %v", err)
		}
	}
	if left := queued(t, st); left != 0 {
		t.Fatalf("%d vanished siblings still queued; the shared answers must not stop the proof completing", left)
	}
	if got := countCalls(c.queryNodeCalls, "a/b/f000.txt"); got < absentNodeConfirmations {
		t.Errorf("a file settled on %d probes of its own path, want at least %d", got, absentNodeConfirmations)
	}
}

// TestVanishedSiblingSeesANodeCreatedSinceTheSharedListing pins the refutation the cache must not
// hide: a peer's file appears at one sibling's path after the shared listing was read. That
// sibling's own fresh probe answers it, so it is recovered through keep-both, never dropped.
func TestVanishedSiblingSeesANodeCreatedSinceTheSharedListing(t *testing.T) {
	e, st, c, _ := seedVanishedSiblings(t, "a/b", 3)
	c.queryNodeHook = func(p string, _ int) (actions.Node, error, bool) {
		if p == "a/b/f002.txt" {
			return actions.Node{FileID: "peer", Hash: "x", Size: 3}, nil, true
		}
		return actions.Node{}, nil, false
	}
	_ = e.drainQueue(context.Background())
	if _, err := st.GetBaseline(7, "a/b/f002.txt"); err != nil {
		t.Fatalf("the sibling with a peer's node was dropped as a local delete: %v", err)
	}
	ops, err := st.PendingOps()
	if err != nil {
		t.Fatalf("PendingOps: %v", err)
	}
	for _, qo := range ops {
		if qo.Path == "a/b/f002.txt" && qo.Type == store.OpUpload {
			t.Fatalf("the sibling with a peer's node is still a plain upload; want it funnelled to keep-both")
		}
	}
}

// TestAbsenceProbeCacheIsScopedToAPass pins the bounds on a reused answer: another drain pass, or
// an answer older than the TTL, is a miss.
func TestAbsenceProbeCacheIsScopedToAPass(t *testing.T) {
	var c absenceProbeCache
	at := time.Unix(1_700_000_000, 0)
	k := absenceProbeKey{list: true, view: 7, path: "a"}
	c.putLocked(k, absenceProbeAnswer{pass: 3, at: at, err: actions.ErrPathError})
	if _, ok := c.usableLocked(k, 3, at.Add(time.Second)); !ok {
		t.Fatal("a same-pass answer inside the TTL was not reused")
	}
	if _, ok := c.usableLocked(k, 4, at.Add(time.Second)); ok {
		t.Error("an answer from another pass was reused")
	}
	if _, ok := c.usableLocked(k, 3, at.Add(absenceProbeCacheTTL+time.Second)); ok {
		t.Error("an answer older than the TTL was reused")
	}
}

// TestAnsweringProbeDropsTheCachedSentinel pins the streak guard: an answer that ends a run of
// path-errors for a path also drops that path's cached sentinel, so it cannot restart the run.
func TestAnsweringProbeDropsTheCachedSentinel(t *testing.T) {
	e, _, _ := outboundEngine(t, &pushClient{}, "Photos", "root1")
	stubClock(e)
	pass := e.currentDrainPass()
	k := absenceProbeKey{view: 7, path: "a"}
	e.absenceProbes.mu.Lock()
	e.absenceProbes.putLocked(k, absenceProbeAnswer{pass: pass, at: e.now(), err: actions.ErrPathError})
	e.absenceProbes.mu.Unlock()
	e.clearAbsentProbe(7, "a")
	e.absenceProbes.mu.Lock()
	_, ok := e.absenceProbes.usableLocked(k, pass, e.now())
	e.absenceProbes.mu.Unlock()
	if ok {
		t.Fatal("a cached sentinel survived the answer that ended its run")
	}
}

// TestCancelledWaitForAnInFlightProbeFails pins the cancellation path: a sibling waiting on a turn
// another is asking returns the context's error rather than asking the server itself.
func TestCancelledWaitForAnInFlightProbeFails(t *testing.T) {
	var c absenceProbeCache
	k := absenceProbeKey{view: 7, path: "a"}
	now := func() time.Time { return time.Unix(1_700_000_000, 0) }
	_, _, done, err := c.lookup(context.Background(), k, 1, now)
	if err != nil || done == nil {
		t.Fatalf("first lookup: done=%v err=%v; want the claim", done != nil, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok, d, err := c.lookup(ctx, k, 1, now); ok || d != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait: ok=%v claimed=%v err=%v; want context.Canceled", ok, d != nil, err)
	}
	done(absenceProbeAnswer{pass: 1, at: now(), err: actions.ErrPathError}, true)
	if a, ok, _, err := c.lookup(context.Background(), k, 1, now); !ok || err != nil || !errors.Is(a.err, actions.ErrPathError) {
		t.Fatalf("after the answer landed: ok=%v err=%v", ok, err)
	}
}

// TestVanishedFileProbesItsOwnPathFresh pins the review finding: under a directory that the server
// still lists, the walk's corroborating probe of op.Path is a second, fresh turn - never the first
// probe's answer replayed, since the sentinel also reports a timeout.
func TestVanishedFileProbesItsOwnPathFresh(t *testing.T) {
	c := &pushClient{
		queryNodeErrByPath: map[string]error{"d/f.txt": actions.ErrPathError},
		listResult:         map[string][]actions.Node{"d": {{Name: "other", FileID: "fo"}}},
	}
	e, st, _ := outboundEngine(t, c, "Photos", "root1")
	e.log = discardLogger()
	stubClock(e)
	if err := st.PutBaseline(7, "d/f.txt", store.Baseline{FileType: "file", LocalHash: "h", LocalSize: 1, State: store.StatePending}); err != nil {
		t.Fatalf("seed baseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: "d/f.txt", LocalHash: "h", LocalSize: 1}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	_ = e.drainQueue(context.Background())
	if got := countCalls(c.queryNodeCalls, "d/f.txt"); got != 2 {
		t.Fatalf("probed the file's own path %d times in one visit, want 2 fresh probes", got)
	}
}

// TestRefutationDuringAnInFlightProbeIsNotOverwritten pins the ordering race: a turn already out
// when a refutation forgets its path brings back an answer asked BEFORE the refutation; it reaches
// its own caller but is not kept for the siblings.
func TestRefutationDuringAnInFlightProbeIsNotOverwritten(t *testing.T) {
	var c absenceProbeCache
	k := absenceProbeKey{view: 7, path: "a"}
	now := func() time.Time { return time.Unix(1_700_000_000, 0) }
	_, _, done, err := c.lookup(context.Background(), k, 1, now)
	if err != nil || done == nil {
		t.Fatalf("claim: %v", err)
	}
	c.forget(7, "a") // an answering probe of "a" lands while the turn is out
	done(absenceProbeAnswer{pass: 1, at: now(), err: actions.ErrPathError}, true)
	if _, ok, d, _ := c.lookup(context.Background(), k, 1, now); ok || d == nil {
		t.Fatal("the sentinel asked before the refutation was kept for the siblings")
	}
}
