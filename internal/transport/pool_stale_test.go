package transport

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/backoff"
)

// countingConnector wraps the mock server's connector, counting dials and failing the
// next failNext of them, so a test can tell a re-dial from a reused session.
type countingConnector struct {
	base     Connector
	mu       sync.Mutex
	dials    int
	failNext int
}

func (c *countingConnector) connect(ctx context.Context) (*Session, error) {
	c.mu.Lock()
	c.dials++
	if c.failNext > 0 {
		c.failNext--
		c.mu.Unlock()
		return nil, errors.New("lookup nas: no such host")
	}
	c.mu.Unlock()
	return c.base(ctx)
}

func (c *countingConnector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dials
}

func (c *countingConnector) setFail(n int) {
	c.mu.Lock()
	c.failNext = n
	c.mu.Unlock()
}

// startStalePool brings up a 3-worker pool over a counting connector.
func startStalePool(t *testing.T) (*Pool, *countingConnector) {
	t.Helper()
	s := newMockServer(t)
	cc := &countingConnector{base: poolConnector(s)}
	p := NewPool(cc.connect, 3)
	p.newBackoff = zeroBackoff
	if err := p.Start(testContext(t)); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p, cc
}

// dropAndReplace is what the engine does when a worker's turn dies on a socket-level
// error: mark the drop, then swap the worker.
func dropAndReplace(p *Pool, ctx context.Context, dead *Session) (*Session, func(), error) {
	p.MarkDropped(dead)
	return p.Replace(ctx, dead)
}

func outageOf(p *Pool) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.outage
}

// TestPoolUnmarkedReplaceMarksNothingStale: a worker swapped after a turn the client
// gave up on (its turn deadline, the stall watchdog) re-dials at the first try and is
// not a drop; a slow server must not make the pool re-dial every other connection.
func TestPoolUnmarkedReplaceMarksNothingStale(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	dead, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, rel, err := p.Replace(ctx, dead); err != nil {
		t.Fatalf("Replace: %v", err)
	} else {
		rel()
	}
	n := cc.count()
	for i := 0; i < p.NumWorkers(); i++ {
		_, rel, err := p.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		defer rel()
	}
	if redialed, _ := p.RefreshStaleEvent(ctx); redialed || cc.count() != n {
		t.Errorf("an abandoned turn re-dialed the pool: dials %d -> %d, event redialed=%v", n, cc.count(), redialed)
	}
}

// TestPoolOneOutageBumpsOnce: an outage kills every socket, found one by one - by a
// worker turn, by another, by the long poll, with re-dials that retry. All of it is one
// drop: a session re-dialed after the first discovery must not be made stale by the
// later ones and re-dialed again.
func TestPoolOneOutageBumpsOnce(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	a, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire a: %v", err)
	}
	b, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire b: %v", err)
	}
	cc.setFail(2) // the network is still coming back
	a2, relA, err := dropAndReplace(p, ctx, a)
	if err != nil {
		t.Fatalf("Replace a: %v", err)
	}
	cc.setFail(2)
	if _, relB, err := dropAndReplace(p, ctx, b); err != nil {
		t.Fatalf("Replace b: %v", err)
	} else {
		relB()
	}
	p.MarkDropped(p.Event())
	cc.setFail(2)
	if _, err := p.ReplaceEvent(ctx); err != nil {
		t.Fatalf("ReplaceEvent: %v", err)
	}
	if got := outageOf(p); got != 1 {
		t.Errorf("outage = %d after one outage, want 1", got)
	}
	p.mu.Lock()
	staleA := p.stale(a2)
	p.mu.Unlock()
	if staleA {
		t.Error("the first replacement was made stale by later discoveries of the same outage")
	}
	relA()
}

// TestPoolMarkDroppedEventFirstTry is the laptop waking onto a working network: the long
// poll is first to find its socket dead and the event re-dial succeeds at once. The
// workers died with it, so the marked drop alone must make them stale.
func TestPoolMarkDroppedEventFirstTry(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	p.MarkDropped(p.Event())
	if _, err := p.ReplaceEvent(ctx); err != nil {
		t.Fatalf("ReplaceEvent: %v", err)
	}
	n := cc.count()
	_, rel, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	rel()
	if cc.count() != n+1 {
		t.Errorf("dials %d -> %d; a worker idle through the event drop was not re-dialed", n, cc.count())
	}
	// A session the pool does not manage is ignored.
	before := outageOf(p)
	p.MarkDropped(&Session{})
	p.MarkDropped(nil)
	if outageOf(p) != before {
		t.Error("MarkDropped of a foreign session moved the epoch")
	}
}

// TestPoolReplaceRefreshesIdleWorkers is the outage recovery: one worker's turn finds
// its socket dead and is replaced; every OTHER idle worker predates that drop and must
// be re-dialed on its next Acquire, not handed out for a turn to find it dead too.
func TestPoolReplaceRefreshesIdleWorkers(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	originals := map[*Session]bool{p.Event(): true}
	dead, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	originals[dead] = true
	fresh, release, err := dropAndReplace(p, ctx, dead)
	if err != nil {
		t.Fatalf("Replace: %v", err)
	}
	release()

	var leases []func()
	for i := 0; i < p.NumWorkers(); i++ {
		s, rel, err := p.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire #%d: %v", i, err)
		}
		if originals[s] {
			t.Fatalf("Acquire #%d handed out a session dialed before the drop", i)
		}
		if got := roundTrip(t, s, "ok"); got != "ok" {
			t.Errorf("worker echo = %q, want ok", got)
		}
		originals[s] = true // each lease must be distinct
		leases = append(leases, rel)
	}
	for _, rel := range leases {
		rel()
	}
	// 1 event + 3 workers at Start, 1 Replace, 2 refreshes; fresh itself is not stale.
	if got := cc.count(); got != 4+1+2 {
		t.Errorf("dials = %d, want 7 (the replacement must not be re-dialed again)", got)
	}
	_ = fresh

	// A second round reuses them: a refresh does not mark anything stale.
	before := cc.count()
	for i := 0; i < p.NumWorkers(); i++ {
		_, rel, err := p.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		defer rel()
	}
	if got := cc.count(); got != before {
		t.Errorf("dials grew %d -> %d on a quiet round; a refresh must not bump the epoch", before, got)
	}
}

// TestPoolRefreshStaleEvent: after a worker drop the event connection is re-dialed once
// before the next poll; with nothing dropped it is left alone.
func TestPoolRefreshStaleEvent(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	if redialed, err := p.RefreshStaleEvent(ctx); err != nil || redialed {
		t.Fatalf("RefreshStaleEvent on a healthy pool = %v, %v; want false, nil", redialed, err)
	}
	old := p.Event()
	dead, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, rel, err := dropAndReplace(p, ctx, dead); err != nil {
		t.Fatalf("Replace: %v", err)
	} else {
		rel()
	}
	redialed, err := p.RefreshStaleEvent(ctx)
	if err != nil || !redialed {
		t.Fatalf("RefreshStaleEvent after a drop = %v, %v; want true, nil", redialed, err)
	}
	if p.Event() == old {
		t.Fatal("event session not replaced")
	}
	if got := roundTrip(t, p.Event(), "ev"); got != "ev" {
		t.Errorf("event echo = %q, want ev", got)
	}
	n := cc.count()
	if redialed, _ := p.RefreshStaleEvent(ctx); redialed || cc.count() != n {
		t.Error("a refreshed event connection was re-dialed again")
	}
}

// TestPoolRoutineEventRedialMarksNothingStale: a long-poll deadline or a local-change
// wake re-dials the event connection on a healthy network every few minutes; that must
// not churn the workers. Only an event re-dial that had to retry proves an outage.
func TestPoolRoutineEventRedialMarksNothingStale(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	if _, err := p.ReplaceEvent(ctx); err != nil {
		t.Fatalf("ReplaceEvent: %v", err)
	}
	n := cc.count()
	for i := 0; i < p.NumWorkers(); i++ {
		_, rel, err := p.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		defer rel()
	}
	if cc.count() != n {
		t.Fatalf("a first-try event re-dial made workers stale: dials %d -> %d", n, cc.count())
	}

	cc.setFail(2)
	if _, err := p.ReplaceEvent(ctx); err != nil {
		t.Fatalf("ReplaceEvent through an outage: %v", err)
	}
	if outageOf(p) == 0 {
		t.Error("an event re-dial that retried did not mark the pool's other sessions stale")
	}
}

// TestPoolStaleRefreshKeepsSlotOnCancel: Acquire's ctx may be short. A refresh it
// cancels must hand the old worker back rather than leave its slot vacant - the
// pool would otherwise shrink for good.
func TestPoolStaleRefreshKeepsSlotOnCancel(t *testing.T) {
	p, cc := startStalePool(t)
	ctx := testContext(t)

	dead, _, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, rel, err := dropAndReplace(p, ctx, dead); err != nil {
		t.Fatalf("Replace: %v", err)
	} else {
		rel()
	}

	cc.setFail(1 << 30) // the network is gone again
	p.newBackoff = func() *backoff.Backoff {
		return &backoff.Backoff{Base: time.Millisecond, Max: time.Millisecond, Factor: 1}
	}
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	// Drain the free list: the replacement is fresh, the two others stale.
	var errs int
	var leases []func()
	for i := 0; i < p.NumWorkers(); i++ {
		_, rel, err := p.Acquire(short)
		if err != nil {
			errs++
			continue
		}
		leases = append(leases, rel)
	}
	for _, rel := range leases {
		rel()
	}
	if errs == 0 {
		t.Fatal("no stale refresh failed; the test did not exercise the cancel path")
	}

	cc.setFail(0)
	got := 0
	for i := 0; i < p.NumWorkers(); i++ {
		_, rel, err := p.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire #%d after the network returned: %v (a slot was lost)", i, err)
		}
		defer rel()
		got++
	}
	if got != p.NumWorkers() {
		t.Errorf("leased %d workers, want %d", got, p.NumWorkers())
	}
}

// TestPoolKickCutsBackoff: `synosync sync` during an outage must start the next
// attempt now, not after a backoff grown to its ceiling.
func TestPoolKickCutsBackoff(t *testing.T) {
	p, cc := startStalePool(t)
	p.newBackoff = func() *backoff.Backoff { return &backoff.Backoff{Base: time.Hour, Max: time.Hour, Factor: 1} }
	cc.setFail(1)

	done := make(chan error, 1)
	go func() {
		_, err := p.ReplaceEvent(testContext(t))
		done <- err
	}()
	// Kick until the loop, asleep for an hour after its failed attempt, re-dials.
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("ReplaceEvent: %v", err)
			}
			return
		case <-deadline:
			t.Fatal("Kick did not cut the reconnect backoff short")
		case <-time.After(5 * time.Millisecond):
			p.Kick()
		}
	}
}

// TestPoolLogsStillReconnecting: an outage of hours must not leave the log silent
// between its opening Warn and closing Info.
func TestPoolLogsStillReconnecting(t *testing.T) {
	old := stillReconnectingEvery
	stillReconnectingEvery = 0
	t.Cleanup(func() { stillReconnectingEvery = old })

	var buf bytes.Buffer
	s := newMockServer(t)
	cc := &countingConnector{base: poolConnector(s)}
	p := NewPoolWithLogger(cc.connect, 2, slog.New(slog.NewTextHandler(&buf, nil)))
	p.newBackoff = zeroBackoff
	cc.setFail(3)
	sess, err := p.reconnect(testContext(t))
	if err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	_ = sess.Close()
	if !strings.Contains(buf.String(), "still re-dialing") {
		t.Errorf("no progress line during the streak:\n%s", buf.String())
	}
}
