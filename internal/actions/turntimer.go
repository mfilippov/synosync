package actions

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// turnReportEvery is how often a TurnTimer logs.
const turnReportEvery = time.Minute

// TurnTimer measures how long the server takes to answer, per action, across every Client that
// shares it: from the first byte of a request to the last of its reply, so the network counts and
// the client's own work between turns does not. It logs one "actions: server turns" line a minute,
// at debug level only; at any other level a turn is not even timed. long_poll is left out (the
// server holds it by design), as are the streamed transfers, which the engine times itself.
type TurnTimer struct {
	log *slog.Logger
	now func() time.Time // time.Now; tests drive it

	mu    sync.Mutex
	since time.Time // start of the current interval; zero before the first turn
	turns map[string]turnStat
}

// turnStat accumulates one action's turns.
type turnStat struct {
	n        int64
	sum, max time.Duration
}

// NewTurnTimer returns a TurnTimer logging to log.
func NewTurnTimer(log *slog.Logger) *TurnTimer {
	return &TurnTimer{log: log, now: time.Now, turns: make(map[string]turnStat)}
}

// SetTurnTimer makes c report its turns to t; nil stops it.
func (c *Client) SetTurnTimer(t *TurnTimer) { c.turnTimer = t }

// start begins timing one turn and returns the function that ends it.
func (t *TurnTimer) start(ctx context.Context, action string) func() {
	if t == nil || action == "long_poll" || !t.log.Enabled(ctx, slog.LevelDebug) {
		return func() {}
	}
	begin := t.now()
	return func() {
		end := t.now() // before the lock, which other workers contend for
		if args := t.record(action, begin, end); args != nil {
			t.log.DebugContext(ctx, "actions: server turns", args...)
		}
	}
}

// record adds one turn and, once the interval is over, returns its log line and starts the next.
func (t *TurnTimer) record(action string, begin, end time.Time) []any {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.since.IsZero() {
		t.since = begin
	}
	s := t.turns[action]
	d := end.Sub(begin)
	s.n++
	s.sum += d
	s.max = max(s.max, d)
	t.turns[action] = s

	window := end.Sub(t.since)
	if window < turnReportEvery {
		return nil
	}
	names := make([]string, 0, len(t.turns))
	var busy time.Duration
	for name, s := range t.turns {
		names = append(names, name)
		busy += s.sum
	}
	slices.Sort(names)
	// in_flight is the average number of turns under way at once: near the worker count, the
	// server is what the client waits for; well below it, the client is.
	args := []any{"window", window.Round(time.Second), "in_flight", fmt.Sprintf("%.1f", busy.Seconds()/window.Seconds())}
	for _, name := range names {
		s := t.turns[name]
		args = append(args, name, fmt.Sprintf("n=%d avg=%.1fms max=%.1fms", s.n,
			float64(s.sum.Microseconds())/float64(s.n)/1000, float64(s.max.Microseconds())/1000))
	}
	clear(t.turns)
	t.since = end
	return args
}
