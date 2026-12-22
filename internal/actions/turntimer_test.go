package actions

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/sproto"
)

// TestTurnTimerLogsAtDebugOnly pins both halves of the contract: a debug log gets one line a
// minute, per action and without long_poll, and any other level gets nothing.
func TestTurnTimerLogsAtDebugOnly(t *testing.T) {
	for _, tc := range []struct {
		level slog.Level
		lines int
	}{{slog.LevelDebug, 1}, {slog.LevelInfo, 0}} {
		var buf bytes.Buffer
		tt := NewTurnTimer(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: tc.level})))
		now := time.Unix(1000, 0)
		tt.now = func() time.Time { return now }
		turn := func(action string, d time.Duration) {
			stop := tt.start(context.Background(), action)
			now = now.Add(d)
			stop()
		}
		turn("remove", 10*time.Second)
		turn("long_poll", 20*time.Second)
		turn("remove", 20*time.Second)
		turn("query_node", 10*time.Second)
		out := buf.String()
		if got := strings.Count(out, "\n"); got != tc.lines {
			t.Fatalf("level %v: %d lines, want %d:\n%s", tc.level, got, tc.lines, out)
		}
		if tc.lines == 0 {
			if len(tt.turns) != 0 {
				t.Errorf("level %v: turns were timed: %v", tc.level, tt.turns)
			}
			continue
		}
		for _, want := range []string{"window=1m0s", "in_flight=0.7", `remove="n=2 avg=15000.0ms max=20000.0ms"`, `query_node="n=1 `} {
			if !strings.Contains(out, want) {
				t.Errorf("line lacks %q: %s", want, out)
			}
		}
		if strings.Contains(out, "long_poll") {
			t.Errorf("long_poll was timed: %s", out)
		}
	}
}

// TestClientReportsItsTurns pins the wiring: a turn made through a Client reaches its timer.
func TestClientReportsItsTurns(t *testing.T) {
	c := mockClient(t, "s", func(*testing.T, *sproto.Map) sproto.Value {
		return sproto.NewMap().Set("errno", sproto.Int(CodeOK))
	})
	tt := NewTurnTimer(slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelDebug})))
	c.SetTurnTimer(tt)
	if err := c.Remove(context.Background(), 1, "a"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if got := tt.turns["remove"].n; got != 1 {
		t.Errorf("timed %d remove turns, want 1", got)
	}
}
