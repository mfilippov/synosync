package engine

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
	"github.com/mfilippov/synosync/internal/md4"
	"github.com/mfilippov/synosync/internal/store"
)

// TestDrainTimingNamesEveryUploadStage pins the drain timing line an operator reads to see where
// an upload backlog spends its time: a drain that pushed a file logs one line at its end naming the
// scheduler stages, each upload turn and the store's write costs.
func TestDrainTimingNamesEveryUploadStage(t *testing.T) {
	content := []byte("timed-content")
	localHash := md4.ContentHash(content)
	c := &pushClient{
		queryNode:  map[string]actions.Node{"a.txt": {FileID: "srv1", Hash: "agreed-base-hash", MTime: 100, Size: 7}},
		uploadNode: map[string]actions.Node{"a.txt": {FileID: "srv1", Hash: localHash, MTime: 200}},
	}
	e, st, viewDir := outboundEngine(t, c, "Photos", "root1")
	var buf bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := os.WriteFile(filepath.Join(viewDir, "a.txt"), content, 0o644); err != nil {
		t.Fatalf("seed file: %v", err)
	}
	if err := st.PutBaseline(7, "a.txt", store.Baseline{
		FileID: "srv1", FileType: "file", ServerHash: "agreed-base-hash", LocalHash: localHash,
		LocalSize: int64(len(content)), State: store.StatePending,
	}); err != nil {
		t.Fatalf("seed baseline: %v", err)
	}
	if _, err := st.Enqueue(store.Op{
		Type: store.OpUpload, Direction: store.DirOutbound, ViewID: 7, Path: "a.txt",
		FileID: "srv1", LocalHash: localHash, LocalSize: int64(len(content)), UnixPerm: 644,
	}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if err := e.drainQueue(context.Background()); err != nil {
		t.Fatalf("drainQueue: %v", err)
	}

	drain, upload := logLine(buf.String(), "engine: drain timing"), logLine(buf.String(), "engine: upload timing")
	if drain == "" || upload == "" {
		t.Fatalf("missing a timing line; log:\n%s", buf.String())
	}
	for _, stage := range []string{"page", "pred_wait", "slot_wait", "apply", "settle", "batch",
		"store_lock_wait", "store_tx_run", "store_commit"} {
		if !strings.Contains(drain, " "+stage+"=") {
			t.Errorf("drain timing line lacks %s: %s", stage, drain)
		}
	}
	for _, stage := range []string{"up_prep", "up_lease", "up_held", "up_open", "up_probe", "up_read",
		"up_send", "up_commit", "up_ack"} {
		if !strings.Contains(upload, " "+stage+"=") {
			t.Errorf("upload timing line lacks %s: %s", stage, upload)
		}
	}
	if !strings.Contains(upload, `up_send="n=1 `) {
		t.Errorf("upload timing line should count one upload turn: %s", upload)
	}
	// The reply carried a file id, so no recovery probe ran and none is reported.
	if strings.Contains(upload, "up_recover=") {
		t.Errorf("upload timing line reports a recovery probe that never ran: %s", upload)
	}
}

// TestDrainTimingQuietWithoutAppliedOps pins that an idle drain (nothing applied) logs nothing,
// and that a periodic report waits for its interval while a forced one does not.
func TestDrainTimingQuietWithoutAppliedOps(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	var dt drainTiming
	dt.observe(stagePage, time.Millisecond)
	dt.maybeReport(log, nil, true)
	if buf.Len() != 0 {
		t.Fatalf("a drain that applied nothing logged: %s", buf.String())
	}

	dt.observe(stageApply, 3*time.Millisecond)
	dt.maybeReport(log, nil, false)
	if buf.Len() != 0 {
		t.Fatalf("a periodic report fired before its interval: %s", buf.String())
	}
	dt.maybeReport(log, nil, true)
	if !strings.Contains(buf.String(), `apply="n=1 avg=3.00ms max=3.0ms`) {
		t.Fatalf("forced report = %q, want the one apply sample", buf.String())
	}
	buf.Reset()
	dt.maybeReport(log, nil, true)
	if buf.Len() != 0 {
		t.Fatalf("a report after a reset logged the old samples again: %s", buf.String())
	}
}

// logLine returns the last log line carrying msg, or "".
func logLine(log, msg string) string {
	var line string
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, msg) {
			line = l
		}
	}
	return line
}

// TestDrainTimingBeginDropsEarlierSamples pins that a drain's first line covers that drain
// only: samples left by an earlier idle drain are dropped at begin.
func TestDrainTimingBeginDropsEarlierSamples(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	var dt drainTiming
	dt.observe(stagePage, time.Second)
	dt.observe(stageApply, time.Second)
	dt.begin(nil)
	dt.observe(stageApply, 2*time.Millisecond)
	dt.maybeReport(log, nil, true)
	if got := buf.String(); strings.Contains(got, "page=") || !strings.Contains(got, `apply="n=1 avg=2.00ms`) {
		t.Fatalf("report after begin = %q, want only the one later apply sample", got)
	}
}
