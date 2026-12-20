package engine

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mfilippov/synosync/internal/md4"
	"github.com/mfilippov/synosync/internal/normpath"
)

// TestScanStatsNameWhyEachFileWasRead pins the scan summary an operator reads when a pass
// runs long: every content read is counted under its cause, and a file whose (size, mtime)
// match is not counted at all. The periodic one is read although nothing about it moved -
// the marked hint must not short-circuit, or the periodic re-hash would never happen.
func TestScanStatsNameWhyEachFileWasRead(t *testing.T) {
	prev := scanProgressEvery
	scanProgressEvery = 0
	t.Cleanup(func() { scanProgressEvery = prev })

	e, viewID, viewDir := newScanEngine(t)
	var buf bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	const mtime = 1_700_000_000
	base := []byte("baseline")
	for _, name := range []string{"same.txt", "changed.txt", "periodic.txt"} {
		putFileBaseline(t, e.store, viewID, name, md4.ContentHash(base), int64(len(base)), mtime)
	}
	writeFileWithMtime(t, filepath.Join(viewDir, "same.txt"), base, mtime)
	writeFileWithMtime(t, filepath.Join(viewDir, "changed.txt"), base, mtime+5)
	periodic := []byte("bAseline") // same size and mtime, other bytes
	writeFileWithMtime(t, filepath.Join(viewDir, "periodic.txt"), periodic, mtime)
	writeFileWithMtime(t, filepath.Join(viewDir, "new.txt"), []byte("new"), mtime)

	hints, err := e.loadScanHints(viewID)
	if err != nil {
		t.Fatalf("loadScanHints: %v", err)
	}
	key := normpath.Key("periodic.txt")
	h := hints[key]
	h.periodic = true
	hints[key] = h

	entries, _, err := e.scanView(context.Background(), viewID, hints)
	if err != nil {
		t.Fatalf("scanView: %v", err)
	}
	if en, _ := findEntry(entries, "periodic.txt"); en.md4 != md4.ContentHash(periodic) {
		t.Errorf("periodic file md4 = %q, want it re-read (%q)", en.md4, md4.ContentHash(periodic))
	}
	log := buf.String()
	if !strings.Contains(log, "engine: local scan done") {
		t.Fatalf("no scan summary logged:\n%s", log)
	}
	for _, want := range []string{"hashed_untracked=1 ", "hashed_changed=1 ", "hashed_periodic=1 ", "hashed_full=0 "} {
		if !strings.Contains(log, want) {
			t.Errorf("summary lacks %q:\n%s", want, log)
		}
	}
}

// TestScanStatsQuietOnAShortPass: a pass shorter than scanProgressEvery logs nothing, so an
// ordinary tree scanned every few seconds does not fill the log.
func TestScanStatsQuietOnAShortPass(t *testing.T) {
	e, viewID, viewDir := newScanEngine(t)
	var buf bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	writeFileWithMtime(t, filepath.Join(viewDir, "a.txt"), []byte("a"), 1_700_000_000)
	if _, _, err := e.scanView(context.Background(), viewID, nil); err != nil {
		t.Fatalf("scanView: %v", err)
	}
	if strings.Contains(buf.String(), "local scan") {
		t.Errorf("a short pass logged scan progress:\n%s", buf.String())
	}
}
