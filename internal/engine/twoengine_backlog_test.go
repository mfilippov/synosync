package engine

// Two-client scenarios for a queue long enough to be sliced (drainslice.go) and for the
// vanished-create sweep (vanishedsweep.go): both change what runs before what, so what must hold
// is the outcome - every replica ends up with the server's tree, and nothing a peer wrote is lost.

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
)

// slowDSM is a client whose server turns take time on the test's clock, so that a backlog of a few
// dozen ops outlasts a slice.
type slowDSM struct {
	*dsmClient
	turn func()
}

func (c *slowDSM) QueryNode(ctx context.Context, view int64, p string) (actions.Node, error) {
	c.turn()
	return c.dsmClient.QueryNode(ctx, view, p)
}

func (c *slowDSM) List(ctx context.Context, view int64, p string) ([]actions.Node, bool, error) {
	c.turn()
	return c.dsmClient.List(ctx, view, p)
}

func (c *slowDSM) Download(ctx context.Context, id string, view, root int64, w io.Writer) (actions.Node, error) {
	c.turn()
	return c.dsmClient.Download(ctx, id, view, root, w)
}

func (c *slowDSM) Mkdir(ctx context.Context, parent, name string, mtime, root int64) (actions.Node, error) {
	c.turn()
	return c.dsmClient.Mkdir(ctx, parent, name, mtime, root)
}

// slowDown puts n on a slow server and returns the control of its clock.
func (n *dsmEngine) slowDown() (advance func(time.Duration)) {
	var mu sync.Mutex
	at := time.Unix(1_750_000_000, 0)
	n.e.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return at }
	advance = func(d time.Duration) { mu.Lock(); defer mu.Unlock(); at = at.Add(d) }
	n.e.sweepSleep = func(_ context.Context, d time.Duration) error { advance(d); return nil }
	n.e.limits.Workers, n.e.limits.DrainBatch = 1, 4
	n.e.transport = &concTransport{client: &slowDSM{dsmClient: &dsmClient{dsm: n.dsm, session: n.session}, turn: func() { advance(20 * time.Second) }}}
	return advance
}

// files returns the view's files on disk with their content.
func (n *dsmEngine) files(t *testing.T, view string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	root := n.viewDir(view)
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		out[filepath.ToSlash(rel)] = string(b)
		return err
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	return out
}

// runToRest cycles n until its queue is empty and nothing is owed; onYield runs after the first
// drain that yielded. It fails if none did: the scenario is about a sliced queue.
func (n *dsmEngine) runToRest(t *testing.T, advance func(time.Duration), onYield func()) {
	t.Helper()
	yielded := false
	idle := 0
	for i := 0; idle < 3; i++ {
		if i > 200 {
			t.Fatalf("%d ops still queued after %d cycles", queued(t, n.st), i)
		}
		n.settle(t, 1)
		if n.e.drainOwed() && !yielded {
			yielded = true
			if onYield != nil {
				onYield()
			}
		}
		if queued(t, n.st) == 0 && !n.e.drainOwed() {
			idle++
		} else {
			idle = 0
		}
		advance(time.Minute)
	}
	if !yielded {
		t.Fatal("no drain yielded; the backlog is too short for the scenario")
	}
}

func wantFiles(t *testing.T, who string, got, want map[string]string) {
	t.Helper()
	for p, c := range want {
		if g, ok := got[p]; !ok || g != c {
			t.Errorf("%s: %s = %q (present %t), want %q", who, p, g, ok, c)
		}
	}
	for p := range got {
		if _, ok := want[p]; !ok {
			t.Errorf("%s: unexpected file %s", who, p)
		}
	}
}

// serverFiles returns the server's files with their content.
func serverFiles(d *fakeDSM, view int64) map[string]string {
	out := make(map[string]string)
	for _, p := range d.paths(view) {
		if b, ok := d.content(view, p); ok && b != nil {
			out[p] = string(b)
		}
	}
	return out
}

// TestTwoEngineMassDeleteKeepsThePeersFiles: A queues files it never uploads and deletes them; B
// meanwhile creates files in the same folders, some under the very names A had queued. The sweep
// drops A's uploads without touching B's files, and A receives them.
func TestTwoEngineMassDeleteKeepsThePeersFiles(t *testing.T) {
	const dirs = 40
	d := newFakeDSM()
	d.addView(7, 70, "Photos")
	a := newDSMEngine(t, d, "sess-a", false)
	b := newDSMEngine(t, d, "sess-b", false)
	advance := a.slowDown()

	for i := range dirs {
		a.write(t, "Photos", fmt.Sprintf("d%02d/mine.txt", i), "a")
		a.write(t, "Photos", fmt.Sprintf("d%02d/shared.txt", i), "a's")
	}
	if err := a.e.localScan(context.Background()); err != nil {
		t.Fatalf("localScan: %v", err)
	}
	if queued(t, a.st) < 3*dirs {
		t.Fatalf("%d ops queued, want every folder and file", queued(t, a.st))
	}

	want := make(map[string]string)
	for i := range dirs {
		name := "peer.txt"
		if i%4 == 0 {
			name = "shared.txt"
		}
		p := fmt.Sprintf("d%02d/%s", i, name)
		want[p] = fmt.Sprintf("b %d", i)
		b.write(t, "Photos", p, want[p])
	}
	b.settle(t, 3)
	for i := range dirs {
		if err := os.RemoveAll(filepath.Join(a.viewDir("Photos"), fmt.Sprintf("d%02d", i))); err != nil {
			t.Fatalf("remove: %v", err)
		}
	}

	a.runToRest(t, advance, nil)
	b.settle(t, 3)
	wantFiles(t, "server", serverFiles(d, 7), want)
	wantFiles(t, "A", a.files(t, "Photos"), want)
	wantFiles(t, "B", b.files(t, "Photos"), want)
}

// TestTwoEngineFolderRenamedDuringASlicedBacklog: A is part-way through a long download backlog
// when B renames the folder it is filling and A gets a new local file. Both end up with the
// server's tree.
func TestTwoEngineFolderRenamedDuringASlicedBacklog(t *testing.T) {
	const files = 60
	d := newFakeDSM()
	d.addView(7, 70, "Photos")
	a := newDSMEngine(t, d, "sess-a", false)
	b := newDSMEngine(t, d, "sess-b", false)
	advance := a.slowDown()

	want := map[string]string{"local.txt": "from a"}
	for i := range files {
		content := fmt.Sprintf("b %d", i)
		b.write(t, "Photos", fmt.Sprintf("in/f%02d.txt", i), content)
		want[fmt.Sprintf("out/f%02d.txt", i)] = content
	}
	b.settle(t, 3)

	a.runToRest(t, advance, func() {
		if err := os.Rename(filepath.Join(b.viewDir("Photos"), "in"), filepath.Join(b.viewDir("Photos"), "out")); err != nil {
			t.Fatalf("rename: %v", err)
		}
		b.settle(t, 3)
		a.write(t, "Photos", "local.txt", "from a")
	})
	b.settle(t, 3)
	wantFiles(t, "server", serverFiles(d, 7), want)
	wantFiles(t, "A", a.files(t, "Photos"), want)
	wantFiles(t, "B", b.files(t, "Photos"), want)
	if slices.Contains(a.names(t, "Photos", "."), "in") {
		t.Error("A kept the renamed folder under its old name")
	}
}
