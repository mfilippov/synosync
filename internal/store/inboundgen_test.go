package store

import (
	"errors"
	"strings"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// TestInboundQueueGenerationMovesOnlyWithInboundOps pins the invalidation the engine's owed-paths
// cache rests on: every write that adds or removes an inbound queue record moves the generation,
// and outbound traffic - the bulk of a large backlog - does not.
func TestInboundQueueGenerationMovesOnlyWithInboundOps(t *testing.T) {
	s, _ := openTemp(t)
	gen := func() uint64 {
		t.Helper()
		n, ok, err := s.InboundQueueGeneration()
		if err != nil || !ok {
			t.Fatalf("InboundQueueGeneration: %v", err)
		}
		return n
	}
	moved := func(what string, want bool, fn func()) {
		t.Helper()
		before := gen()
		fn()
		if got := gen() != before; got != want {
			t.Errorf("%s: generation moved = %v, want %v", what, got, want)
		}
	}
	in := Op{Type: OpDownload, Direction: DirInbound, ViewID: 1, Path: "in.txt"}
	out := Op{Type: OpUpload, Direction: DirOutbound, ViewID: 1, Path: "out.txt"}
	var inSeq, outSeq uint64
	moved("enqueue outbound", false, func() { outSeq, _ = s.Enqueue(out) })
	moved("enqueue inbound", true, func() { inSeq, _ = s.Enqueue(in) })
	moved("ack outbound", false, func() { _ = s.Ack(outSeq) })
	moved("ack inbound", true, func() { _ = s.Ack(inSeq) })
	moved("ack absent seq", false, func() { _ = s.Ack(9999) })
	moved("batch enqueue inbound", true, func() {
		_ = s.Batch(func(b *Batch) error { _, err := b.Enqueue(in); return err })
	})
	moved("rolled-back batch enqueue inbound", false, func() {
		_ = s.Batch(func(b *Batch) error {
			if _, err := b.Enqueue(in); err != nil {
				return err
			}
			return errors.New("roll back")
		})
	})
	inSeq, _ = s.Enqueue(in)
	moved("dead-letter and ack inbound", true, func() {
		if _, err := s.RecordDeadLetterAndAck(DeadLetter{Reason: "r"}, inSeq, nil, nil); err != nil {
			t.Fatalf("RecordDeadLetterAndAck: %v", err)
		}
	})
	outSeq, _ = s.Enqueue(out)
	moved("dead-letter and ack outbound", false, func() {
		_, _ = s.RecordDeadLetterAndAck(DeadLetter{Reason: "r"}, outSeq, nil, nil)
	})
	_, _ = s.Enqueue(in)
	moved("drop subtree holding an inbound op", true, func() {
		_, _, _ = s.DropSubtree(1, func(p string, _ bool) bool { return p == "in.txt" })
	})
	moved("reset", true, func() { _ = s.Reset() })
}

// TestInboundQueuePathsMatchesItsGeneration pins the snapshot the engine caches: the paths of the
// queued inbound ops (both rename endpoints, per view, no outbound op) and the generation read in
// the same transaction, which a later inbound write moves.
func TestInboundQueuePathsMatchesItsGeneration(t *testing.T) {
	s, _ := openTemp(t)
	for _, op := range []Op{
		{Type: OpDownload, Direction: DirInbound, ViewID: 1, Path: "a"},
		{Type: OpRename, Direction: DirInbound, ViewID: 1, Path: "b", NewPath: "c"},
		{Type: OpUpload, Direction: DirOutbound, ViewID: 1, Path: "out"},
		{Type: OpDownload, Direction: DirInbound, ViewID: 2, Path: "z"},
	} {
		if _, err := s.Enqueue(op); err != nil {
			t.Fatalf("Enqueue: %v", err)
		}
	}
	gen, _, byView, err := s.InboundQueuePaths()
	if err != nil {
		t.Fatalf("InboundQueuePaths: %v", err)
	}
	if got := strings.Join(byView[1], ","); got != "a,b,c" || strings.Join(byView[2], ",") != "z" {
		t.Fatalf("byView = %v, want view 1 [a b c] and view 2 [z]", byView)
	}
	if now, _, _ := s.InboundQueueGeneration(); now != gen {
		t.Fatalf("generation %d right after the snapshot at %d", now, gen)
	}
	if _, err := s.Enqueue(Op{Type: OpDownload, Direction: DirInbound, ViewID: 1, Path: "d"}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if now, _, _ := s.InboundQueueGeneration(); now == gen {
		t.Fatalf("an inbound enqueue left the generation at %d", gen)
	}
}

// TestDamagedInboundGenerationIsNoReading pins the fail-closed side: a counter of the wrong width
// reads as no generation (nothing may be cached against it), and the next inbound write replaces
// it with a value no earlier small reading can equal.
func TestDamagedInboundGenerationIsNoReading(t *testing.T) {
	s, _ := openTemp(t)
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(bucketMeta).Put([]byte(inboundGenKey), []byte("bad"))
	}); err != nil {
		t.Fatalf("damage the counter: %v", err)
	}
	if _, ok, err := s.InboundQueueGeneration(); err != nil || ok {
		t.Fatalf("damaged counter: ok = %v, err = %v; want no reading", ok, err)
	}
	if _, ok, _, err := s.InboundQueuePaths(); err != nil || ok {
		t.Fatalf("damaged counter snapshot: ok = %v, err = %v; want uncacheable", ok, err)
	}
	if _, err := s.Enqueue(Op{Type: OpDownload, Direction: DirInbound, ViewID: 1, Path: "a"}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	gen, ok, err := s.InboundQueueGeneration()
	if err != nil || !ok || gen < 1<<32 {
		t.Fatalf("repaired counter = %d (ok %v, err %v); want a valid value far above any small count", gen, ok, err)
	}
}
