package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

// inboundLiteral is the encoded DirInbound value. A queue record whose bytes lack it cannot
// decode to an inbound op: the encoder writes the string verbatim, and inside another string
// value its quotes would be escaped. Matching it anywhere in the record is a superset test,
// which is the safe direction for an invalidation.
var inboundLiteral = []byte(`"` + string(DirInbound) + `"`)

// inboundGenKey is the meta key holding the inbound-queue generation: a counter every write that
// adds or removes an inbound queue record advances IN THE SAME TRANSACTION. It is additive - an
// absent key reads as zero - and carries no state worth migrating: it only has to differ
// between two reads when an inbound op changed in between.
const inboundGenKey = "inbound_queue_gen"

// touchInboundTx advances the inbound-queue generation inside tx when the queue record raw it
// writes or deletes may be an inbound op (nil: a record of unknown direction, such as a corrupt
// one, or the whole queue at once). Being part of the transaction is what makes a reading
// consistent with the queue it describes: a snapshot either holds the write and its generation,
// or neither.
func touchInboundTx(tx *bolt.Tx, raw []byte) error {
	if raw != nil && !bytes.Contains(raw, inboundLiteral) {
		return nil
	}
	meta := tx.Bucket(bucketMeta)
	n, ok := readInboundGen(tx)
	if !ok {
		// A damaged counter is replaced by one no earlier reading can equal: a cache stamped
		// with any small count must not match the repaired value.
		n = uint64(time.Now().UnixNano())
	}
	if err := meta.Put([]byte(inboundGenKey), encodeUint64(n+1)); err != nil {
		return fmt.Errorf("store: advance inbound-queue generation: %w", err)
	}
	return nil
}

// readInboundGen reads the generation in tx: an absent key is zero, a value of the wrong width
// is not a reading at all (ok false), so nothing may be cached against it.
func readInboundGen(tx *bolt.Tx) (n uint64, ok bool) {
	raw := tx.Bucket(bucketMeta).Get([]byte(inboundGenKey))
	if raw == nil {
		return 0, true
	}
	return decodeUint64OK(raw)
}

// InboundQueueGeneration returns the inbound-queue generation as of now: two equal readings mean
// no inbound op was enqueued, acked or dropped between them. ok is false while the stored counter
// is damaged (until the next inbound write repairs it): such a reading equals nothing.
func (s *Store) InboundQueueGeneration() (gen uint64, ok bool, err error) {
	err = s.view(func(tx *bolt.Tx) error {
		gen, ok = readInboundGen(tx)
		return nil
	})
	return gen, ok, err
}

// InboundQueuePaths returns, from one read transaction, every path a queued inbound op targets
// (both endpoints of a rename), grouped by view, together with the inbound-queue generation of
// that same snapshot - so a cache built from it is valid exactly while InboundQueueGeneration
// still returns gen (and ok: a damaged counter makes the snapshot uncacheable). Only records carrying the inbound literal are decoded; a candidate that does
// not decode is skipped, as every queue reader skips it, and left for the drain's quarantine.
func (s *Store) InboundQueuePaths() (gen uint64, ok bool, byView map[uint64][]string, err error) {
	byView = make(map[uint64][]string)
	err = s.view(func(tx *bolt.Tx) error {
		gen, ok = readInboundGen(tx)
		c := tx.Bucket(bucketQueue).Cursor()
		for k, raw := c.First(); k != nil; k, raw = c.Next() {
			if !bytes.Contains(raw, inboundLiteral) {
				continue
			}
			var op Op
			if json.Unmarshal(raw, &op) != nil || op.Direction != DirInbound {
				continue
			}
			for _, p := range []string{op.Path, op.NewPath} {
				if p != "" {
					byView[op.ViewID] = append(byView[op.ViewID], p)
				}
			}
		}
		return nil
	})
	if err != nil {
		return 0, false, nil, fmt.Errorf("store: read queued inbound paths: %w", err)
	}
	return gen, ok, byView, nil
}
