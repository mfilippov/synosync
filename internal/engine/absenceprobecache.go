package engine

// This file carries the absence-probe cache: the ANCESTOR answers a vanished fresh create's absence
// walk shares with its siblings, reused within one drain pass.
//
// A vanished upload asks the server one question - does anything occupy op.Path, a deferred remote
// create the upload's funnel promised to recover? - and answers it with a direct probe of op.Path,
// the parent listing, the walk up the ancestors while they path-error (each rung listed and
// corroborated by its own probe), and a corroborating probe of op.Path. Under a mass local delete
// every sibling re-asked its ancestors the same questions: a directory of n vanished files was
// listed n times, each listing n entries long, and every missing ancestor was listed and probed
// again per descendant - several server turns per file, per visit, for a million files.
//
// What may be reused, and why it is safe:
//   - op.Path's own probes are NEVER reused: both still go to the server, fresh, on every visit.
//     They are the evidence no pagination can hide, and the path-error sentinel also reports a
//     server timeout, so a replayed one would remove the very chance to refute an absence.
//   - an ancestor's listing and probe are reused only within the SAME drain pass and
//     absenceProbeCacheTTL. A reused answer advances no streak it would not have advanced when it
//     was observed: a probe inside the pass that already observed one never counts again
//     (noteAbsentProbe). An answer that breaks a run of path-errors (clearAbsentProbe) also drops
//     the cached answers for that path, so an older sentinel cannot resurrect the streak it ended.
//   - only ops WITHOUT a server file id use it. An id-carrying op reads the listing for identity
//     (a node renamed away by id, "moved"), a verdict that is final without a probe of op.Path, so
//     a stale listing could misreport it; a fresh create's walk asks only whether paths are
//     occupied, which op.Path's fresh probes still ask the server directly.

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/mfilippov/synosync/internal/actions"
)

// absenceProbeCacheTTL bounds how old a reused ancestor answer may be (siblings drain adjacently,
// a window of them in a few seconds). absenceProbeCacheNodes bounds the cache by the listed
// children it holds in all, the only part of it that grows with the tree; absenceProbeCacheCap
// bounds its entries.
const (
	absenceProbeCacheTTL   = 5 * time.Second
	absenceProbeCacheNodes = 200_000
	absenceProbeCacheCap   = 4096
)

// absenceProbeAnswer is one cached server answer: a listing (children, listed) or a probe (node),
// and its error.
type absenceProbeAnswer struct {
	pass     uint64
	at       time.Time
	children []actions.Node
	listed   bool
	node     actions.Node
	err      error
}

type absenceProbeKey struct {
	list bool
	view int64
	path string
}

// absenceProbeCache holds the answers, keyed by verb, view and path.
type absenceProbeCache struct {
	mu      sync.Mutex
	answers map[absenceProbeKey]absenceProbeAnswer
	nodes   int // listed children held across answers
	// inflight holds a channel per key a turn is being asked for right now, closed when its
	// answer lands: siblings draining in parallel wait for it instead of each asking.
	inflight map[absenceProbeKey]chan struct{}
	// stale marks an in-flight key forgotten while its turn was out: the answer it brings back was
	// asked before the refutation, so it is returned to its caller but not kept.
	stale map[absenceProbeKey]struct{}
}

// lookup returns a usable answer for k, waiting for one in flight. Otherwise it claims k, and the
// caller asks the server and hands done what it got. A cancelled wait returns the context's error.
func (c *absenceProbeCache) lookup(ctx context.Context, k absenceProbeKey, pass uint64, now func() time.Time) (a absenceProbeAnswer, ok bool, done func(absenceProbeAnswer, bool), err error) {
	for {
		c.mu.Lock()
		if a, ok := c.usableLocked(k, pass, now()); ok {
			c.mu.Unlock()
			return a, true, nil, nil
		}
		ch, busy := c.inflight[k]
		if !busy {
			if c.inflight == nil {
				c.inflight = make(map[absenceProbeKey]chan struct{})
			}
			ch = make(chan struct{})
			c.inflight[k] = ch
			c.mu.Unlock()
			return absenceProbeAnswer{}, false, func(a absenceProbeAnswer, keep bool) {
				c.mu.Lock()
				if _, forgotten := c.stale[k]; forgotten {
					keep = false
					delete(c.stale, k)
				}
				if keep {
					c.putLocked(k, a)
				}
				delete(c.inflight, k)
				c.mu.Unlock()
				close(ch)
			}, nil
		}
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return absenceProbeAnswer{}, false, nil, ctx.Err()
		}
	}
}

// usableLocked returns k's answer if it was observed in pass within the TTL. Callers hold mu.
func (c *absenceProbeCache) usableLocked(k absenceProbeKey, pass uint64, now time.Time) (absenceProbeAnswer, bool) {
	a, ok := c.answers[k]
	if !ok || a.pass != pass || now.Sub(a.at) > absenceProbeCacheTTL || now.Before(a.at) {
		return absenceProbeAnswer{}, false
	}
	return a, true
}

// putLocked stores an answer. A listing larger than the whole node budget is not kept; otherwise,
// when a bound would be crossed, every answer is dropped - they are seconds-lived, and the
// working set has moved on. Callers hold mu.
func (c *absenceProbeCache) putLocked(k absenceProbeKey, a absenceProbeAnswer) {
	if len(a.children) > absenceProbeCacheNodes {
		return
	}
	if c.answers == nil {
		c.answers = make(map[absenceProbeKey]absenceProbeAnswer)
	}
	c.dropLocked(k)
	if len(c.answers) >= absenceProbeCacheCap || c.nodes+len(a.children) > absenceProbeCacheNodes {
		clear(c.answers)
		c.nodes = 0
	}
	c.answers[k] = a
	c.nodes += len(a.children)
}

func (c *absenceProbeCache) dropLocked(k absenceProbeKey) {
	if old, ok := c.answers[k]; ok {
		c.nodes -= len(old.children)
		delete(c.answers, k)
	}
}

// forget drops the cached answers for a path, both its listing and its probe, and marks a
// turn still out for either so its answer is not kept.
func (c *absenceProbeCache) forget(view int64, p string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range []absenceProbeKey{{list: true, view: view, path: p}, {view: view, path: p}} {
		c.dropLocked(k)
		if _, busy := c.inflight[k]; busy {
			if c.stale == nil {
				c.stale = make(map[absenceProbeKey]struct{})
			}
			c.stale[k] = struct{}{}
		}
	}
}

// cachedAbsenceClient is the outbound client a vanished fresh create's absence walk runs through:
// listings and probes of paths other than op.Path answer from a same-pass cached answer when there
// is one; op.Path itself, and everything else, goes to the leased client.
type cachedAbsenceClient struct {
	outboundClient
	prober nodeProber
	e      *Engine
	view   int64
	own    string
}

// newCachedAbsenceClient wraps pc for one vanished fresh create's walk at p. A client that cannot
// probe is returned as is: the walk then skips corroboration exactly as it would without the
// cache.
func (e *Engine) newCachedAbsenceClient(pc outboundClient, view int64, p string) outboundClient {
	prober, ok := pc.(nodeProber)
	if !ok {
		return pc
	}
	return &cachedAbsenceClient{outboundClient: pc, prober: prober, e: e, view: view, own: p}
}

func (c *cachedAbsenceClient) ancestor(viewID int64, p string) bool {
	return viewID == c.view && p != c.own
}

// List answers an ancestor from a same-pass listing when there is one.
func (c *cachedAbsenceClient) List(ctx context.Context, viewID int64, p string) ([]actions.Node, bool, error) {
	if !c.ancestor(viewID, p) {
		return c.outboundClient.List(ctx, viewID, p)
	}
	pass := c.e.currentDrainPass()
	a, ok, done, err := c.e.absenceProbes.lookup(ctx, absenceProbeKey{list: true, view: viewID, path: p}, pass, c.e.now)
	if err != nil {
		return nil, false, err
	}
	if ok {
		return a.children, a.listed, a.err
	}
	children, listed, err := c.outboundClient.List(ctx, viewID, p)
	done(absenceProbeAnswer{pass: pass, at: c.e.now(), children: children, listed: listed, err: err}, cacheableAbsenceAnswer(err))
	return children, listed, err
}

// QueryNode answers an ancestor from a same-pass probe when there is one; op.Path is always asked.
func (c *cachedAbsenceClient) QueryNode(ctx context.Context, viewID int64, p string) (actions.Node, error) {
	if !c.ancestor(viewID, p) {
		return c.prober.QueryNode(ctx, viewID, p)
	}
	pass := c.e.currentDrainPass()
	a, ok, done, err := c.e.absenceProbes.lookup(ctx, absenceProbeKey{view: viewID, path: p}, pass, c.e.now)
	if err != nil {
		return actions.Node{}, err
	}
	if ok {
		return a.node, a.err
	}
	node, err := c.prober.QueryNode(ctx, viewID, p)
	done(absenceProbeAnswer{pass: pass, at: c.e.now(), node: node, err: err}, cacheableAbsenceAnswer(err))
	return node, err
}

// cacheableAbsenceAnswer keeps only answers the server gave: a reply, or the path-error sentinel.
// A broken connection or a cancelled turn says nothing about the path and is retried for real.
func cacheableAbsenceAnswer(err error) bool {
	return err == nil || errors.Is(err, actions.ErrPathError)
}
