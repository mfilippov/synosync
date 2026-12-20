package engine

// The scan's content hashing runs on a small bounded pool, beside the walk rather than inside it.
//
// A file the scan must read costs mostly the latency of its first open, not bytes: on a live
// Windows tree (Defender real-time scanning on) a cold 80 KB file took 3.8 ms to open and read
// against 53 us warm, and one large file hashed at the single-thread MD4 ceiling (~600 MB/s)
// on a disk that reads twice that. One file at a time, a first pass over a 2-million-file tree
// took hours. The walk itself stays sequential - it owns the walk order, the protected-path
// set, the symlink memo, the stats and every log line - and hands only the open+hash of a file
// that needs reading to the pool. Everything a result changes is applied back on the walk
// goroutine (scanHashPool.submit/finish call apply there), so no scan state is shared.
//
// Order is preserved by slot: the walk reserves the entry's index in walk order when it
// dispatches, and the result fills it. mergeScanRows collapses equal fold keys last-wins after
// a stable sort, so completion order must never decide which of two colliding names survives.

import (
	"context"
	"encoding/hex"
	"hash"
	"io"
	"os"
	"runtime"
	"sync"

	"github.com/mfilippov/synosync/internal/md4"
)

// maxScanHashWorkers caps the pool. Every worker holds one open file and one read buffer, so
// the cap bounds descriptors and memory as well as concurrency.
const maxScanHashWorkers = 8

// scanHashBufSize is each worker's read buffer, reused for every file it hashes.
const scanHashBufSize = 1 << 20

// scanHashBufSize also bounds a cancellation: hashReaderMD4Ctx checks the context before every
// read, so a pause or a shutdown landing mid-file (a VM image is tens of GB) waits out at most
// one buffer of reading per worker rather than the rest of the file.

// scanHashWorkers is the pool size for this engine: Engine.scanHashWorkersOverride when set (tests),
// else min(maxScanHashWorkers, GOMAXPROCS).
func (e *Engine) scanHashWorkers() int {
	if e.scanHashWorkersOverride > 0 {
		return e.scanHashWorkersOverride
	}
	return min(maxScanHashWorkers, runtime.GOMAXPROCS(0))
}

// scanHashJob is one regular file the walk needs read: slot is its reserved index in the scan's
// entries, abs the on-disk path, rel its NFC view-relative path, reason why it is read.
type scanHashJob struct {
	slot   int
	abs    string
	rel    string
	reason hashReason
}

// scanHashResult is a job's outcome. Exactly one of these holds: cancelled (the context ended
// before or during the read - the scan fails, nothing here is evidence), openErr (the source
// could not be opened), hashErr (it failed mid-read), or fi+sum.
type scanHashResult struct {
	scanHashJob
	cancelled bool
	openErr   error
	hashErr   error
	fi        os.FileInfo
	sum       string
}

// scanHashPool runs the workers. inflight counts submitted jobs whose results the walk has not
// applied yet; only the walk goroutine touches it.
type scanHashPool struct {
	jobs     chan scanHashJob
	results  chan scanHashResult
	wg       sync.WaitGroup
	inflight int
}

func (e *Engine) startScanHashPool(ctx context.Context, n int) *scanHashPool {
	p := &scanHashPool{
		jobs:    make(chan scanHashJob, n),
		results: make(chan scanHashResult, n),
	}
	p.wg.Add(n)
	for range n {
		go func() {
			defer p.wg.Done()
			// Allocated on the first job, so a pass that reads nothing (every file matched its
			// hint) costs no buffers.
			var buf []byte
			h := md4.New()
			for j := range p.jobs {
				if buf == nil {
					buf = make([]byte, scanHashBufSize)
				}
				p.results <- e.hashScanJob(ctx, j, h, buf)
			}
		}()
	}
	return p
}

// hashScanJob opens and hashes one file through the same no-follow, nonblocking descriptor the
// upload path uses (openUploadSource; see the scan's regular-file branch for why), reading
// size/mtime/mode from that descriptor rather than the walk's earlier stat.
func (e *Engine) hashScanJob(ctx context.Context, j scanHashJob, h hash.Hash, buf []byte) scanHashResult {
	r := scanHashResult{scanHashJob: j}
	if ctx.Err() != nil {
		r.cancelled = true
		return r
	}
	f, fi, err := e.openUploadSource(j.abs)
	if err != nil {
		r.openErr = err
		return r
	}
	sum, err := hashReaderMD4Ctx(ctx, f, h, buf)
	_ = f.Close()
	switch {
	case ctx.Err() != nil:
		r.cancelled = true
	case err != nil:
		r.hashErr = err
	default:
		r.fi, r.sum = fi, sum
	}
	return r
}

// submit hands j to the pool, applying any results that complete meanwhile, so a full job queue
// can never deadlock against a full result queue. It runs on the walk goroutine.
func (p *scanHashPool) submit(j scanHashJob, apply func(scanHashResult)) {
	for {
		select {
		case p.jobs <- j:
			p.inflight++
			return
		case r := <-p.results:
			p.inflight--
			apply(r)
		}
	}
}

// finish stops dispatch, applies every outstanding result and joins the workers. It must run
// on every exit from the walk - a cancelled walk included - so no worker outlives the scan and
// no descriptor stays open.
func (p *scanHashPool) finish(apply func(scanHashResult)) {
	close(p.jobs)
	for p.inflight > 0 {
		r := <-p.results
		p.inflight--
		apply(r)
	}
	p.wg.Wait()
}

// hashReaderMD4Ctx is hashReaderMD4 for the scan pool: it reuses the worker's hash and buffer
// and checks ctx before every read, returning ctx.Err() once it ends.
func hashReaderMD4Ctx(ctx context.Context, r io.Reader, h hash.Hash, buf []byte) (string, error) {
	h.Reset()
	for {
		if cerr := ctx.Err(); cerr != nil {
			return "", cerr
		}
		n, err := r.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if err == io.EOF {
			return hexSum(h), nil
		}
		if err != nil {
			return "", err
		}
	}
}

// hexSum is the lowercase hex of h's digest, the form every stored hash takes.
func hexSum(h hash.Hash) string { return hex.EncodeToString(h.Sum(nil)) }
