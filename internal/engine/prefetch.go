package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/data-accelerator/dart/internal/chunk"
	"github.com/data-accelerator/dart/internal/store"
)

// Reservations cover speculative payloads until consumed, including completed
// results. Admission never blocks demand, and no reservation spans a handler exit.
type prefetchBudget struct {
	mu              sync.Mutex
	maxBytes, bytes int64
	maxLoads, loads int
}

func (b *prefetchBudget) acquire(n int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.loads >= b.maxLoads || n > b.maxBytes-b.bytes {
		return false
	}
	b.loads++
	b.bytes += n
	return true
}

func (b *prefetchBudget) release(n int64) {
	b.mu.Lock()
	b.loads--
	b.bytes -= n
	b.mu.Unlock()
}

type clientBlock struct {
	owner store.Lease
	data  []byte // only the requested bytes, valid until Release
}

func (b *clientBlock) Release() {
	b.data = nil
	b.owner.Release()
}

type blockFuture struct {
	index         int64
	active, ready bool
	lease         clientBlock
	err           error
	reserved      int64
}
type blockJob struct {
	index       int64
	speculative bool
}
type blockResult struct {
	index int64
	lease clientBlock
	err   error
}

// serveBlocks reuses a fixed future ring and a bounded set of request-owned
// workers. It never allocates a future, channel or goroutine per covering block.
// All workers join before pins and speculative reservations are released.
func (e *Engine) serveBlocks(ctx context.Context, w io.Writer, url string, size, start, end int64) error {
	objectID := e.objectID(url)
	first, last := e.cfg.BlockIndex(start), e.cfg.BlockIndex(end)
	if first == last || e.prefetchWindow == 1 {
		for index := first; index <= last; index++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			l, err := e.borrowClientBlock(ctx, url, objectID, size, index, start, end)
			if err != nil {
				return err
			}
			err = func() error {
				defer l.Release()
				return e.writeRangeBlock(w, l.data)
			}()
			if err != nil {
				return err
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	window := e.prefetchWindow
	if int64(window) > last-first+1 {
		window = int(last - first + 1)
	}
	var pending [64]blockFuture
	jobs := make(chan blockJob, window)
	results := make(chan blockResult, window)
	var workers sync.WaitGroup
	for worker := 0; worker < window; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job := <-jobs:
					work := ctx
					if job.speculative {
						work = speculativeContext(ctx)
					}
					l, err := e.borrowClientBlock(work, url, objectID, size, job.index, start, end)
					results <- blockResult{index: job.index, lease: l, err: err}
				}
			}
		}()
	}
	defer func() {
		cancel()
		workers.Wait()
		for {
			select {
			case r := <-results:
				r.lease.Release()
			default:
				goto drained
			}
		}
	drained:
		for i := range pending {
			f := &pending[i]
			f.lease.Release()
			if f.active && f.reserved != 0 {
				e.prefetch.release(f.reserved)
			}
		}
	}()
	future := func(index int64) *blockFuture { return &pending[index%int64(window)] }
	launch := func(index, reserved int64) {
		*future(index) = blockFuture{index: index, active: true, reserved: reserved}
		jobs <- blockJob{index: index, speculative: reserved != 0}
	}
	for index := first; index <= last; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		f := future(index)
		if !f.active {
			launch(index, 0)
		} // demand bypasses speculative admission
		for ahead := int64(1); ahead < int64(window) && ahead <= last-index; ahead++ {
			next := index + ahead
			if future(next).active {
				continue
			}
			n := e.blockLen(size, next)
			if !e.prefetch.acquire(n) {
				break
			}
			launch(next, n)
		}
		for !f.ready {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case r := <-results:
				done := future(r.index)
				done.lease, done.err, done.ready = r.lease, r.err, true
			}
		}
		if errors.Is(f.err, ErrReceiveBudget) && f.reserved != 0 {
			// An unallocated speculative fill is a skipped optimization. Retry
			// once as demand when it reaches the head of the ordered response.
			e.prefetch.release(f.reserved)
			f.reserved = 0
			f.lease.Release()
			f.lease, f.err = e.borrowClientBlock(ctx, url, objectID, size, index, start, end)
		}
		if f.err != nil {
			return f.err
		}
		if err := e.writeRangeBlock(w, f.lease.data); err != nil {
			return err
		}
		f.lease.Release()
		if f.reserved != 0 {
			e.prefetch.release(f.reserved)
		}
		*f = blockFuture{}
	}
	return nil
}

func (e *Engine) borrowClientBlock(ctx context.Context, url, objectID string, size, index, start, end int64) (clientBlock, error) {
	blockStart := e.cfg.BlockStart(index)
	length := e.blockLen(size, index)
	lo, hi := max(0, start-blockStart), min(length, end-blockStart+1)
	if (lo > 0 || hi < length) && store.SupportsDiskRange(e.store) {
		key := store.BlockKey{Chunk: chunk.ChunkKey(e.ns, objectID, e.cfg.ChunkOfBlock(index)), Block: uint64(index)}
		l, hit, err := e.acquireCached(ctx, key, lo, hi)
		if err != nil {
			return clientBlock{}, err
		}
		if hit {
			e.mx.recordCacheHit()
			return clientBlock{l, l.Bytes()}, nil
		}
	}
	l, err := e.borrowBlock(ctx, url, objectID, size, index, 0)
	if err != nil {
		return clientBlock{}, err
	}
	data := l.Bytes()
	if hi > int64(len(data)) {
		l.Release()
		return clientBlock{}, fmt.Errorf("engine: short block %d: have %d bytes, need %d", index, len(data), hi)
	}
	return clientBlock{l, data[lo:hi:hi]}, nil
}

func (e *Engine) writeRangeBlock(w io.Writer, data []byte) error {
	var started time.Time
	if e.mx != nil {
		started = time.Now()
	}
	n, err := w.Write(data)
	if e.mx != nil {
		e.mx.clientWrite.Observe(time.Since(started).Seconds())
	}
	e.mx.recordClientBytes(n)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
