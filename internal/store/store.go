// Package store is DART's block cache: fixed-size blocks keyed by BlockKey,
// backed by RAM slabs or preallocated disk arenas, with isolated class budgets.
//
// The disk tier uses a single preallocated file split
// into equal-size slots, with an in-memory index, an LRU eviction list, and a
// free list. Because blocks are fixed-size and read-only, eviction is just
// "free a slot" — O(1), zero fragmentation, no compaction.
//
// Persistence across restarts is intentionally NOT provided yet: the store
// starts cold every boot. Under DART's read-only semantics a cold cache is
// always safe (blocks are simply re-fetched from origin), and this avoids any
// risk of serving stale/torn data after a crash. Warm restart (a WAL or
// per-slot commit header) is a future addition; see docs/store.md §8.
package store

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// BlockKey identifies one block: the chunk it belongs to (the HRW/placement
// unit) and the block index within the object.
type BlockKey struct {
	Chunk uint64
	Block uint64
}

// Store is a cache of fixed-size blocks keyed by BlockKey.
//
// Implementations are safe for concurrent use. Get returns a copy of the block
// bytes; the caller owns it and may modify it freely.
type Store interface {
	// Get returns the block's bytes if cached. ok is false on a miss.
	Get(k BlockKey) (data []byte, ok bool, err error)
	// GetReader returns a reader over the cached block plus its length, for
	// streaming the block out without copying it into a caller buffer. ok is
	// false on a miss.
	//
	// The reader is valid only until the block's slot is reused (eviction), so
	// callers must consume it promptly; for long-lived use, copy the bytes.
	GetReader(k BlockKey) (r io.Reader, n int64, ok bool, err error)
	// Put inserts or refreshes a block. len(data) must be in (0, SlotSize].
	// Inserting when at capacity evicts the least-recently-used block.
	Put(k BlockKey, data []byte) error
	// Has reports whether the block is cached (without touching LRU).
	Has(k BlockKey) bool
	// Delete removes a block if present, returning whether it existed.
	Delete(k BlockKey) bool
	// Len returns the number of cached blocks.
	Len() int
	// Close releases resources.
	Close() error
}

// Options configures a DiskStore.
type Options struct {
	// Path is the backing data file; it is created and truncated to
	// SlotSize*Slots. Its directory must exist and be writable.
	Path string
	// SlotSize is the fixed bytes per slot, i.e. the maximum block size.
	SlotSize int64
	// Slots is the number of slots, i.e. the capacity in blocks.
	Slots int
}

var (
	// ErrBadOptions is returned by Open for malformed Options.
	ErrBadOptions = errors.New("store: SlotSize must be > 0 and Slots must be > 0")
	// ErrBlockTooLarge is returned by Put when len(data) > SlotSize.
	ErrBlockTooLarge = errors.New("store: block larger than slot size")
	// ErrEmptyBlock is returned by Put for zero-length data.
	ErrEmptyBlock = errors.New("store: empty block")
)

type diskFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
}

// Allocated only if another immutable reader joins an active disk copy.
// The final waiter takes the group's lease. All earlier waiters clone it.
type diskWaiters struct {
	done      chan struct{}
	remaining int
	lease     Lease
	err       error
}

type slotMeta struct {
	copying bool
	waiters *diskWaiters
	key     BlockKey
	length  int64
	readers int        // active copies, including reads of a removed key
	drained *sync.Cond // sole writer waiting for this victim
	retired bool       // deleted while pinned, return to free on last release
}

const diskIdleBytes = 32 << 20

// DiskStore is a concurrent, capacity-bounded disk LRU.
type DiskStore struct {
	slotSize int64
	idle     [][]byte // reusable full-block lease buffers, protected by mu

	// mu protects reservations, pins and the LRU. Has needs only indexMu.
	// Map mutations take mu then indexMu. Slot I/O holds neither lock.
	mu      sync.Mutex
	indexMu sync.RWMutex
	changed *sync.Cond
	pending map[BlockKey]*sync.Cond // nil until a same-key waiter arrives
	readers int                     // total pins, for Close
	closing bool
	f       diskFile
	index   map[BlockKey]int      // key -> slot id
	meta    []slotMeta            // per-slot metadata (len == Slots)
	free    []int                 // free slot ids (stack)
	lru     *list.List            // in-use slot ids, most-recent at Front
	elem    map[int]*list.Element // slot id -> its LRU element
}

var _ Store = (*DiskStore)(nil)

// Open creates (or truncates) the backing file and returns an empty DiskStore.
// The store always starts cold; any pre-existing file contents are discarded.
func Open(opt Options) (*DiskStore, error) {
	if opt.SlotSize <= 0 || opt.Slots <= 0 {
		return nil, ErrBadOptions
	}
	// O_TRUNC: the index lives only in memory, so a reopened store is always cold
	// and previously-written slots can never be reused. Keeping their contents
	// would therefore buy nothing while leaving stale bytes readable on disk
	// (including bytes fetched from an authenticated origin), so the arena is
	// rebuilt empty. It also makes occupancy predictable: a fresh process starts
	// from zero allocated blocks rather than inheriting whatever the last run left.
	//
	// This assumes one process per cache directory. Two instances sharing a path
	// would already corrupt each other's slots; with O_TRUNC the second one wipes
	// the first immediately.
	f, err := os.OpenFile(opt.Path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("store: open %q: %w", opt.Path, err)
	}
	// Grow to the full arena size. Truncating up leaves a hole, so the file is
	// sparse: it reports its full size but only occupies the blocks actually
	// written.
	if err := f.Truncate(opt.SlotSize * int64(opt.Slots)); err != nil {
		f.Close()
		return nil, fmt.Errorf("store: truncate %q: %w", opt.Path, err)
	}
	s := &DiskStore{
		idle:     make([][]byte, 0, min(8, diskIdleBytes/opt.SlotSize)),
		slotSize: opt.SlotSize,
		pending:  make(map[BlockKey]*sync.Cond),
		f:        f,
		index:    make(map[BlockKey]int, opt.Slots),
		meta:     make([]slotMeta, opt.Slots),
		free:     make([]int, opt.Slots),
		lru:      list.New(),
		elem:     make(map[int]*list.Element, opt.Slots),
	}
	s.changed = sync.NewCond(&s.mu)
	for i := 0; i < opt.Slots; i++ {
		s.free[i] = opt.Slots - 1 - i // pop from the end gives ascending ids
	}
	return s, nil
}

func (s *DiskStore) offset(slot int) int64 { return int64(slot) * s.slotSize }

// waitForWrite preserves same-key ordering without delaying unrelated lookups.
// Caller holds mu. A failed write wakes waiters to recheck the index too.
func (s *DiskStore) waitForWrite(k BlockKey) {
	for {
		done, busy := s.pending[k]
		if !busy {
			return
		}
		if done == nil {
			done = sync.NewCond(&s.mu)
			s.pending[k] = done
		}
		done.Wait()
	}
}

// Get returns a copy of the block's bytes if cached.
func (s *DiskStore) Get(k BlockKey) ([]byte, bool, error) {
	l, ok, err := s.read(k, diskRead{})
	return l.Bytes(), ok, err
}

// Acquire copies from a pinned slot. Only the buffer, never the disk slot,
// stays live for the duration of the lease.
func (s *DiskStore) Acquire(k BlockKey) (Lease, bool, error) {
	return s.read(k, diskRead{ctx: context.Background(), reuse: true})
}

func (s *DiskStore) leaseBuffer(buf []byte) Lease {
	if int64(len(buf)) != s.slotSize || s.slotSize > diskIdleBytes {
		return HeapLease(buf)
	}
	return HeapLeaseWithRelease(buf, func() {
		s.mu.Lock()
		if len(s.idle) < cap(s.idle) {
			s.idle = append(s.idle, buf)
		}
		s.mu.Unlock()
	})
}

// Called with mu held.
func (s *DiskStore) takeIdle(n int64) []byte {
	i := len(s.idle) - 1
	if n != s.slotSize || i < 0 {
		return nil
	}
	buf := s.idle[i]
	s.idle[i] = nil
	s.idle = s.idle[:i]
	return buf
}

type diskRead struct {
	ctx        context.Context
	start, end int64
	reuse      bool
	borrowed   *sketch
	owned      bool    // Hybrid.Get needs a private fallback on promotion pressure
	promote    *Hybrid // read directly into this hot set on a confirmed hit
}

// joinCopy registers while holding mu and returns with mu unlocked. The
// last waiter either takes the group's lease or releases it on cancellation.
func (s *DiskStore) joinCopy(ctx context.Context, m *slotMeta) (Lease, bool, error) {
	if m.waiters == nil {
		m.waiters = &diskWaiters{done: make(chan struct{})}
	}
	w := m.waiters
	w.remaining++
	s.mu.Unlock()
	select {
	case <-w.done:
	case <-ctx.Done():
	}
	s.mu.Lock()
	w.remaining--
	if err := ctx.Err(); err != nil {
		var drop Lease
		if w.remaining == 0 {
			drop = w.lease
		}
		s.mu.Unlock()
		drop.Release() // returning to the idle pool can take mu
		return Lease{}, false, err
	}
	l := w.lease
	if w.remaining > 0 {
		l = l.Clone()
	}
	s.mu.Unlock()
	return l, w.err == nil, w.err
}

// A zero end selects the entire published block.
func (s *DiskStore) read(k BlockKey, opt diskRead) (Lease, bool, error) {
	start, end := opt.start, opt.end
	s.mu.Lock()
	s.waitForWrite(k)
	if s.closing {
		s.mu.Unlock()
		return Lease{}, false, os.ErrClosed
	}
	slot, ok := s.index[k]
	if !ok {
		s.mu.Unlock()
		return Lease{}, false, nil
	}
	m := &s.meta[slot]
	n := m.length
	if end != 0 {
		if end > n {
			s.mu.Unlock()
			return Lease{}, false, fmt.Errorf("store: short block in slot %d: have %d bytes, need %d", slot, n, end)
		}
		n = end - start
	}
	if opt.borrowed != nil {
		// Serialize the hit with admission before dropping the victim lock.
		opt.borrowed.Increment(keyHash(k))
	}
	share := opt.reuse && end == 0
	if share {
		if m.copying {
			s.lru.MoveToFront(s.elem[slot])
			return s.joinCopy(opt.ctx, m)
		}
		m.copying = true
	}
	// Pool large subranges without making small requests retain a whole
	// slot. Only the requested bytes are read and exposed.
	capacity := n
	if end != 0 && m.length == s.slotSize && n > s.slotSize/2 && s.slotSize <= diskIdleBytes {
		capacity = s.slotSize
	}
	var buf []byte
	if opt.reuse {
		buf = s.takeIdle(capacity)
	}
	var promote bool
	if opt.promote != nil {
		l, claimed, err := opt.promote.claimFill(k)
		if l.Bytes() != nil || err != nil {
			s.mu.Unlock()
			return l, err == nil, err
		}
		promote = claimed
	}
	m.readers++
	s.readers++
	s.lru.MoveToFront(s.elem[slot])
	s.mu.Unlock()

	// Reserve only for a confirmed disk hit. No disk mutex spans RAM
	// pressure waits, arena allocation or the read itself.
	var r Reservation
	if promote {
		defer opt.promote.finishFill(k)
		r, _ = opt.promote.mem.reserve(context.Background(), k, n, nil)
		buf = r.Bytes()
	}
	if opt.promote != nil && !opt.owned && buf == nil {
		s.mu.Lock()
		buf = s.takeIdle(n)
		s.mu.Unlock()
	}
	if buf == nil {
		buf = make([]byte, capacity)
	}
	view := buf[:n:n]
	_, err := s.f.ReadAt(view, s.offset(slot)+start)
	var l Lease
	if err != nil {
		r.Abort()
		err = fmt.Errorf("store: read slot %d: %w", slot, err)
	} else if r.Bytes() != nil {
		// Keep the source pinned and indexed through metadata publication.
		// A concurrent deletion can retire the pin before this point.
		s.indexMu.RLock()
		if current, ok := s.index[k]; ok && current == slot {
			l, err = r.Commit()
		} else {
			l = r.Detach()
		}
		s.indexMu.RUnlock()
	} else if opt.reuse || (opt.promote != nil && !opt.owned) {
		l = s.leaseBuffer(buf)
		l.data = view
	} else {
		l = HeapLease(view)
	}

	// Mark the source before publishing a shared result. A racing RAM
	// hit can return earlier, without reaching ReadAt.
	l.disk = err == nil
	s.mu.Lock()
	if share {
		m.copying = false
		if w := m.waiters; w != nil {
			if w.remaining > 0 {
				w.lease, w.err = l.Clone(), err
			}
			m.waiters = nil
			close(w.done)
		}
	}
	m.readers--
	s.readers--
	if m.readers == 0 {
		if m.retired {
			m.retired = false
			s.free = append(s.free, slot)
			s.changed.Broadcast()
		} else if m.drained != nil {
			m.drained.Signal()
		} else if s.closing && s.readers == 0 {
			s.changed.Broadcast()
		}
	}
	s.mu.Unlock()
	return l, err == nil, err
}

// GetReader returns an io.Reader over the cached block and its length, so the
// caller can stream it out (e.g. straight to a socket) without materializing a
// copy. It refreshes LRU recency like Get.
//
// The returned reader is an io.SectionReader over the backing file at the
// block's slot: it is valid until that slot is reused by eviction, so consume it
// promptly rather than holding it.
func (s *DiskStore) GetReader(k BlockKey) (io.Reader, int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitForWrite(k)
	slot, ok := s.index[k]
	if !ok {
		return nil, 0, false, nil
	}
	if s.closing {
		return nil, 0, false, os.ErrClosed
	}
	n := s.meta[slot].length
	s.lru.MoveToFront(s.elem[slot])
	return io.NewSectionReader(s.f, s.offset(slot), n), n, true, nil
}

// Put inserts or refreshes a block, evicting the LRU block if at capacity.
func (s *DiskStore) Put(k BlockKey, data []byte) error {
	_, err := s.putIfAdmitted(k, data, nil)
	return err
}

// Admission and victim removal are one metadata operation. The reserved
// slot is invisible and cannot be selected again until WriteAt finishes.
func (s *DiskStore) putIfAdmitted(k BlockKey, data []byte, admit func(victim BlockKey) bool) (bool, error) {
	if len(data) == 0 {
		return false, ErrEmptyBlock
	}
	if int64(len(data)) > s.slotSize {
		return false, ErrBlockTooLarge
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		s.waitForWrite(k)
		if s.closing {
			return false, os.ErrClosed
		}
		if slot, ok := s.index[k]; ok {
			s.lru.MoveToFront(s.elem[slot])
			return true, nil
		}
		if len(s.free) > 0 || s.lru.Len() > 0 {
			break
		}
		// All slots are reserved or retired. Recheck after a release.
		s.changed.Wait()
	}

	if len(s.free) == 0 {
		back := s.lru.Back()
		victim := s.meta[back.Value.(int)].key
		if admit != nil && !admit(victim) {
			return false, nil
		}
	}

	slot := s.acquireSlot()
	s.pending[k] = nil
	// Removal prevents new pins. Only this slot's existing readers can
	// delay reuse of the LRU victim.
	if m := &s.meta[slot]; m.readers > 0 {
		m.drained = sync.NewCond(&s.mu)
		m.drained.Wait() // only the last reader signals, and no new reader can pin
		m.drained = nil
	}
	s.mu.Unlock()
	_, err := s.f.WriteAt(data, s.offset(slot))
	s.mu.Lock()
	if done := s.pending[k]; done != nil {
		done.Broadcast()
	}
	delete(s.pending, k)
	// Capacity waiters only exist when every slot was unavailable.
	if s.closing || (len(s.free) == 0 && s.lru.Len() == 0) {
		s.changed.Broadcast()
	}
	if err != nil {
		s.free = append(s.free, slot)
		return false, fmt.Errorf("store: write slot %d: %w", slot, err)
	}
	s.meta[slot] = slotMeta{key: k, length: int64(len(data))}
	s.indexMu.Lock()
	s.index[k] = slot
	s.indexMu.Unlock()
	s.elem[slot] = s.lru.PushFront(slot)
	return true, nil
}

// acquireSlot returns a free slot id, evicting the LRU block if none are free.
// Caller must hold s.mu.
func (s *DiskStore) acquireSlot() int {
	if n := len(s.free); n > 0 {
		slot := s.free[n-1]
		s.free = s.free[:n-1]
		return slot
	}
	// Evict the least-recently-used block and reuse its slot directly.
	back := s.lru.Back()
	slot := back.Value.(int)
	s.lru.Remove(back)
	delete(s.elem, slot)
	s.removeIndex(s.meta[slot].key)
	return slot
}

// removeIndex removes a key while the caller holds mu.
func (s *DiskStore) removeIndex(k BlockKey) {
	s.indexMu.Lock()
	delete(s.index, k)
	s.indexMu.Unlock()
}

// Has reports whether the block is cached, without affecting LRU order.
func (s *DiskStore) Has(k BlockKey) bool {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	_, ok := s.index[k]
	return ok
}

// Delete removes a block if present.
func (s *DiskStore) Delete(k BlockKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waitForWrite(k)
	slot, ok := s.index[k]
	if !ok {
		return false
	}
	s.lru.Remove(s.elem[slot])
	delete(s.elem, slot)
	s.removeIndex(k)
	if s.meta[slot].readers > 0 {
		s.meta[slot].retired = true
	} else {
		s.free = append(s.free, slot)
	}
	return true
}

// Len returns the number of cached blocks.
func (s *DiskStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.index)
}

// Slots returns the store's capacity in blocks.
func (s *DiskStore) Slots() int { return len(s.meta) }

// Close closes the backing file. The store must not be used afterwards.
func (s *DiskStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	s.idle = nil
	for s.readers > 0 || len(s.pending) > 0 {
		s.changed.Wait()
	}
	if s.f == nil {
		return nil
	}
	err := s.f.Close()
	s.f = nil
	return err
}
