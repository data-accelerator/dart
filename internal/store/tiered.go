package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
)

// The tiered layer splits the block cache into two physically isolated budgets:
//
//	owned    blocks this node is the authoritative holder of (HRW top-R).
//	         Default 80% of capacity, LRU, exempt from TinyLFU admission.
//	borrowed copies obtained because a local client asked for them or because
//	         this node relayed them. Default 20%, TinyLFU-admitted.
//
// The split is the point: without it a burst of hot borrowed copies would evict
// the owned shard set, destroying the cluster's balanced distributed cache (the
// aggregate capacity that placement depends on). Isolating the budgets means
// borrowed churn can only ever consume its own 20%.
//
// Admission matters for the same reason at a smaller scale: a stream of one-shot
// relayed blocks must not wipe warm borrowed entries, so a candidate is only
// admitted over an eviction victim when TinyLFU estimates it at least as popular
// (see sketch.go).

// Class says which budget a block belongs to.
type Class uint8

const (
	// Owned marks a block this node authoritatively holds (HRW top-R).
	Owned Class = iota
	// Borrowed marks a copy fetched for a local read or relayed for a peer.
	Borrowed
)

// String returns the class name.
func (c Class) String() string {
	if c == Owned {
		return "owned"
	}
	return "borrowed"
}

// ClassStore is a Store that also understands the owned/borrowed split. Plain
// Store methods behave as if writing Borrowed (the conservative default).
type ClassStore interface {
	Store
	// PutClass inserts a block into the given budget. admitted reports whether
	// the block was actually stored: a Borrowed candidate can be rejected by
	// admission, which is not an error.
	PutClass(k BlockKey, data []byte, c Class) (admitted bool, err error)
	// Stats reports per-class occupancy and capacity.
	Stats() TieredStats
}

// TieredStats is a snapshot of per-class occupancy.
type TieredStats struct {
	// SlotWaits and WriteBypasses count memory reservation pressure/admission.
	SlotWaits      uint64
	WriteBypasses  uint64
	OwnedBlocks    int
	OwnedSlots     int
	BorrowedBlocks int
	BorrowedSlots  int
	// AdmitRejected counts Borrowed candidates refused by TinyLFU.
	AdmitRejected uint64
	// MemBlocks and MemSlots describe the in-memory hot set when the store is
	// wrapped in a Hybrid. A memory-only Tiered reports both budgets combined;
	// a disk-only Tiered reports zero.
	MemBlocks int
	MemSlots  int
}

// TieredOptions configures a Tiered store.
type TieredOptions struct {
	// Memory selects two RAM budgets without opening files. Path is unused.
	Memory bool
	// Path, SlotSize and Slots have the same meaning as store.Options; Slots is
	// the total capacity, split between the two budgets.
	Path     string
	SlotSize int64
	Slots    int
	// OwnedFraction is the share of Slots reserved for owned blocks
	// (0 <= f <= 1). Zero defaults to 0.8 unless OwnedFractionSet is true.
	// The endpoints disable one class; intermediate shares keep at least
	// one slot in each class and therefore require Slots >= 2.
	OwnedFraction float64
	// OwnedFractionSet distinguishes an explicit zero from the API zero value.
	OwnedFractionSet bool
}

// budgetStore keeps each backend's admission check atomic with its eviction.
type budgetStore interface {
	Store
	Slots() int
	putIfAdmitted(BlockKey, []byte, func(BlockKey) bool) (bool, error)
}

// Tiered is a ClassStore backed by independent owned and borrowed budgets,
// either disk files or RAM stores. Neither can evict the other's blocks.
type Tiered struct {
	owned    budgetStore
	borrowed budgetStore
	memory   bool
	slotSize int64

	// Serialize disk publication and removal for the same key across both budgets.
	diskWriters map[BlockKey]chan struct{}
	sk          *sketch

	mu       sync.Mutex
	rejected uint64
}

var _ ClassStore = (*Tiered)(nil)

// ErrBadTieredOptions is returned by OpenTiered for malformed options.
var ErrBadTieredOptions = errors.New("store: positive slot size/capacity and a finite share in [0,1] required; split budgets need at least two slots")

// OpenTiered creates a backing file for each enabled class (Path+".owned",
// Path+".borrowed") and returns an empty Tiered store. With Memory set, it opens
// only RAM stores. A disabled class allocates no file, slots or admission sketch.
func OpenTiered(opt TieredOptions) (*Tiered, error) {
	if opt.SlotSize <= 0 || opt.Slots < 1 {
		return nil, ErrBadTieredOptions
	}
	f := opt.OwnedFraction
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f > 1 {
		// Fail loudly: silently substituting 0.8 would turn "disable the owned
		// budget" into "reserve 80% of the cache for it" — the opposite.
		return nil, ErrBadTieredOptions
	}
	if f == 0 && !opt.OwnedFractionSet {
		f = 0.8
	}
	ownedSlots := int(float64(opt.Slots) * f)
	if f > 0 && f < 1 {
		if opt.Slots < 2 {
			return nil, ErrBadTieredOptions
		}
		if ownedSlots < 1 {
			ownedSlots = 1
		}
		if ownedSlots >= opt.Slots {
			ownedSlots = opt.Slots - 1
		}
	}
	borrowedSlots := opt.Slots - ownedSlots

	openBudget := func(suffix string, slots int) (budgetStore, error) {
		if slots == 0 {
			return disabledBudget{}, nil
		}
		if opt.Memory {
			return OpenMem(MemOptions{SlotSize: opt.SlotSize, Slots: slots})
		}
		return Open(Options{Path: opt.Path + suffix, SlotSize: opt.SlotSize, Slots: slots})
	}
	o, err := openBudget(".owned", ownedSlots)
	if err != nil {
		return nil, fmt.Errorf("store: owned budget: %w", err)
	}
	b, err := openBudget(".borrowed", borrowedSlots)
	if err != nil {
		o.Close()
		return nil, fmt.Errorf("store: borrowed budget: %w", err)
	}
	t := &Tiered{owned: o, borrowed: b, memory: opt.Memory, slotSize: opt.SlotSize}
	if !opt.Memory {
		t.diskWriters = make(map[BlockKey]chan struct{})
	}
	if borrowedSlots > 0 {
		t.sk = newSketch(borrowedSlots)
	}
	return t, nil
}

// ClassEnabled reports whether a class has persistent cache capacity.
// Capacities are fixed at construction; the method is concurrent-safe and O(1).
func (t *Tiered) ClassEnabled(c Class) bool {
	if c == Owned {
		return t.owned.Slots() > 0
	}
	return t.borrowed.Slots() > 0
}

func (t *Tiered) touchBorrowed(k BlockKey) {
	if t.sk != nil {
		t.sk.Increment(keyHash(k))
	}
}

// keyHash derives the sketch hash for a block key.
func keyHash(k BlockKey) uint64 { return fmix64(k.Chunk ^ (k.Block * 0x9e3779b97f4a7c15)) }

// Get returns the block from either budget. Owned is checked first: it is the
// authoritative copy. Only traffic the admission policy governs feeds the
// estimator — borrowed hits and misses. Owned hits are excluded: owned blocks
// are never evicted via the sketch, and counting them would drive the halving
// cadence (sized for the borrowed budget) far too fast, decaying warm borrowed
// estimates to zero where a one-shot could evict them.
func (t *Tiered) Get(k BlockKey) ([]byte, bool, error) {
	if data, ok, err := t.owned.Get(k); err != nil || ok {
		return data, ok, err
	}
	t.touchBorrowed(k)
	return t.borrowed.Get(k)
}

// Acquire borrows immutable memory hits; disk budgets return an owned copy.
func (t *Tiered) Acquire(k BlockKey) (Lease, bool, error) {
	return t.acquire(context.Background(), k)
}

func (t *Tiered) acquire(ctx context.Context, k BlockKey) (Lease, bool, error) {
	if l, ok, err := AcquireContext(ctx, t.owned, k); err != nil || ok {
		return l, ok, err
	}
	t.touchBorrowed(k)
	return AcquireContext(ctx, t.borrowed, k)
}

// SupportsDiskRange lets callers skip preparing a second lookup key for
// memory and Hybrid hits. Only pure disk stores support this fast path.
func SupportsDiskRange(s Store) bool {
	switch d := s.(type) {
	case *DiskStore:
		return true
	case *Tiered:
		return !d.memory
	}
	return false
}

// AcquireDiskRange borrows just [start,end) of a published disk block. A miss
// or unsupported store leaves admission untouched for the normal whole-block
// lookup. In particular, Hybrid must still promote complete backing hits.
func AcquireDiskRange(s Store, k BlockKey, start, end int64) (Lease, bool, error) {
	if start < 0 || start >= end {
		return Lease{}, false, fmt.Errorf("store: invalid block range [%d,%d)", start, end)
	}
	read := func(s Store, sk *sketch) (Lease, bool, error) {
		d, ok := s.(*DiskStore)
		if !ok {
			return Lease{}, false, nil
		}
		return d.read(k, diskRead{start: start, end: end, reuse: true, borrowed: sk})
	}
	t, ok := s.(*Tiered)
	if !ok {
		return read(s, nil)
	}
	if t.memory {
		return Lease{}, false, nil
	}
	if l, hit, err := read(t.owned, nil); err != nil || hit {
		return l, hit, err
	}
	return read(t.borrowed, t.sk)
}

// Reserve obtains a private slot in the selected memory budget. Disk-backed
// budgets return ErrNoReservation for the buffered write path. Disabled classes
// return ErrNoSlot immediately so callers deliver without cache publication.
func (t *Tiered) Reserve(ctx context.Context, k BlockKey, n int64, c Class) (Reservation, error) {
	if err := ctx.Err(); err != nil {
		return Reservation{}, err
	}
	if n <= 0 {
		return Reservation{}, ErrEmptyBlock
	}
	if n > t.slotSize {
		return Reservation{}, ErrBlockTooLarge
	}
	if !t.ClassEnabled(c) {
		return Reservation{}, ErrNoSlot
	}
	if !t.memory {
		return Reservation{}, ErrNoReservation
	}
	budget := t.owned
	var admit func(BlockKey) bool
	rejected := false
	if c != Owned {
		budget = t.borrowed
		t.sk.Increment(keyHash(k))
		admit = func(victim BlockKey) bool {
			ok := t.sk.Admit(keyHash(k), keyHash(victim))
			rejected = !ok
			return ok
		}
	}
	r, err := budget.(*MemStore).reserve(ctx, k, n, admit)
	if rejected {
		t.mu.Lock()
		t.rejected++
		t.mu.Unlock()
	}
	if err == nil {
		r.tier, r.class = t, c
	}
	return r, err
}

func (t *Tiered) commit(r *Reservation) (Lease, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r.class != Owned && t.owned.Has(r.key) {
		l := r.lease
		*r = Reservation{}
		return l, nil
	}
	k, c := r.key, r.class
	l, err := r.commit()
	if err == nil && c == Owned {
		t.borrowed.Delete(k)
	}
	return l, err
}

// GetReader streams the block from either budget, with the same estimator
// scoping as Get.
func (t *Tiered) GetReader(k BlockKey) (io.Reader, int64, bool, error) {
	if r, n, ok, err := t.owned.GetReader(k); err != nil || ok {
		return r, n, ok, err
	}
	t.touchBorrowed(k)
	return t.borrowed.GetReader(k)
}

// Touch records an access to k in the admission estimator without reading the
// block: used by wrappers (Hybrid) whose fast tier answers the read but must
// not let the key's borrowed-budget estimate decay while it does. Owned keys
// are skipped — owned traffic never feeds the estimator (see Get).
func (t *Tiered) Touch(k BlockKey) {
	if t.owned.Has(k) {
		return
	}
	t.touchBorrowed(k)
}

// Put inserts the block into the borrowed budget (the conservative default for
// callers that do not know the class). An admission rejection is not an error.
func (t *Tiered) Put(k BlockKey, data []byte) error {
	_, err := t.PutClass(k, data, Borrowed)
	return err
}

// beginDiskWrite serializes promotion, publication and deletion across
// budgets for exactly one key. Allocate a notification only on contention.
func (t *Tiered) beginDiskWrite(k BlockKey) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		done, busy := t.diskWriters[k]
		if !busy {
			t.diskWriters[k] = nil
			return
		}
		if done == nil {
			done = make(chan struct{})
			t.diskWriters[k] = done
		}
		t.mu.Unlock()
		<-done
		t.mu.Lock()
	}
}

func (t *Tiered) endDiskWrite(k BlockKey) {
	t.mu.Lock()
	if done := t.diskWriters[k]; done != nil {
		close(done)
	}
	delete(t.diskWriters, k)
	t.mu.Unlock()
}

// PutClass inserts a block into the given budget.
//
// Owned blocks bypass TinyLFU admission because this node is responsible for
// them. A pinned/filling memory arena may still decline physical insertion.
// Borrowed blocks
// go through TinyLFU admission once the budget is full, so a one-shot block
// cannot evict a warm one.
func (t *Tiered) PutClass(k BlockKey, data []byte, c Class) (bool, error) {
	if len(data) == 0 {
		return false, ErrEmptyBlock
	}
	if int64(len(data)) > t.slotSize {
		return false, ErrBlockTooLarge
	}
	if !t.ClassEnabled(c) {
		return false, nil
	}
	if t.memory {
		// Serialize the existing-entry check with class promotion. Borrowing keeps
		// the entry stable without copying or holding the lock across payload work.
		t.mu.Lock()
		l, ok, err := Acquire(t.owned, k)
		if err == nil && !ok && c != Owned {
			l, ok, err = Acquire(t.borrowed, k)
		}
		t.mu.Unlock()
		if err != nil {
			return false, err
		}
		if ok {
			l.Release()
			return true, nil
		}
		r, err := t.Reserve(context.Background(), k, int64(len(data)), c)
		if errors.Is(err, ErrNoSlot) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		copy(r.Bytes(), data)
		l, err = r.Commit()
		l.Release()
		return err == nil, err
	}
	t.beginDiskWrite(k)
	defer t.endDiskWrite(k)
	if c == Owned {
		if err := t.owned.Put(k, data); err != nil {
			return false, err
		}
		// A block lives in exactly one budget: promoting to owned drops the
		// borrowed copy, or Len/Stats would double-count and the authoritative
		// block would stay evictable.
		t.borrowed.Delete(k)
		return true, nil
	}

	// Already owned: nothing to admit, but still refresh recency as promised —
	// the copy stays put (owned is authoritative; a borrowed copy must not
	// shadow it).
	if t.owned.Has(k) {
		return true, t.owned.Put(k, data)
	}
	if t.borrowed.Has(k) {
		return true, t.borrowed.Put(k, data)
	}

	// Insertion is itself an access: feed the estimator so a write-only
	// pattern does not leave every estimate at 0 (where admission degenerates
	// to always-admit).
	t.sk.Increment(keyHash(k))

	// Below capacity: admitted freely. At capacity: admitted only when at
	// least as popular as the block that would be evicted. The TinyLFU
	// comparison and victim removal run inside the borrowed store's lock
	// (putIfAdmitted), so the victim compared is exactly the victim evicted —
	// no concurrent Get/Delete/Put can reorder the LRU in between.
	admitted, err := t.borrowed.putIfAdmitted(k, data, func(victim BlockKey) bool {
		return t.sk.Admit(keyHash(k), keyHash(victim))
	})
	if err != nil {
		return false, err
	}
	if !admitted {
		t.mu.Lock()
		t.rejected++
		t.mu.Unlock()
	}
	return admitted, nil
}

// Has reports whether either budget holds the block.
func (t *Tiered) Has(k BlockKey) bool { return t.owned.Has(k) || t.borrowed.Has(k) }

// Delete removes the block from either budget.
func (t *Tiered) Delete(k BlockKey) bool {
	if !t.memory {
		t.beginDiskWrite(k)
		defer t.endDiskWrite(k)
	}
	d1 := t.owned.Delete(k)
	d2 := t.borrowed.Delete(k)
	return d1 || d2
}

// Len returns the total number of cached blocks across both budgets.
func (t *Tiered) Len() int { return t.owned.Len() + t.borrowed.Len() }

// Stats reports per-class occupancy.
func (t *Tiered) Stats() TieredStats {
	t.mu.Lock()
	rejected := t.rejected
	t.mu.Unlock()
	st := TieredStats{
		OwnedBlocks:    t.owned.Len(),
		OwnedSlots:     t.owned.Slots(),
		BorrowedBlocks: t.borrowed.Len(),
		BorrowedSlots:  t.borrowed.Slots(),
		AdmitRejected:  rejected,
	}
	if t.memory {
		st.MemBlocks = st.OwnedBlocks + st.BorrowedBlocks
		st.MemSlots = st.OwnedSlots + st.BorrowedSlots
		for _, budget := range []budgetStore{t.owned, t.borrowed} {
			if s, ok := budget.(*MemStore); ok {
				st.SlotWaits += s.waits.Load()
				st.WriteBypasses += s.bypasses.Load()
			}
		}
	}
	return st
}

// Close releases both budgets.
func (t *Tiered) Close() error {
	err1 := t.owned.Close()
	if err2 := t.borrowed.Close(); err1 == nil {
		err1 = err2
	}
	return err1
}
