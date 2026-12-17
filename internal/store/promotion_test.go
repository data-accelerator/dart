package store

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"
)

func BenchmarkHybridPromotion(b *testing.B) {
	const size = 4 << 20
	s, err := OpenTiered(TieredOptions{Path: filepath.Join(b.TempDir(), "blocks"), SlotSize: size, Slots: 4, OwnedFraction: 1})
	if err != nil {
		b.Fatal(err)
	}
	mem, err := OpenMem(MemOptions{SlotSize: size, Slots: 1})
	if err != nil {
		b.Fatal(err)
	}
	h := NewHybrid(mem, s)
	defer h.Close()
	for i := 0; i < 2; i++ {
		if ok, err := s.PutClass(bk(i), make([]byte, size), Owned); err != nil || !ok {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.SetBytes(size)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, ok, err := h.Acquire(bk(i % 2))
		if !ok || err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}

func TestHybridMemoryBackingLease(t *testing.T) {
	for _, pressure := range []bool{false, true} {
		s, err := OpenTiered(TieredOptions{Memory: true, SlotSize: 64, Slots: 1, OwnedFraction: 1})
		if err != nil {
			t.Fatal(err)
		}
		m := openMem(t, 64, 1)
		h := NewHybrid(m, s)
		t.Cleanup(func() { h.Close() })
		if pressure {
			if err := m.Put(bk(3), []byte("hot")); err != nil {
				t.Fatal(err)
			}
			hot, _, _ := m.Acquire(bk(3))
			defer hot.Release()
		}
		if ok, err := s.PutClass(bk(1), []byte("first"), Owned); err != nil || !ok {
			t.Fatal(err)
		}
		l, ok, err := h.Acquire(bk(1))
		defer l.Release()
		if err != nil || !ok || m.Has(bk(1)) == pressure {
			t.Fatal("unexpected promotion")
		}
		if ok, err := s.PutClass(bk(2), []byte("second"), Owned); err != nil || !ok {
			t.Fatal("backing slot remained pinned")
		}
		h.Delete(bk(1))
		if string(l.Bytes()) != "first" {
			t.Fatal("deleted lease changed")
		}
	}
}

func TestHybridConcurrentPromotion(t *testing.T) {
	h, m, s := openHybrid(t, 4, 8)
	for i := 1; i <= 4; i++ {
		if err := m.Put(bk(i), []byte("hot")); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.PutClass(bk(5), []byte("disk"), Owned); err != nil || !ok {
		t.Fatal(err)
	}
	f := gateIO(t, s.owned.(*DiskStore), false)
	results := make(chan Lease, 8)
	read := func() {
		l, ok, err := h.Acquire(bk(5))
		if !ok || err != nil {
			t.Errorf("hit %v: %v", ok, err)
		}
		results <- l
	}
	go read()
	awaitIO(t, f.entered)
	for i := 1; i < cap(results); i++ {
		go read()
	}
	var leases []Lease
	defer func() {
		for i := range leases {
			leases[i].Release()
		}
	}()
	for i := 1; i < cap(results); i++ {
		leases = append(leases, awaitIO(t, results))
	}
	b, ok, err := h.Get(bk(5))
	if err != nil || !ok || string(b) != "disk" {
		t.Fatal("concurrent Get failed")
	}
	b[0] = 'X'
	if ok, err := h.PutClass(bk(5), []byte("disk"), Owned); err != nil || !ok {
		t.Fatal("concurrent PutClass failed")
	}
	if m.Len() != 3 || m.Has(bk(5)) {
		t.Fatal("duplicate promotions displaced hot entries")
	}
	f.release()
	leases = append(leases, awaitIO(t, results))
	if m.Len() != 4 || !m.Has(bk(5)) {
		t.Fatal("promotion did not publish")
	}
	for _, l := range leases {
		if string(l.Bytes()) != "disk" {
			t.Fatal("duplicate lost bytes")
		}
	}
}

func TestHybridRecheckAfterRAMMiss(t *testing.T) {
	h, m, s := openHybrid(t, 1, 8)
	key := bk(1)
	if _, hit, err := m.Acquire(key); hit || err != nil {
		t.Fatal("expected initial miss")
	}
	// Another request publishes while this reader moves to the backing tier.
	if ok, err := h.PutClass(key, []byte("data"), Borrowed); err != nil || !ok {
		t.Fatal(err)
	}
	f := gateIO(t, s.borrowed.(*DiskStore), false)
	f.err = io.ErrUnexpectedEOF
	f.release()
	for _, evict := range []bool{false, true} {
		if evict && !s.Delete(key) {
			t.Fatal("missing backing block")
		}
		before := s.sk.adds
		l, hit, err := h.acquireDisk(s, key, false)
		if err != nil || !hit || string(l.Bytes()) != "data" || l.mem != m || f.paused.Load() {
			t.Fatal("available RAM hit lost or read from disk")
		}
		l.Release()
		if s.sk.adds-before != 1 {
			t.Fatal("duplicate or missing admission touch")
		}
	}
}

type readDestination struct {
	diskFile
	first *byte
}

func (f *readDestination) ReadAt(p []byte, off int64) (int, error) {
	f.first = &p[0]
	return f.diskFile.ReadAt(p, off)
}

func TestHybridOwnedFallback(t *testing.T) {
	for _, busy := range []bool{false, true} {
		h, m, s := openHybrid(t, 1, 8)
		key := bk(1)
		want := bytes.Repeat([]byte("d"), 64)
		if ok, err := s.PutClass(key, want, Owned); err != nil || !ok {
			t.Fatal(err)
		}
		d := s.owned.(*DiskStore)
		warm, _, _ := d.Acquire(key)
		warm.Release()
		if busy {
			_, claimed, _ := h.claimFill(key)
			if !claimed {
				t.Fatal("failed to claim fill")
			}
			defer h.finishFill(key)
		} else {
			if err := m.Put(bk(2), []byte("hot")); err != nil {
				t.Fatal(err)
			}
			held, _, _ := m.Acquire(bk(2))
			defer held.Release()
		}
		f := &readDestination{diskFile: d.f}
		d.f = f
		b, ok, err := h.Get(key)
		if !ok || err != nil || !bytes.Equal(b, want) || &b[0] != f.first || len(d.idle) != 1 {
			t.Fatal("fallback copied or borrowed pooled bytes")
		}
		b[0] = 'X'
		again, ok, err := d.Acquire(key)
		defer again.Release()
		if !ok || err != nil || !bytes.Equal(again.Bytes(), want) || b[0] != 'X' {
			t.Fatal("owned result aliased another read")
		}
	}
}

func TestHybridDirectPromotion(t *testing.T) {
	for _, class := range []Class{Owned, Borrowed} {
		h, m, s := openHybrid(t, 1, 8)
		if err := m.Put(bk(1), []byte("hot")); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := h.Acquire(bk(2)); ok || err != nil || !m.Has(bk(1)) {
			t.Fatal("miss evicted hot data")
		}
		if ok, err := s.PutClass(bk(2), []byte("disk"), class); !ok || err != nil {
			t.Fatal(err)
		}
		l, ok, err := h.Acquire(bk(2))
		if !ok || err != nil {
			t.Fatal(err)
		}
		defer l.Release()
		hot, ok, err := m.Acquire(bk(2))
		if !ok || err != nil {
			t.Fatal(err)
		}
		defer hot.Release()
		if string(l.Bytes()) != "disk" || &l.Bytes()[0] != &hot.Bytes()[0] {
			t.Fatal("did not deliver promoted slot")
		}
		if ok, err := s.PutClass(bk(3), []byte("more"), class); !ok || err != nil {
			t.Fatal(err)
		}
		tmp, ok, err := h.Acquire(bk(3))
		defer tmp.Release()
		if err != nil || !ok || string(tmp.Bytes()) != "more" || m.Has(bk(3)) {
			t.Fatal("pinned promotion fallback failed")
		}
		owned, ok, err := h.Get(bk(2))
		if !ok || err != nil {
			t.Fatal(err)
		}
		owned[0] = 'x'
		h.Delete(bk(2))
		if !bytes.Equal(l.Bytes(), []byte("disk")) {
			t.Fatal("promotion lost immutable ownership")
		}
	}
}

func TestHybridDeleteDuringPromotion(t *testing.T) {
	h, m, s := openHybrid(t, 1, 8)
	if ok, err := s.PutClass(bk(1), []byte("data"), Owned); err != nil || !ok {
		t.Fatal(err)
	}
	f := gateIO(t, s.owned.(*DiskStore), false)
	read := make(chan Lease, 1)
	go func() {
		l, ok, err := h.Acquire(bk(1))
		if !ok || err != nil {
			t.Errorf("hit %v: %v", ok, err)
		}
		read <- l
	}()
	awaitIO(t, f.entered)
	if m.Has(bk(1)) || !h.Delete(bk(1)) {
		t.Fatal("unexpected visibility during promotion")
	}
	f.release()
	l := awaitIO(t, read)
	defer l.Release()
	if string(l.Bytes()) != "data" || h.Has(bk(1)) {
		t.Fatal("lost active read or republished deleted key")
	}
}

func TestHybridCloseDuringPromotion(t *testing.T) {
	h, _, s := openHybrid(t, 1, 8)
	if ok, err := s.PutClass(bk(1), []byte("data"), Owned); err != nil || !ok {
		t.Fatal(err)
	}
	disk := s.owned.(*DiskStore)
	f := gateIO(t, disk, false)
	read := make(chan Lease, 1)
	go func() {
		l, ok, err := h.Acquire(bk(1))
		if !ok || err != nil {
			t.Errorf("hit %v: %v", ok, err)
		}
		read <- l
	}()
	awaitIO(t, f.entered)
	closed := make(chan error, 1)
	go func() { closed <- h.Close() }()
	waitDiskState(t, disk, func() bool { return disk.closing })
	f.release()
	if err := awaitIO(t, closed); err != nil {
		t.Fatal(err)
	}
	l := awaitIO(t, read)
	defer l.Release()
	if string(l.Bytes()) != "data" {
		t.Fatal("shutdown lost pinned promotion")
	}
}

func TestHybridPromotionReadFailure(t *testing.T) {
	h, m, s := openHybrid(t, 1, 8)
	if ok, err := s.PutClass(bk(1), []byte("data"), Owned); err != nil || !ok {
		t.Fatal(err)
	}
	f := gateIO(t, s.owned.(*DiskStore), false)
	f.err = io.ErrUnexpectedEOF
	f.release()
	if _, ok, err := h.Acquire(bk(1)); ok || !errors.Is(err, f.err) || m.Has(bk(1)) {
		t.Fatal("failed read published")
	}
	l, ok, err := h.Acquire(bk(1))
	defer l.Release()
	if !ok || err != nil || !m.Has(bk(1)) {
		t.Fatal("failed read leaked reservation")
	}
}
