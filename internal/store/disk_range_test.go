package store

import (
	"errors"
	"io"
	"path/filepath"
	"testing"
)

type recordingDisk struct {
	diskFile
	length int
	offset int64
}

func (d *recordingDisk) ReadAt(p []byte, off int64) (int, error) {
	d.length, d.offset = len(p), off
	return d.diskFile.ReadAt(p, off)
}

func TestAcquireDiskRange(t *testing.T) {
	s := openTest(t, 16, 2)
	if err := s.Put(bk(1), []byte("blob-data")); err != nil {
		t.Fatal(err)
	}
	f := &recordingDisk{diskFile: s.f}
	s.f = f
	for _, bounds := range [][2]int64{{-1, 1}, {1, 0}, {1, 1}, {5, 4}, {0, 10}, {2, 1<<63 - 1}} {
		if _, ok, err := AcquireDiskRange(s, bk(1), bounds[0], bounds[1]); ok || err == nil {
			t.Fatalf("accepted %v", bounds)
		}
	}
	if f.length != 0 {
		t.Fatal("invalid range reached disk")
	}
	l, hit, err := AcquireDiskRange(s, bk(1), 5, 9)
	defer l.Release()
	if err != nil || !hit || string(l.Bytes()) != "data" || f.length != 4 || f.offset != s.offset(s.index[bk(1)])+5 {
		t.Fatalf("read %q at %d for %d bytes: %v", l.Bytes(), f.offset, f.length, err)
	}
	g := gateIO(t, s, false)
	g.err = io.ErrUnexpectedEOF
	g.release()
	if _, ok, err := AcquireDiskRange(s, bk(1), 0, 3); ok || !errors.Is(err, g.err) {
		t.Fatalf("read error: %t %v", ok, err)
	}
}

func TestDiskRangeBufferReuse(t *testing.T) {
	s := openTest(t, 16, 1)
	if err := s.Put(bk(1), []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	f := &recordingDisk{diskFile: s.f}
	s.f = f
	full, ok, err := s.Acquire(bk(1))
	if err != nil || !ok {
		t.Fatal(err)
	}
	ptr := &full.Bytes()[0]
	full.Release()
	small, ok, err := AcquireDiskRange(s, bk(1), 1, 9)
	if err != nil || !ok || &small.Bytes()[0] == ptr || cap(small.Bytes()) != 8 {
		t.Fatal("small request retained a full slot")
	}
	small.Release()
	l, ok, err := AcquireDiskRange(s, bk(1), 1, 16)
	if err != nil || !ok || &l.Bytes()[0] != ptr || string(l.Bytes()) != "123456789abcdef" || cap(l.Bytes()) != 15 || f.length != 15 || f.offset != 1 {
		t.Fatal("large request did not reuse clipped storage")
	}
	clone := l.Clone()
	l.Release()
	if len(s.idle) != 0 {
		t.Fatal("live range returned to pool")
	}
	clone.Release()
	again, ok, err := s.Acquire(bk(1))
	defer again.Release()
	if !ok || err != nil || &again.Bytes()[0] != ptr || string(again.Bytes()) != "0123456789abcdef" {
		t.Fatal("lost full buffer after range release")
	}
}

func TestDiskRangeShortTailBudget(t *testing.T) {
	s := openTest(t, 16, 2)
	if err := s.Put(bk(1), []byte("0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(bk(2), []byte("shorter-tail")); err != nil {
		t.Fatal(err)
	}
	full, ok, err := s.Acquire(bk(1))
	if err != nil || !ok {
		t.Fatal(err)
	}
	full.Release()
	// A speculative request reserves 12 bytes for this tail, even though
	// its ten requested bytes exceed half the 16-byte slot size.
	l, ok, err := AcquireDiskRange(s, bk(2), 1, 11)
	defer l.Release()
	if err != nil || !ok || string(l.Bytes()) != "horter-tai" || l.heap != nil || len(s.idle) != 1 {
		t.Fatal("short block consumed a full-slot buffer")
	}
}

func TestDiskRangeTouchBeforeIO(t *testing.T) {
	s, err := OpenTiered(TieredOptions{Path: filepath.Join(t.TempDir(), "disk"), SlotSize: 16, Slots: 1, OwnedFractionSet: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if ok, err := s.PutClass(bk(1), []byte("data"), Borrowed); !ok || err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s.borrowed.(*DiskStore), false)
	defer f.release()
	read := make(chan Lease, 1)
	go func() { l, _, _ := AcquireDiskRange(s, bk(1), 1, 3); read <- l }()
	awaitIO(t, f.entered)
	admitted := make(chan bool, 1)
	go func() {
		ok, err := s.PutClass(bk(2), []byte("cold"), Borrowed)
		if err != nil {
			t.Error(err)
		}
		admitted <- ok
	}()
	if awaitIO(t, admitted) || !s.Has(bk(1)) {
		t.Fatal("cold insertion displaced active hot hit")
	}
	f.release()
	l := awaitIO(t, read)
	defer l.Release()
	if string(l.Bytes()) != "at" {
		t.Fatal("wrong range")
	}
}

func TestDiskRangePin(t *testing.T) {
	s := openTest(t, 16, 1)
	if err := s.Put(bk(1), []byte("original")); err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s, false)
	read := make(chan Lease, 1)
	go func() {
		l, hit, err := AcquireDiskRange(s, bk(1), 1, 5)
		if !hit || err != nil {
			t.Errorf("hit %v: %v", hit, err)
		}
		read <- l
	}()
	awaitIO(t, f.entered)
	if !s.Delete(bk(1)) {
		t.Fatal("delete failed")
	}
	s.mu.Lock()
	retired := s.meta[0].retired && len(s.free) == 0
	s.mu.Unlock()
	if !retired {
		t.Fatal("range did not pin disk slot")
	}
	replace := make(chan error, 1)
	go func() { replace <- s.Put(bk(1), []byte("replaced")) }()
	f.release()
	l := awaitIO(t, read)
	defer l.Release()
	if err := awaitIO(t, replace); err != nil || string(l.Bytes()) != "rigi" {
		t.Fatalf("range after reuse: %q %v", l.Bytes(), err)
	}
}

func TestDiskRangeEligibility(t *testing.T) {
	h, m, d := openHybrid(t, 1, 8)
	if err := d.Put(bk(1), []byte("data")); err != nil {
		t.Fatal(err)
	}
	if !SupportsDiskRange(d) || !SupportsDiskRange(openTest(t, 16, 1)) {
		t.Fatal("disk range unavailable")
	}
	for _, s := range []Store{h, m} {
		if SupportsDiskRange(s) {
			t.Fatal("unexpected partial-read store")
		}
		if _, hit, err := AcquireDiskRange(s, bk(1), 1, 3); hit || err != nil {
			t.Fatal("unexpected partial hit")
		}
	}
	if m.Has(bk(1)) {
		t.Fatal("unsupported lookup promoted partial data")
	}
	l, ok, err := h.Acquire(bk(1))
	defer l.Release()
	if !ok || err != nil || string(l.Bytes()) != "data" || !m.Has(bk(1)) {
		t.Fatal("Hybrid lost full-block promotion")
	}
}

func TestDiskRangeAdmission(t *testing.T) {
	s, err := OpenTiered(TieredOptions{Path: filepath.Join(t.TempDir(), "disk"), SlotSize: 16, Slots: 4, OwnedFraction: 0.5})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, c := range []Class{Owned, Borrowed} {
		if ok, err := s.PutClass(bk(i), []byte("abc"), c); !ok || err != nil {
			t.Fatal(err)
		}
	}
	before := s.sk.adds
	for i := 0; i < 3; i++ {
		l, hit, err := AcquireDiskRange(s, bk(i), 1, 3)
		if err != nil || hit != (i < 2) || hit && string(l.Bytes()) != "bc" {
			t.Fatalf("key %d: %t %v", i, hit, err)
		}
		l.Release()
	}
	if s.sk.adds-before != 1 {
		t.Fatalf("admission events = %d", s.sk.adds-before)
	}
}
