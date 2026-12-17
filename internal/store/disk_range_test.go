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
