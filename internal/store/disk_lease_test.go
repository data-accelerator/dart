package store

import (
	"bytes"
	"errors"
	"io"
	"path/filepath"
	"testing"
)

func BenchmarkDiskLease(b *testing.B) {
	const size = 4 << 20
	s, err := Open(Options{Path: filepath.Join(b.TempDir(), "disk"), SlotSize: size, Slots: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	if err := s.Put(bk(1), make([]byte, size)); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(size)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, ok, err := Acquire(s, bk(1))
		if !ok || err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}

func TestDiskLeaseLifetime(t *testing.T) {
	s := openTest(t, 4, 1)
	put := func(i int, b string) {
		t.Helper()
		if err := s.Put(bk(i), []byte(b)); err != nil {
			t.Fatal(err)
		}
	}
	get := func(i int) Lease {
		t.Helper()
		l, ok, err := Acquire(s, bk(i))
		if err != nil || !ok {
			t.Fatalf("Acquire(%d): %t %v", i, ok, err)
		}
		return l
	}
	put(1, "data")
	owned, ok, err := s.Get(bk(1))
	if err != nil || !ok {
		t.Fatal(err)
	}
	first := get(1)
	clone := first.Clone()
	first.Release()
	put(2, "next")
	second := get(2)
	if string(clone.Bytes()) != "data" || string(second.Bytes()) != "next" {
		t.Fatal("clone aliased a reused buffer")
	}
	ptr := &clone.Bytes()[0]
	clone.Release()
	third := get(2)
	if &third.Bytes()[0] != ptr {
		t.Fatal("last release did not recycle full block")
	}
	if !bytes.Equal(owned, []byte("data")) {
		t.Fatal("Get result was recycled")
	}
	second.Release()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if string(third.Bytes()) != "next" {
		t.Fatal("close invalidated lease")
	}
	third.Release()
	if len(s.idle) != 0 || cap(s.idle) != 0 {
		t.Fatal("closed disk retained buffers")
	}
}

func TestDiskLeaseIdleLimit(t *testing.T) {
	s := openTest(t, 4, 1)
	if err := s.Put(bk(1), []byte("data")); err != nil {
		t.Fatal(err)
	}
	var leases [12]Lease
	for i := range leases {
		l, ok, err := s.Acquire(bk(1))
		if !ok || err != nil {
			t.Fatal(err)
		}
		leases[i] = l
	}
	for i := range leases {
		leases[i].Release()
	}
	if len(s.idle) != 8 {
		t.Fatalf("retained %d buffers", len(s.idle))
	}
}

func TestDiskLeaseReadError(t *testing.T) {
	s := openTest(t, 4, 1)
	if err := s.Put(bk(1), []byte("data")); err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s, false)
	f.err = io.ErrUnexpectedEOF
	f.release()
	l, ok, err := Acquire(s, bk(1))
	if ok || !errors.Is(err, f.err) || l.Bytes() != nil {
		t.Fatalf("failed read = %v %v %v", ok, err, l.Bytes())
	}
	if err := s.Put(bk(2), []byte("end")); err != nil {
		t.Fatal(err)
	}
	l, ok, err = Acquire(s, bk(2))
	if !ok || err != nil || string(l.Bytes()) != "end" || cap(l.Bytes()) != 3 {
		t.Fatalf("tail = %v %v %v", ok, err, l.Bytes())
	}
	l.Release()
}
