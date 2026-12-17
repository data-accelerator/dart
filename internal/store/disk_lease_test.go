package store

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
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
	if l, ok, err := s.Acquire(bk(1)); ok || err != nil || l.Bytes() != nil {
		t.Fatal("expected empty miss")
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
	if l, ok, err := s.Acquire(bk(2)); ok || !errors.Is(err, os.ErrClosed) || l.Bytes() != nil {
		t.Fatal("expected closed error")
	}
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
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range leases {
		wg.Add(1)
		go func(l *Lease) { defer wg.Done(); <-start; l.Release() }(&leases[i])
	}
	close(start)
	wg.Wait()
	if len(s.idle) != 8 {
		t.Fatalf("retained %d buffers", len(s.idle))
	}
}

func TestDiskLeaseByteLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		keep int
	}{{"above_four", 8 << 20, 4}, {"at_limit", 32 << 20, 1}, {"above_limit", (32 << 20) + 1, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTest(t, int64(tc.size), 1)
			if err := s.Put(bk(1), make([]byte, tc.size)); err != nil {
				t.Fatal(err)
			}
			leases := make([]Lease, tc.keep+1)
			for i := range leases {
				l, ok, err := s.Acquire(bk(1))
				if !ok || err != nil || len(l.Bytes()) != tc.size || (l.heap == nil) != (tc.keep == 0) {
					t.Fatalf("size %d: %t %v", tc.size, ok, err)
				}
				leases[i] = l
			}
			for i := range leases {
				leases[i].Release()
			}
			retained := 0
			for _, buf := range s.idle {
				retained += cap(buf)
			}
			if retained != tc.keep*tc.size || retained > 32<<20 {
				t.Fatalf("retained %d bytes", retained)
			}
		})
	}
}

func TestDiskLeaseConcurrentReuse(t *testing.T) {
	s := openTest(t, 512, 2)
	const workers = 6
	var wg sync.WaitGroup
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			want := data(byte(i), 512)
			for j := 0; j < 100; j++ {
				if err := s.Put(bk(i), want); err != nil {
					t.Error(err)
					return
				}
				l, ok, err := s.Acquire(bk(i))
				if err != nil {
					t.Error(err)
					return
				}
				if !ok {
					continue
				} // another writer evicted this key
				clone := l.Clone()
				l.Release()
				runtime.Gosched()
				if !bytes.Equal(clone.Bytes(), want) {
					t.Errorf("live clone for key %d changed", i)
				}
				clone.Release()
			}
		}(i)
	}
	wg.Wait()
}

func TestDiskLeaseDuringClose(t *testing.T) {
	s := openTest(t, 4, 1)
	if err := s.Put(bk(1), []byte("data")); err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s, false)
	read := make(chan Lease, 1)
	go func() {
		l, ok, err := s.Acquire(bk(1))
		if err != nil || !ok {
			t.Errorf("Acquire: %t %v", ok, err)
		}
		read <- l
	}()
	awaitIO(t, f.entered)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	waitDiskState(t, s, func() bool { return s.closing })
	f.release()
	l := awaitIO(t, read)
	if err := awaitIO(t, closed); err != nil {
		t.Fatal(err)
	}
	if string(l.Bytes()) != "data" {
		t.Fatal("Close corrupted live copy")
	}
	l.Release()
	if len(s.idle) != 0 {
		t.Fatal("late return retained a buffer")
	}
}

type partialDiskRead struct {
	diskFile
	first *byte
}

func (f *partialDiskRead) ReadAt(p []byte, off int64) (int, error) {
	f.first = &p[0]
	n, err := f.diskFile.ReadAt(p[:2], off)
	if err != nil {
		return n, err
	}
	return n, io.ErrUnexpectedEOF
}

func TestDiskLeasePartialReadOnReuse(t *testing.T) {
	s := openTest(t, 4, 1)
	if err := s.Put(bk(1), []byte("past")); err != nil {
		t.Fatal(err)
	}
	old, ok, err := s.Acquire(bk(1))
	if !ok || err != nil {
		t.Fatal(err)
	}
	original := &old.Bytes()[0]
	old.Release()

	if err := s.Put(bk(2), []byte("next")); err != nil {
		t.Fatal(err)
	}
	f := &partialDiskRead{diskFile: s.f}
	s.f = f
	bad, ok, err := s.Acquire(bk(2))
	s.f = f.diskFile
	if f.first != original || !errors.Is(err, io.ErrUnexpectedEOF) || ok || bad.Bytes() != nil {
		t.Fatalf("partial read: reused=%v hit=%v err=%v bytes=%q", f.first == original, ok, err, bad.Bytes())
	}
	fresh, ok, err := s.Acquire(bk(2))
	defer fresh.Release()
	if !ok || err != nil || string(fresh.Bytes()) != "next" {
		t.Fatalf("retry: %q %v", fresh.Bytes(), err)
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
