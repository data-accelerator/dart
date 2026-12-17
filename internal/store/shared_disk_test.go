package store

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
)

type countedReads struct {
	diskFile
	reads atomic.Int64
}

func (f *countedReads) ReadAt(data []byte, off int64) (int, error) {
	f.reads.Add(1)
	return f.diskFile.ReadAt(data, off)
}

func BenchmarkParallelDiskLease(b *testing.B) {
	for _, mode := range []string{"same", "distinct"} {
		b.Run(mode, func(b *testing.B) {
			const size = 4 << 20
			workers := runtime.GOMAXPROCS(0)
			s, err := Open(Options{Path: filepath.Join(b.TempDir(), "disk"), SlotSize: size, Slots: workers})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			block := make([]byte, size)
			for i := 0; i < workers; i++ {
				if err := s.Put(bk(i), block); err != nil {
					b.Fatal(err)
				}
			}
			f := &countedReads{diskFile: s.f}
			s.f = f
			var ids atomic.Int64
			b.ReportAllocs()
			b.SetBytes(size)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				k := bk(0)
				if mode == "distinct" {
					k = bk(int(ids.Add(1) - 1))
				}
				for pb.Next() {
					l, ok, err := s.Acquire(k)
					if !ok || err != nil {
						b.Errorf("hit %v error %v", ok, err)
						return
					}
					l.Release()
				}
			})
			b.ReportMetric(float64(f.reads.Load())/float64(b.N), "reads/op")
		})
	}
}

func TestSharedDiskReadExcludesMutableAndPartialCopies(t *testing.T) {
	s := openTest(t, 4, 1)
	key := bk(1)
	if err := s.Put(key, []byte("data")); err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s, false)
	leased := make(chan Lease, 1)
	go func() {
		l, ok, err := s.Acquire(key)
		if !ok || err != nil {
			t.Errorf("lease: %v %v", ok, err)
		}
		leased <- l
	}()
	awaitIO(t, f.entered)
	independent := make(chan bool, 1)
	go func() {
		b, ok, err := s.Get(key)
		if !ok || err != nil || string(b) != "data" {
			independent <- false
			return
		}
		b[0] = 'X'
		l, ok, err := AcquireDiskRange(s, key, 1, 3)
		defer l.Release()
		independent <- ok && err == nil && string(l.Bytes()) == "at"
	}()
	if !awaitIO(t, independent) {
		t.Fatal("independent copies failed")
	}
	f.release()
	l := awaitIO(t, leased)
	defer l.Release()
	if string(l.Bytes()) != "data" {
		t.Fatal("mutable result changed lease")
	}
}

func TestSharedDiskReadCancellation(t *testing.T) {
	for _, survivor := range []bool{false, true} {
		s, err := OpenTiered(TieredOptions{Path: filepath.Join(t.TempDir(), "disk"), Slots: 1, SlotSize: 4, OwnedFractionSet: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		if err := s.Put(bk(1), []byte("data")); err != nil {
			t.Fatal(err)
		}
		d := s.borrowed.(*DiskStore)
		f := gateIO(t, d, false)
		result := make(chan Lease, 2)
		read := func() {
			l, ok, err := AcquireContext(context.Background(), s, bk(1))
			if !ok || err != nil {
				t.Errorf("read: %v %v", ok, err)
			}
			result <- l
		}
		go read()
		awaitIO(t, f.entered)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		canceled := make(chan error, 1)
		go func() {
			l, ok, err := AcquireContext(ctx, s, bk(1))
			if ok || l.Bytes() != nil {
				t.Error("canceled hit exposed data")
			}
			l.Release()
			canceled <- err
		}()
		expected := 1
		if survivor {
			expected++
			go read()
		}
		waitDiskState(t, d, func() bool { w := d.meta[0].waiters; return w != nil && w.remaining == expected })
		cancel()
		if err := awaitIO(t, canceled); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		f.release()
		for i := 0; i < expected; i++ {
			l := awaitIO(t, result)
			if string(l.Bytes()) != "data" {
				t.Fatal("cancellation corrupted shared bytes")
			}
			l.Release()
		}
		d.mu.Lock()
		idle := len(d.idle)
		d.mu.Unlock()
		if idle != 1 {
			t.Fatalf("final release retained %d buffers", idle)
		}
	}
}

func TestSharedDiskRead(t *testing.T) {
	for _, mode := range []string{"delete", "error", "close", "recency"} {
		t.Run(mode, func(t *testing.T) {
			s := openTest(t, 4, 2)
			key := bk(1)
			if err := s.Put(key, []byte("orig")); err != nil {
				t.Fatal(err)
			}
			slot := s.index[key]
			gate := gateIO(t, s, false)
			counter := &countedReads{diskFile: s.f}
			s.f = counter
			if mode == "error" {
				gate.err = io.ErrUnexpectedEOF
			}
			const readers = 6
			results := make(chan Lease, readers)
			read := func() {
				l, ok, err := s.Acquire(key)
				if !errors.Is(err, gate.err) || ok != (gate.err == nil) {
					t.Errorf("Acquire: %v %v", ok, err)
				}
				results <- l
			}
			go read()
			awaitIO(t, gate.entered)
			if mode == "recency" {
				if err := s.Put(bk(2), []byte("cold")); err != nil {
					t.Fatal(err)
				}
			}
			for i := 1; i < readers; i++ {
				go read()
			}
			waitDiskState(t, s, func() bool { w := s.meta[slot].waiters; return w != nil && w.remaining == readers-1 })
			closed := make(chan error, 1)
			switch mode {
			case "recency":
				replacement := make(chan error, 1)
				go func() { replacement <- s.Put(bk(3), []byte("new")) }()
				if err := awaitIO(t, replacement); err != nil || !s.Has(key) || s.Has(bk(2)) {
					t.Fatal("join did not refresh recency")
				}
			case "delete":
				if !s.Delete(key) {
					t.Fatal("Delete failed")
				}
				if _, ok, err := s.Acquire(key); ok || err != nil {
					t.Fatal("deleted copy still visible")
				}
				if err := s.Put(key, []byte("next")); err != nil {
					t.Fatal(err)
				}
				next, ok, err := s.Acquire(key)
				defer next.Release()
				if !ok || err != nil || string(next.Bytes()) != "next" {
					t.Fatal("replacement joined old copy")
				}
			case "close":
				go func() { closed <- s.Close() }()
				waitDiskState(t, s, func() bool { return s.closing })
			}
			gate.release()
			if mode == "close" {
				if err := awaitIO(t, closed); err != nil {
					t.Fatal(err)
				}
			}
			var ptr *byte
			for i := 0; i < readers; i++ {
				l := awaitIO(t, results)
				if mode == "error" {
					if l.Bytes() != nil {
						t.Fatal("partial failure exposed")
					}
				} else {
					if string(l.Bytes()) != "orig" {
						t.Fatal("stale or overwritten shared read")
					}
					if ptr != nil && ptr != &l.Bytes()[0] {
						t.Fatal("payload copied")
					}
					ptr = &l.Bytes()[0]
				}
				l.Release()
			}
			want := int64(1)
			if mode == "delete" {
				want++
			}
			if counter.reads.Load() != want {
				t.Fatalf("ReadAt calls = %d", counter.reads.Load())
			}
			if mode == "error" {
				l, ok, err := s.Acquire(key)
				defer l.Release()
				if !ok || err != nil || string(l.Bytes()) != "orig" {
					t.Fatal("failed read poisoned retry")
				}
			}
		})
	}
}
