package store

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Pause the first access of the selected kind at the actual file boundary.
type gatedFile struct {
	diskFile
	write   bool
	paused  atomic.Bool
	entered chan struct{}
	resume  chan struct{}
	err     error
}

func gateIO(t *testing.T, s *DiskStore, write bool) *gatedFile {
	t.Helper()
	f := &gatedFile{diskFile: s.f, write: write, entered: make(chan struct{}), resume: make(chan struct{})}
	s.f = f
	t.Cleanup(func() { f.release() })
	return f
}

func (f *gatedFile) release() {
	select {
	case <-f.resume:
	default:
		close(f.resume)
	}
}

func (f *gatedFile) pause() error {
	if f.paused.CompareAndSwap(false, true) {
		close(f.entered)
		<-f.resume
		return f.err
	}
	return nil
}

func (f *gatedFile) ReadAt(b []byte, off int64) (int, error) {
	if !f.write {
		if err := f.pause(); err != nil {
			return 0, err
		}
	}
	return f.diskFile.ReadAt(b, off)
}

func (f *gatedFile) WriteAt(b []byte, off int64) (int, error) {
	if f.write {
		if err := f.pause(); err != nil {
			return 0, err
		}
	}
	return f.diskFile.WriteAt(b, off)
}

func awaitIO[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("disk operation stalled")
	}
	panic("unreachable")
}

func TestIndependentDiskIO(t *testing.T) {
	for _, write := range []bool{false, true} {
		name := "read"
		if write {
			name = "write"
		}
		t.Run(name, func(t *testing.T) {
			s := openTest(t, 64, 4)
			if err := s.Put(bk(1), []byte("hot")); err != nil {
				t.Fatal(err)
			}
			f := gateIO(t, s, write)
			done := make(chan error, 1)
			go func() {
				if write {
					done <- s.Put(bk(2), []byte("new"))
					return
				}
				_, _, err := s.Get(bk(1))
				done <- err
			}()
			awaitIO(t, f.entered)
			if !s.mu.TryLock() {
				t.Fatal("disk I/O holds the metadata mutex")
			}
			s.mu.Unlock()
			other := make(chan error, 1)
			go func() {
				if _, ok, err := s.Get(bk(42)); ok || err != nil {
					other <- errors.New("expected miss")
					return
				}
				if b, ok, err := s.Get(bk(1)); !ok || err != nil || string(b) != "hot" {
					other <- errors.New("missing hot block")
					return
				}
				other <- s.Put(bk(3), []byte("other"))
			}()
			if err := awaitIO(t, other); err != nil {
				t.Fatal(err)
			}
			if s.Has(bk(2)) || s.Len() != 2 {
				t.Fatal("unpublished slot counted as visible")
			}
			f.release()
			if err := awaitIO(t, done); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func waitDiskState(t *testing.T, s *DiskStore, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		ok := ready()
		s.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("disk state did not advance")
}

func TestDiskCopySurvivesSlotReuse(t *testing.T) {
	for _, op := range []string{"evict", "delete"} {
		t.Run(op, func(t *testing.T) {
			s := openTest(t, 64, 1)
			waiting := make(chan struct{}, 1)
			s.changed.L = waitNotifier{&s.mu, waiting}
			if err := s.Put(bk(1), []byte("original")); err != nil {
				t.Fatal(err)
			}
			f := gateIO(t, s, false)
			read := make(chan string, 1)
			go func() { b, _, _ := s.Get(bk(1)); read <- string(b) }()
			awaitIO(t, f.entered)
			if op == "delete" {
				if !s.Delete(bk(1)) {
					t.Fatal("delete failed")
				}
				s.mu.Lock()
				retired := s.meta[0].retired && len(s.free) == 0
				s.mu.Unlock()
				if !retired {
					t.Fatal("pinned slot became reusable on delete")
				}
			}
			put := make(chan error, 1)
			go func() { put <- s.Put(bk(2), []byte("replaced")) }()
			if op == "evict" {
				waitDiskState(t, s, func() bool { return s.meta[0].drained != nil })
			} else {
				awaitIO(t, waiting) // Put must need the retired slot release to make progress.
			}
			if s.Len() != 0 || s.Has(bk(1)) || s.Has(bk(2)) {
				t.Fatal("slot visible during reuse")
			}
			f.release()
			if got := awaitIO(t, read); got != "original" {
				t.Fatalf("pinned copy = %q", got)
			}
			if err := awaitIO(t, put); err != nil {
				t.Fatal(err)
			}
			if b, ok, err := s.Get(bk(2)); err != nil || !ok || string(b) != "replaced" {
				t.Fatal("replacement missing")
			}
		})
	}
}

func TestDiskCloseDuringPinnedEviction(t *testing.T) {
	for _, fail := range []bool{false, true} {
		s := openTest(t, 64, 1)
		if err := s.Put(bk(1), []byte("original")); err != nil {
			t.Fatal(err)
		}
		// The outer gate parks the first reader. The second passes through
		// it and parks at the inner gate, so both pins precede eviction.
		inner := gateIO(t, s, false)
		outer := gateIO(t, s, false)
		if fail {
			outer.err = io.ErrUnexpectedEOF
		}
		read := func(result chan<- error) {
			b, ok, err := s.Get(bk(1))
			if err == nil && (!ok || string(b) != "original") {
				t.Errorf("pinned copy: %q %v", b, ok)
			}
			result <- err
		}
		last, first := make(chan error, 1), make(chan error, 1)
		go read(last)
		awaitIO(t, outer.entered)
		go read(first)
		awaitIO(t, inner.entered)
		write := make(chan error, 1)
		go func() { write <- s.Put(bk(2), []byte("replacement")) }()
		waitDiskState(t, s, func() bool { return s.meta[0].drained != nil && s.meta[0].readers == 2 })
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		waitDiskState(t, s, func() bool { return s.closing })
		inner.release()
		if err := awaitIO(t, first); err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		waiting := s.meta[0].readers == 1 && s.meta[0].drained != nil
		s.mu.Unlock()
		if !waiting {
			t.Fatal("eviction did not wait for final reader")
		}
		select {
		case <-write:
			t.Fatal("writer reused pinned slot")
		case <-closed:
			t.Fatal("Close skipped pending writer")
		default:
		}
		outer.release()
		if err := awaitIO(t, last); !errors.Is(err, outer.err) {
			t.Fatalf("final reader: %v", err)
		}
		if err := awaitIO(t, write); err != nil {
			t.Fatal(err)
		}
		if err := awaitIO(t, closed); err != nil {
			t.Fatal(err)
		}
	}
}

// Signal after Cond.Wait registers the waiter and releases its lock.
type waitNotifier struct {
	sync.Locker
	waiting chan struct{}
}

func (n waitNotifier) Unlock() {
	n.Locker.Unlock()
	select {
	case n.waiting <- struct{}{}:
	default:
	}
}

func TestDiskReadWaitsForPublication(t *testing.T) {
	s := openTest(t, 64, 1)
	f := gateIO(t, s, true)
	put := make(chan error, 1)
	go func() { put <- s.Put(bk(1), []byte("first")) }()
	awaitIO(t, f.entered)
	get := make(chan string, 1)
	go func() { b, _, _ := s.Get(bk(1)); get <- string(b) }()
	waitDiskState(t, s, func() bool { return s.pending[bk(1)] != nil })
	f.release()
	if err := awaitIO(t, put); err != nil {
		t.Fatal(err)
	}
	if got := awaitIO(t, get); got != "first" {
		t.Fatalf("waiting reader got %q", got)
	}
}

func TestDiskWriteWaiters(t *testing.T) {
	for _, fail := range []bool{false, true} {
		s := openTest(t, 64, 2)
		f := gateIO(t, s, true)
		if fail {
			f.err = io.ErrShortWrite
		}
		first := make(chan error, 1)
		go func() { first <- s.Put(bk(1), []byte("first")) }()
		awaitIO(t, f.entered)
		// All duplicates must already be waiting when the first writer
		// broadcasts. A single Signal would leave the others stranded.
		const duplicates = 8
		waiting := make(chan struct{}, duplicates)
		s.mu.Lock()
		s.pending[bk(1)] = sync.NewCond(waitNotifier{&s.mu, waiting})
		s.mu.Unlock()
		retry := make(chan error, duplicates)
		for i := 0; i < duplicates; i++ {
			go func() { retry <- s.Put(bk(1), []byte("retry")) }()
		}
		for i := 0; i < duplicates; i++ {
			awaitIO(t, waiting)
		}
		f.release()
		if err := awaitIO(t, first); !errors.Is(err, f.err) {
			t.Fatalf("write error = %v", err)
		}
		for i := 0; i < duplicates; i++ {
			if err := awaitIO(t, retry); err != nil {
				t.Fatal(err)
			}
		}
		want := "first"
		if fail {
			want = "retry"
		}
		if b, ok, err := s.Get(bk(1)); err != nil || !ok || string(b) != want || s.Len() != 1 {
			t.Fatalf("got %q, want %q", b, want)
		}
	}
}

func TestDiskCloseDrainsIO(t *testing.T) {
	for _, write := range []bool{false, true} {
		s := openTest(t, 64, 2)
		if err := s.Put(bk(1), []byte("hot")); err != nil {
			t.Fatal(err)
		}
		f := gateIO(t, s, write)
		done := make(chan error, 1)
		if write {
			go func() { done <- s.Put(bk(2), []byte("new")) }()
		} else {
			f.err = io.ErrUnexpectedEOF
			go func() { _, _, err := s.Get(bk(1)); done <- err }()
		}
		awaitIO(t, f.entered)
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		waitDiskState(t, s, func() bool { return s.closing })
		if err := s.Put(bk(3), []byte("late")); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("late write: %v", err)
		}
		select {
		case <-closed:
			t.Fatal("closed file with I/O in flight")
		default:
		}
		f.release()
		if err := awaitIO(t, done); !errors.Is(err, f.err) {
			t.Fatalf("I/O error = %v", err)
		}
		if err := awaitIO(t, closed); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDiskPublicationIsKeyScoped(t *testing.T) {
	s := openTiered(t, 8, 0.5)
	f := gateIO(t, s.owned.(*DiskStore), true)
	key := bk(1)
	// Pick two distinct keys that shared a publication stripe before #128.
	i := 2
	for keyHash(bk(i))%64 != keyHash(key)%64 {
		i++
	}
	put := func(k BlockKey, result chan<- error) {
		_, err := s.PutClass(k, []byte("data"), Owned)
		result <- err
	}
	first, other := make(chan error, 1), make(chan error, 1)
	go put(key, first)
	awaitIO(t, f.entered)
	go put(bk(i), other)
	if err := awaitIO(t, other); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Acquire(bk(0)); err != nil || ok {
		t.Fatal("expected miss")
	}
	f.release()
	if err := awaitIO(t, first); err != nil {
		t.Fatal(err)
	}
}

// Compare with -cpu=1,8. The working set fits in the page cache on typical
// hosts so this measures lock contention and copy costs on resident hits.
func BenchmarkDiskParallelGet(b *testing.B) {
	const size = 4 << 20
	const slots = 32
	s, err := Open(Options{Path: filepath.Join(b.TempDir(), "blocks"), SlotSize: size, Slots: slots})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	buf := make([]byte, size)
	for i := 0; i < slots; i++ {
		if err := s.Put(bk(i), buf); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(size)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if data, ok, err := s.Get(bk(i % slots)); err != nil || !ok || len(data) != size {
				b.Errorf("Get: hit=%v err=%v bytes=%d", ok, err, len(data))
				return
			}
			i++
		}
	})
}

func TestDiskPendingWriterIsolation(t *testing.T) {
	s := openTest(t, 64, 2)
	if err := s.Put(bk(1), []byte("visible")); err != nil {
		t.Fatal(err)
	}
	f := gateIO(t, s, true)
	first := make(chan error, 1)
	go func() { first <- s.Put(bk(2), []byte("first")) }()
	awaitIO(t, f.entered)
	waiting := make(chan struct{}, 1)
	s.mu.Lock()
	s.pending[bk(2)] = sync.NewCond(waitNotifier{&s.mu, waiting})
	s.mu.Unlock()
	duplicate := make(chan error, 1)
	go func() { duplicate <- s.Put(bk(2), []byte("duplicate")) }()
	awaitIO(t, waiting)
	for i := 0; i < 100; i++ {
		if _, ok, err := s.Get(bk(1)); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	select {
	case <-waiting:
		t.Fatal("unrelated reader woke pending writer")
	case <-duplicate:
		t.Fatal("duplicate passed pending write")
	case <-time.After(20 * time.Millisecond):
	}
	f.release()
	if err := awaitIO(t, first); err != nil {
		t.Fatal(err)
	}
	if err := awaitIO(t, duplicate); err != nil {
		t.Fatal(err)
	}
	if buf, ok, err := s.Get(bk(2)); err != nil || !ok || string(buf) != "first" {
		t.Fatal("duplicate replaced first write")
	}
}

func TestDiskCapacityWriterProgress(t *testing.T) {
	for _, mode := range []string{"success", "failure", "close"} {
		t.Run(mode, func(t *testing.T) {
			s := openTest(t, 64, 1)
			waiting := make(chan struct{}, 1)
			s.changed.L = waitNotifier{&s.mu, waiting}
			f := gateIO(t, s, true)
			if mode == "failure" {
				f.err = io.ErrShortWrite
			}
			first, next := make(chan error, 1), make(chan error, 1)
			go func() { first <- s.Put(bk(1), []byte("first")) }()
			awaitIO(t, f.entered)
			go func() { next <- s.Put(bk(2), []byte("next")) }()
			awaitIO(t, waiting)
			closed := make(chan error, 1)
			if mode == "close" {
				go func() { closed <- s.Close() }()
				awaitIO(t, waiting) // Close is draining the first write.
			}
			f.release()
			if err := awaitIO(t, first); !errors.Is(err, f.err) {
				t.Fatalf("first write: %v", err)
			}
			err := awaitIO(t, next)
			if mode == "close" {
				if !errors.Is(err, os.ErrClosed) {
					t.Fatalf("waiting write: %v", err)
				}
				if err := awaitIO(t, closed); err != nil {
					t.Fatal(err)
				}
			} else if err != nil || !s.Has(bk(2)) {
				t.Fatalf("waiting write: %v", err)
			}
		})
	}
}

// Count actual wakeups of a capacity waiter while an unrelated read finishes.
func TestDiskVisibleReadDoesNotBroadcast(t *testing.T) {
	s := openTest(t, 64, 2)
	if err := s.Put(bk(1), []byte("hit")); err != nil {
		t.Fatal(err)
	}
	waiting := make(chan struct{}, 1)
	s.changed.L = waitNotifier{&s.mu, waiting}
	done := make(chan struct{})
	go func() {
		s.mu.Lock()
		s.changed.Wait()
		s.mu.Unlock()
		close(done)
	}()
	awaitIO(t, waiting)
	defer func() {
		s.mu.Lock()
		s.changed.Broadcast()
		s.mu.Unlock()
		awaitIO(t, done)
	}()
	for i := 0; i < 100; i++ {
		if _, ok, err := s.Get(bk(1)); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	select {
	case <-done:
		t.Fatal("ordinary hit woke a capacity waiter")
	case <-time.After(20 * time.Millisecond):
	}
}
