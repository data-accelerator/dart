package engine

import (
	"bytes"
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/data-accelerator/dart/internal/fetch"
	"github.com/data-accelerator/dart/internal/store"
)

func TestClientBlockView(t *testing.T) {
	content := blob(16)
	e := prefetchEngine(t, content, 1, blockFetchFunc(func(ctx context.Context, _ string, lo, hi int64) (fetch.Range, error) {
		return prefetchResult(content, lo, hi), nil
	}))
	for i := 0; i < 2; i++ { // cold fill, then RAM hit
		b, err := e.borrowClientBlock(context.Background(), prefetchURL, e.objectID(prefetchURL), 16, 0, 5, 7)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(b.data, content[5:8]) || cap(b.data) != 3 || !bytes.Equal(b.owner.Bytes(), content) {
			t.Errorf("client view %x, backing length %d", b.data, len(b.owner.Bytes()))
		}
		b.Release()
		if b.data != nil || b.owner.Bytes() != nil {
			t.Fatal("release retained a view")
		}
	}
}

func TestClientDiskRanges(t *testing.T) {
	for _, window := range []int{1, 4} {
		content := blob(39)
		var loads atomic.Int32
		f := blockFetchFunc(func(ctx context.Context, _ string, lo, hi int64) (fetch.Range, error) {
			loads.Add(1)
			if lo%16 != 0 || hi != min(lo+15, 38) {
				t.Errorf("partial fill %d..%d", lo, hi)
			}
			return prefetchResult(content, lo, hi), nil
		})
		e := prefetchEngine(t, content, window, f)
		disk, err := store.Open(store.Options{Path: filepath.Join(t.TempDir(), "blocks"), SlotSize: 16, Slots: 4})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { disk.Close() })
		e.store = disk
		for _, bounds := range [][2]int64{{3, 6}, {36, 38}, {1, 35}, {5, 37}, {17, 17}, {0, 38}} {
			var out bytes.Buffer
			lo, hi := bounds[0], bounds[1]
			if err := e.Serve(context.Background(), &out, prefetchURL, lo, hi); err != nil || !bytes.Equal(out.Bytes(), content[lo:hi+1]) {
				t.Fatalf("window %d, %v: %x %v", window, bounds, out.Bytes(), err)
			}
		}
		if loads.Load() != 3 {
			t.Fatalf("whole fills = %d", loads.Load())
		}
		// Both the response and the backing lease contain only the requested bytes.
		b, err := e.borrowClientBlock(context.Background(), prefetchURL, e.objectID(prefetchURL), 39, 0, 7, 8)
		if err != nil || !bytes.Equal(b.owner.Bytes(), content[7:9]) || !bytes.Equal(b.data, content[7:9]) || cap(b.data) != 2 {
			t.Fatalf("range lease %x: %v", b.owner.Bytes(), err)
		}
		b.Release()
	}
}
