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
		if err != nil || !bytes.Equal(b.Bytes(), content[7:9]) {
			t.Fatalf("range lease %x: %v", b.Bytes(), err)
		}
		b.Release()
	}
}
