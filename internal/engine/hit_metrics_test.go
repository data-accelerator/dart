package engine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/data-accelerator/dart/internal/metrics"
	"github.com/data-accelerator/dart/internal/peer"
	"github.com/data-accelerator/dart/internal/store"
)

func TestCacheAndWriteLatency(t *testing.T) {
	content := blob(16)
	e := prefetchEngine(t, content, 1, &forbiddenOrigin{})
	disk, err := store.OpenTiered(store.TieredOptions{Path: filepath.Join(t.TempDir(), "disk"), SlotSize: 16, Slots: 2})
	if err != nil {
		t.Fatal(err)
	}
	mem, err := store.OpenMem(store.MemOptions{SlotSize: 16, Slots: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := store.NewHybrid(mem, disk)
	defer h.Close()
	reg := metrics.NewRegistry()
	e.mx = NewMetrics(reg)
	ctx := context.Background()
	key := blockKeyFor(prefetchURL)
	if err := disk.Put(key, content); err != nil {
		t.Fatal(err)
	}
	e.store = disk
	// A partial hit reads from disk. A later Hybrid promotion also uses disk.
	var b bytes.Buffer
	if err := e.Serve(ctx, &b, prefetchURL, 1, 3); err != nil || !bytes.Equal(b.Bytes(), content[1:4]) {
		t.Fatal(err)
	}
	if _, ok, err := e.acquireCached(ctx, key, 0, 17); ok || err == nil {
		t.Fatal("expected short-hit error")
	}
	e.store = h
	if err := e.Serve(ctx, io.Discard, prefetchURL, 0, 15); err != nil {
		t.Fatal(err)
	}
	fail := rangeWriteFunc(func([]byte) (int, error) { return 1, io.ErrClosedPipe })
	if err := e.Serve(ctx, fail, prefetchURL, 0, 15); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	l, ok, err := e.PeerLeaseSource()(ctx, peer.BlockRequest{Key: key, URL: prefetchURL})
	defer l.Release()
	if !ok || err != nil {
		t.Fatal(err)
	}

	if _, ok, err := e.acquireCached(ctx, store.BlockKey{Chunk: 42}, 0, 0); ok || err != nil {
		t.Fatal("expected miss")
	}
	var out strings.Builder
	if err := reg.Render(&out); err != nil {
		t.Fatal(err)
	}
	for _, sample := range []string{
		`dart_cache_hit_seconds_count{tier="ram"} 2`,
		`dart_cache_hit_seconds_count{tier="disk"} 2`,
		`dart_client_write_seconds_count 3`,
		`dart_block_source_total{source="cache"} 4`,
		`dart_bytes_total{direction="client"} 20`,
	} {
		if !strings.Contains(out.String(), "\n"+sample+"\n") {
			t.Errorf("missing %s", sample)
		}
	}
}
