package store

import "testing"

func TestLeaseHitTier(t *testing.T) {
	h, m, s := openHybrid(t, 1, 8)
	key := bk(1)
	if ok, err := s.PutClass(key, []byte("data"), Owned); !ok || err != nil {
		t.Fatal(err)
	}
	l, ok, err := h.Acquire(key)
	if !ok || err != nil || l.mem != m || l.HitTier() != "disk" {
		t.Fatal("promotion should report disk")
	}
	clone := l.Clone()
	l.Release()
	defer clone.Release()
	if l.HitTier() != "" || clone.HitTier() != "disk" {
		t.Fatal("tier lost across clone or release")
	}
	// Simulate a racing hot fill after an initial RAM miss.
	hot, ok, err := h.acquireDisk(s, key, false)
	defer hot.Release()
	if !ok || err != nil || hot.HitTier() != "ram" {
		t.Fatal("recheck was incorrectly counted as disk")
	}
	if HeapLease([]byte("legacy")).HitTier() != "" {
		t.Fatal("unknown tier classified as disk")
	}
}
