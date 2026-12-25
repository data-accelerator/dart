package hashring

// Regression tests for issue #14 H4. Parent and Depth must not allocate.

import "testing"

func TestParentZeroAllocs(t *testing.T) {
	const n, k = 100000, 4
	allocs := testing.AllocsPerRun(1000, func() {
		if p := Parent(99999, n, k); p < 0 {
			t.Fatal("parent of a leaf must exist")
		}
	})
	if allocs != 0 {
		t.Fatalf("Parent allocates %.1f per call, want 0", allocs)
	}
}

func TestDepthZeroAllocs(t *testing.T) {
	const n, k = 100000, 4
	allocs := testing.AllocsPerRun(1000, func() {
		if d := Depth(99999, n, k); d < 0 {
			t.Fatal("depth of a leaf must exist")
		}
	})
	if allocs != 0 {
		t.Fatalf("Depth allocates %.1f per call, want 0", allocs)
	}
}
