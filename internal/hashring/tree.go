package hashring

// The owner at position 0 and the ranked readers form a breadth-first tree.
// Fill each parent's children before advancing to the next parent in rank
// order. Appending to this sequence leaves every existing edge intact.

// Parent returns the parent of position i with uniform fanout k.
func Parent(i, n, k int) int {
	return ParentWithRootFanout(i, n, k, k)
}

// ParentWithRootFanout uses degree rootK at the owner and k below it.
// The root and invalid inputs return -1. Lookup is O(1) without allocation.
func ParentWithRootFanout(i, n, k, rootK int) int {
	if i <= 0 || i >= n || k < 1 || rootK < 1 {
		return -1
	}
	if i <= rootK {
		return 0
	}
	// Positions after the root's children form groups of k starting at parent 1.
	return 1 + (i-rootK-1)/k
}

// Children returns the direct children of position i with uniform fanout k.
func Children(i, n, k int) []int {
	return ChildrenWithRootFanout(i, n, k, k)
}

// ChildrenWithRootFanout lists children in increasing rank, allocating only
// for existing children. Leaves and invalid inputs return nil.
func ChildrenWithRootFanout(i, n, k, rootK int) []int {
	if i < 0 || i >= n || k < 1 || rootK < 1 {
		return nil
	}
	// Parents form a prefix. Test its end before multiplying so the first
	// child is guaranteed to fit in [1,n), even for very large degrees.
	if i > ParentWithRootFanout(n-1, n, k, rootK) {
		return nil
	}
	first, degree := 1, rootK
	if i > 0 {
		first, degree = 1+rootK+(i-1)*k, k
	}
	out := make([]int, min(degree, n-first))
	for j := range out {
		out[j] = first + j
	}
	return out
}

// Depth returns the distance to the root with uniform fanout k.
func Depth(i, n, k int) int {
	return DepthWithRootFanout(i, n, k, k)
}

// DepthWithRootFanout counts edges to the root without allocating.
// The root has depth zero. Invalid inputs return -1.
func DepthWithRootFanout(i, n, k, rootK int) int {
	if i < 0 || i >= n || k < 1 || rootK < 1 {
		return -1
	}
	if k == 1 && i > 0 {
		// Each level contains one position per chain below the root.
		return 1 + (i-1)/rootK
	}
	depth := 0
	for i > 0 {
		i = ParentWithRootFanout(i, n, k, rootK)
		depth++
	}
	return depth
}
