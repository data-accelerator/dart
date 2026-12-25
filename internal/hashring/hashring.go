// Package hashring implements DART's two deterministic, coordination-free
// primitives:
//
//   - weighted Rendezvous Hashing (HRW) for chunk placement, and
//   - a breadth-first k-ary tree with an optional separate root degree, derived
//     from the supplied ordering for the P2P distribution topology.
//
// Determinism is a load-bearing invariant of the whole system: because there
// is no coordinator, every node must independently compute a byte-identical
// ordering from identical (key, member-set, weights) inputs — regardless of
// the order members arrived from the Kubernetes watch, the CPU architecture,
// or the Go build. A silent divergence would not produce an error; it would
// only cause a wrong owner / wrong tree parent, i.e. a silent cache miss or an
// extra hop. The exported functions here therefore go out of their way to be
// reproducible, and the accompanying tests pin that reproducibility (see the
// cross-language golden values in hashring_test.go and the shuffle-invariance
// tests).
package hashring

import (
	"encoding/binary"
	"math"
	"sort"
)

// Node is a cluster member participating in placement / distribution.
type Node struct {
	// ID is the stable node identity (e.g. Kubernetes nodeName or a persistent
	// UUID stored under the cache dir). It MUST be identical across all nodes
	// and stable across restarts; never derive it from an ephemeral value such
	// as PodIP, or a restart would reshard the whole ring.
	ID string

	// Weight reflects relative cache capacity (heterogeneous machines). Values
	// <= 0 are treated as 1. Equal weights reduce to standard (unweighted) HRW.
	Weight float64
}

// two64 is 2^64, exactly representable in float64.
const two64 = 18446744073709551616.0

// Hash64 is a deterministic 64-bit hash of (key, nodeID).
//
// It is intentionally dependency-free and fully specified so results are
// identical across platforms and Go versions:
//
//   - FNV-1a (64-bit) over the little-endian 8 bytes of key followed by the
//     raw bytes of nodeID, then
//   - a splitmix64/murmur3-style fmix64 finalizer for good avalanche.
//
// The exact construction is pinned by cross-language golden tests; changing it
// reshuffles the entire ring and MUST be treated as a breaking, epoch-bumping
// change.
func Hash64(key uint64, nodeID string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	var kb [8]byte
	binary.LittleEndian.PutUint64(kb[:], key)
	for _, b := range kb {
		h ^= uint64(b)
		h *= prime64
	}
	for i := 0; i < len(nodeID); i++ {
		h ^= uint64(nodeID[i])
		h *= prime64
	}
	return fmix64(h)
}

func fmix64(z uint64) uint64 {
	z ^= z >> 33
	z *= 0xff51afd7ed558ccd
	z ^= z >> 33
	z *= 0xc4ceb9fe1a85ec53
	z ^= z >> 33
	return z
}

// score returns the weighted Rendezvous Hashing score of node for key; higher
// wins. It uses the standard weighted-HRW formula score = weight / -ln(u),
// where u is a hash-derived value kept inside (0,1) to avoid the ln(1)=0 and
// ln(0)=-inf edge cases. Larger hash -> u closer to 1 -> -ln(u) closer to 0 ->
// larger score, so weight scales ownership share.
//
// Rounding honesty: float64(h) cannot represent the top 1024 uint64 values
// exactly; for h in [2^64-2^10, 2^64) it rounds to 2^64, making u exactly 1.0
// and score -Inf (probability ~5.5e-17 per key-node pair). This is benign:
// -Inf simply sorts last, ties still break by ID, so the total order and the
// input-order independence hold. A strictly-inside-(0,1) construction would be
// a breaking change (epoch bump, golden regeneration) to fix a 1-in-10^16
// placement nudge; not worth it.
//
// NaN needs no guard: weights arrive via JSON (which cannot represent NaN or
// ±Inf — marshal errors, unmarshal rejects) or are hardcoded; see A4 of
// docs/design-assumptions.md.
func score(key uint64, n Node) float64 {
	w := n.Weight
	if w <= 0 {
		w = 1
	}
	// (h + 0.5) / 2^64 is inside (0,1) except for the 1024 largest h, where
	// float64 rounding makes u exactly 1.0 and score -Inf (see above).
	u := (float64(Hash64(key, n.ID)) + 0.5) / two64
	return w / -math.Log(u)
}

func precedes(a, b Node, sa, sb float64) bool {
	if sa != sb {
		return sa > sb
	}
	return a.ID < b.ID
}

// InTop reports whether id is among the first n nodes of Rank. Counting
// predecessors lets classification stop as soon as the node falls outside.
func InTop(key uint64, nodes []Node, id string, n int) bool {
	if n <= 0 {
		return false
	}
	for _, self := range nodes {
		if self.ID != id {
			continue
		}
		target := score(key, self)
		for _, other := range nodes {
			if other.ID != id && precedes(other, self, score(key, other), target) {
				n--
				if n == 0 {
					return false
				}
			}
		}
		return true
	}
	return false
}

// Rank returns a new slice of nodes ordered by descending HRW score for key.
//
// Ties (equal score) are broken by ascending ID. Since IDs are unique this is
// a strict total order, which makes the result independent of the input order
// — the property the whole coordination-free design relies on. The input slice
// is never modified.
func Rank(key uint64, nodes []Node) []Node {
	n := len(nodes)
	idx := make([]int, n)
	scores := make([]float64, n)
	for i := range nodes {
		idx[i] = i
		scores[i] = score(key, nodes[i])
	}
	sort.Slice(idx, func(a, b int) bool {
		ia, ib := idx[a], idx[b]
		return precedes(nodes[ia], nodes[ib], scores[ia], scores[ib])
	})
	out := make([]Node, n)
	for i, j := range idx {
		out[i] = nodes[j]
	}
	return out
}

// Top returns the highest-ranked n nodes for key (owner plus replica
// candidates). If n exceeds the member count, all nodes are returned. n <= 0
// returns nil.
func Top(key uint64, nodes []Node, n int) []Node {
	if n <= 0 {
		return nil
	}
	r := Rank(key, nodes)
	if n < len(r) {
		r = r[:n]
	}
	return r
}
