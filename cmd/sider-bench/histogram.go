package main

import (
	"math"
	"math/bits"
	"time"
)

// histogram counts latencies in buckets no wider than 1/128 of their value, so
// memory does not depend on how long a run is. Below 256 ns, and for the
// minimum, mean and maximum, it is exact.
type histogram struct {
	counts   [subBuckets * 58]uint64
	n        uint64
	sum      uint64
	min, max uint64
}

const subBuckets = 128 // per power of two

func bucketOf(v uint64) int {
	if v < 2*subBuckets {
		return int(v)
	}
	shift := bits.Len64(v) - 8 // keeps the top 8 bits
	return shift*subBuckets + int(v>>shift)
}

// bucketMax is the largest value that bucketOf maps to i.
func bucketMax(i int) uint64 {
	if i < 2*subBuckets {
		return uint64(i)
	}
	shift := i/subBuckets - 1
	return uint64(i-shift*subBuckets+1)<<shift - 1
}

func (h *histogram) record(d time.Duration) {
	v := uint64(max(d, 0))
	if h.n == 0 || v < h.min {
		h.min = v
	}
	h.max = max(h.max, v)
	h.counts[bucketOf(v)]++
	h.n++
	h.sum += v
}

func (h *histogram) merge(o *histogram) {
	if o.n == 0 {
		return
	}
	if h.n == 0 || o.min < h.min {
		h.min = o.min
	}
	h.max = max(h.max, o.max)
	h.n += o.n
	h.sum += o.sum
	for i, c := range o.counts {
		h.counts[i] += c
	}
}

// percentile returns the smallest latency that at least p percent of the
// samples do not exceed (nearest rank), rounded up to the end of its bucket.
func (h *histogram) percentile(p float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	// 99.9% of 1000 is 999, not the 999.0000000000001 that floats make of it.
	rank := max(uint64(math.Ceil(p*float64(h.n)/100-1e-6)), 1)
	var seen uint64
	for i, c := range h.counts {
		if seen += c; seen >= rank {
			return time.Duration(min(bucketMax(i), h.max))
		}
	}
	return time.Duration(h.max)
}

func (h *histogram) mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return time.Duration(h.sum / h.n)
}
