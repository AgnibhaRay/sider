package main

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestBucketsAreContiguousAndNarrow(t *testing.T) {
	for i := range len(histogram{}.counts) {
		top := bucketMax(i)
		if bucketOf(top) != i {
			t.Fatalf("bucketMax(%d) = %d is in bucket %d", i, top, bucketOf(top))
		}
		if top == math.MaxUint64 {
			if i != len(histogram{}.counts)-1 {
				t.Fatalf("bucket %d is not the last but holds the largest value", i)
			}
			return
		}
		if bucketOf(top+1) != i+1 {
			t.Fatalf("%d follows bucket %d but is in bucket %d", top+1, i, bucketOf(top+1))
		}
	}
	t.Fatal("no bucket for the largest value")
}

func TestPercentileOfSmallSets(t *testing.T) {
	for _, tc := range []struct {
		samples []time.Duration
		p       float64
		want    time.Duration
	}{
		{nil, 50, 0},
		{[]time.Duration{7}, 50, 7},
		{[]time.Duration{7}, 99.9, 7},
		{[]time.Duration{1, 2}, 50, 1}, // the old code answered 2
		{[]time.Duration{1, 2}, 51, 2},
		{[]time.Duration{4, 1, 3, 2}, 75, 3},
		{[]time.Duration{1, 2, 3}, 100, 3},
		{[]time.Duration{1, 2, 3}, 0, 1},
	} {
		var h histogram
		for _, d := range tc.samples {
			h.record(d)
		}
		if got := h.percentile(tc.p); got != tc.want {
			t.Errorf("p%v of %v: got %d, want %d", tc.p, tc.samples, got, tc.want)
		}
	}

	// Ranks that are whole numbers must not be pushed up by rounding.
	var h histogram
	for i := 1; i <= 1000; i++ {
		h.record(0)
	}
	h.record(100)
	for range 1000 - 1 { // 2000 samples: 1000 zeros, then 100, then 200s
		h.record(200)
	}
	if a, b := h.percentile(50), h.percentile(50.05); a != 0 || b != 100 {
		t.Errorf("ranks 1000 and 1001 of 2000: got %v and %v, want 0 and 100", a, b)
	}
	h = histogram{}
	for range 999 {
		h.record(1)
	}
	h.record(2)
	if got := h.percentile(99.9); got != 1 {
		t.Errorf("p99.9 of 999 ones and a two: got %d, want 1", got)
	}
}

func TestPercentileMatchesSortedSamples(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var parts [3]histogram
	var samples []time.Duration
	var sum time.Duration
	for i := range 50_000 {
		d := time.Duration(math.Exp(rng.Float64()*20) * 10) // 10 ns to 4.8 s
		samples = append(samples, d)
		sum += d
		parts[i%2].record(d) // the third stays empty
	}
	var h histogram
	for i := range parts {
		h.merge(&parts[len(parts)-1-i])
	}
	slices.Sort(samples)
	n := len(samples)
	if h.n != uint64(n) || time.Duration(h.min) != samples[0] || time.Duration(h.max) != samples[n-1] || h.mean() != sum/time.Duration(n) {
		t.Errorf("n %d min %d max %d mean %d", h.n, h.min, h.max, h.mean())
	}
	for _, p := range []float64{0.1, 1, 25, 50, 90, 95, 99, 99.9, 99.99, 100} {
		exact := samples[int(math.Ceil(p*float64(n)/100-1e-6))-1]
		got := h.percentile(p)
		if got < exact || float64(got-exact) > float64(exact)/subBuckets {
			t.Errorf("p%v: got %d, exact %d", p, got, exact)
		}
	}
}
