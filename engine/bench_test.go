package engine

import (
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"
)

func benchPut(b *testing.B, mode SyncMode, goroutines int) {
	db := mustOpen(b, Options{Dir: b.TempDir(), Sync: mode})
	value := make([]byte, 100)
	var next atomic.Int64
	var wg group
	b.ReportAllocs()
	b.ResetTimer()
	for range goroutines {
		wg.run(func() {
			for {
				i := next.Add(1)
				if i > int64(b.N) {
					return
				}
				if err := db.Put(fmt.Sprintf("key%09d", i*7919%1_000_003), value, 0); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	s := db.Stats()
	if s.WALSyncs > 0 {
		b.ReportMetric(float64(s.Writes)/float64(s.WALSyncs), "writes/sync")
	}
}

func BenchmarkPut(b *testing.B) {
	for name, mode := range map[string]SyncMode{"SyncAlways": SyncAlways, "SyncInterval": SyncInterval} {
		for _, n := range []int{1, 16, 128} {
			b.Run(fmt.Sprintf("%s/%d", name, n), func(b *testing.B) { benchPut(b, mode, n) })
		}
	}
}

func BenchmarkGet(b *testing.B) {
	const keys = 50000
	names := make([]string, keys)
	missing := make([]string, keys)
	for i := range names {
		names[i] = fmt.Sprintf("key%09d", i)
		missing[i] = fmt.Sprintf("key%09dx", i)
	}
	run := func(name string, flush bool, lookup []string, cache int64) {
		b.Run(name, func(b *testing.B) {
			db := mustOpen(b, Options{Dir: b.TempDir(), Sync: SyncNever, MemtableBytes: 64 << 20, CacheBytes: cache})
			for _, k := range names {
				if err := db.Put(k, make([]byte, 100), 0); err != nil {
					b.Fatal(err)
				}
			}
			if flush {
				if err := db.Compact(bg); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := db.Get(lookup[rand.IntN(keys)]); err != nil && err != ErrNotFound {
						b.Error(err)
					}
				}
			})
		})
	}
	run("memtable", false, names, 0)
	run("table", true, names, 0)
	run("table-uncached", true, names, -1)
	run("table-small-cache", true, names, 1<<20)
	run("missing", true, missing, 0)
}

func BenchmarkScan100(b *testing.B) {
	db := mustOpen(b, Options{Dir: b.TempDir(), Sync: SyncNever})
	for i := range 20000 {
		if err := db.Put(fmt.Sprintf("key%09d", i), make([]byte, 100), 0); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(bg); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for i := range b.N {
		if _, _, err := db.Scan(ScanOptions{After: fmt.Sprintf("key%09d", i*37%19000), Limit: 100}); err != nil {
			b.Fatal(err)
		}
	}
}
