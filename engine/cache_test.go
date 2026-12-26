package engine

import (
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// checkCache verifies the bookkeeping of the cache of an idle database.
func checkCache(t testing.TB, db *DB) {
	t.Helper()
	c := db.cache
	c.mu.Lock()
	defer c.mu.Unlock()
	size, blocks := int64(0), map[*cachedBlock]bool{}
	for i, b := range c.ring {
		if b.pos != i || b.slot.block.Load() != b || blocks[b] {
			t.Fatalf("block %d of %d is not where it should be", i, len(c.ring))
		}
		blocks[b] = true
		size += b.size()
	}
	if size != c.size || size > max(0, c.limit) {
		t.Fatalf("the cache counts %d bytes, holds %d, limit %d", c.size, size, c.limit)
	}
	for _, tab := range db.state.Load().tables.tables {
		for i := range tab.slots {
			if b := tab.slots[i].block.Load(); b != nil {
				if !blocks[b] {
					t.Fatalf("table %d has a block that is not in the cache", tab.num)
				}
				delete(blocks, b)
			}
		}
	}
	if len(blocks) > 0 {
		t.Fatalf("%d blocks belong to no table", len(blocks))
	}
}

func fillTables(t testing.TB, db *DB, keys int) {
	t.Helper()
	for i := range keys {
		must(t, db.Put(fmt.Sprintf("key%06d", i), []byte(fmt.Sprintf("%0100d", i)), 0))
	}
	must(t, db.Compact(bg))
}

func readKey(t testing.TB, db *DB, i int) {
	t.Helper()
	wantGet(t, db, fmt.Sprintf("key%06d", i), fmt.Sprintf("%0100d", i))
}

func TestCacheSavesReads(t *testing.T) {
	ffs := vfs.NewFaultFS(vfs.OS())
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, FS: ffs})
	fillTables(t, db, 1000)
	for i := range 1000 {
		readKey(t, db, i)
	}
	s := db.Stats()
	blocks := uint64(len(db.state.Load().tables.tables[0].index))
	if s.BlockReads != blocks || s.CacheBytes < 100*1000 {
		t.Fatalf("%d reads for %d blocks, %d bytes in memory", s.BlockReads, blocks, s.CacheBytes)
	}
	ffs.Add(vfs.FaultRule{Op: vfs.OpRead})
	for i := range 1000 {
		readKey(t, db, i)
	}
	for _, missing := range []string{"a", "key000500x", "z"} {
		if got := show(db, missing); got != "(none)" {
			t.Errorf("%s: %s", missing, got)
		}
	}
	if n, err := db.Count(""); err != nil || n != 1000 {
		t.Errorf("a scan did not use the cache: %d, %v", n, err)
	}
	checkCache(t, db)
}

func TestCacheIsBounded(t *testing.T) {
	for _, limit := range []int64{-1, 1, 200 << 10} {
		db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, CacheBytes: limit})
		fillTables(t, db, 10000)
		for range 20000 {
			readKey(t, db, rand.IntN(10000))
		}
		checkCache(t, db)
		if s := db.Stats(); (s.CacheBytes > 0) != (limit > 1) {
			t.Errorf("limit %d: %d bytes", limit, s.CacheBytes)
		}
	}
}

// Reading everything once must not push out what is read all the time.
func TestCacheKeepsWhatIsUsed(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, CacheBytes: 200 << 10})
	fillTables(t, db, 20000)
	hot := func() (reads uint64) {
		before := db.Stats().BlockReads
		for i := range 200 {
			readKey(t, db, i)
		}
		return db.Stats().BlockReads - before
	}
	hot()
	hot()
	if n := hot(); n > 0 {
		t.Fatalf("%d reads although it fits", n)
	}
	for i := 1000; i < 20000; i++ {
		readKey(t, db, i)
		if i%1000 == 0 {
			hot()
		}
	}
	if n := hot(); n > 0 {
		t.Errorf("%d reads after everything else was read once", n)
	}
	// What is used now does get in.
	for range 5 {
		for i := range 500 {
			readKey(t, db, 10000+i)
		}
	}
	before := db.Stats().BlockReads
	for i := range 500 {
		readKey(t, db, 10000+i)
	}
	if n := db.Stats().BlockReads - before; n > 0 {
		t.Errorf("%d reads of what is used now", n)
	}
	checkCache(t, db)
}

func TestCacheForgetsReplacedTables(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	fillTables(t, db, 1000)
	for i := range 1000 {
		readKey(t, db, i)
	}
	snap, err := db.snapshot()
	must(t, err)
	mustPut(t, db, "more", "v")
	must(t, db.Compact(bg))
	if db.Stats().CacheBytes == 0 {
		t.Error("blocks went although a reader has the table")
	}
	snap.release()
	if n := db.Stats().CacheBytes; n != 0 {
		t.Errorf("%d bytes of tables that are gone", n)
	}
	readKey(t, db, 1)
	checkCache(t, db)
}

func TestDamagedBlocksAreNotCached(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	fillTables(t, db, 1000)
	name := tableName(db.opts.Dir, db.state.Load().tables.tables[0].num)
	raw := readFile(t, vfs.OS(), name)
	raw[100] ^= 1
	writeFile(t, vfs.OS(), name, raw)
	for range 3 {
		_, err := db.Get("key000001")
		wantErr(t, err, ErrCorrupt)
	}
	readKey(t, db, 999)
	checkCache(t, db)
}

// Lookups with a cache much too small, while tables come and go.
func TestCacheUnderLoad(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, CacheBytes: 60 << 10, MemtableBytes: 100 << 10})
	const keys = 2000
	fillTables(t, db, keys)
	var stop atomic.Bool
	var readers, writer group
	for range 6 {
		readers.run(func() {
			for range 5000 {
				i := rand.IntN(keys)
				e, err := db.View(fmt.Sprintf("key%06d", i))
				if err != nil || string(e.Value) != fmt.Sprintf("%0100d", i) {
					t.Errorf("key %d: %.20q, %v", i, e.Value, err)
					return
				}
			}
		})
	}
	writer.run(func() {
		for i := 0; !stop.Load(); i++ {
			if err := db.Put(fmt.Sprintf("key%06d", i%keys), []byte(fmt.Sprintf("%0100d", i%keys)), 0); err != nil {
				t.Error(err)
				return
			}
			if i%500 == 0 {
				db.Compact(bg)
			}
		}
	})
	readers.Wait()
	stop.Store(true)
	writer.Wait()
	must(t, db.Compact(bg))
	checkCache(t, db)
}
