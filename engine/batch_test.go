package engine

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), MaxValueSize: 100})
	mustPut(t, db, "flushed", "1")
	must(t, db.Flush(bg))
	two := []byte("2")
	ops := []Op{
		{Kind: OpGet, Key: "a"},
		{Kind: OpSet, Key: "a", Value: []byte("1")},
		{Kind: OpGet, Key: "a"},
		{Kind: OpIncr, Key: "a", Delta: 1},
		{Kind: OpSet, Key: "a", Value: []byte("x"), Set: SetOptions{IfEqual: &two}, ReturnOld: true},
		{Kind: OpIncr, Key: "a", Delta: 1},
		{Kind: OpSet, Key: "", Value: []byte("x")},
		{Kind: OpSet, Key: "big", Value: make([]byte, 101)},
		{Kind: 99, Key: "a"},
		{},
		{Kind: OpSet, Key: "a", Value: []byte("y"), Set: SetOptions{NX: true}, ReturnOld: true},
		{Kind: OpPutAll, Pairs: []KeyValue{{"b", []byte("1")}, {"c", []byte("1")}}},
		{Kind: OpDelete, Keys: []string{"b", "nope", "flushed"}},
		{Kind: OpGet, Key: "flushed"},
		{Kind: OpDeleteIfEqual, Key: "c", Value: []byte("1")},
	}
	before := db.Stats()
	if n := db.Run(ops); n != len(ops) {
		t.Fatalf("Run did %d of %d", n, len(ops))
	}
	if after := db.Stats(); after.WALSyncs != before.WALSyncs+1 {
		t.Errorf("%d syncs", after.WALSyncs-before.WALSyncs)
	}
	var got []string
	for _, o := range ops {
		err := "ok"
		if o.Err != nil {
			err, _, _ = strings.Cut(strings.TrimPrefix(o.Err.Error(), "sider: "), ":")
		}
		got = append(got, fmt.Sprintf("%s=%s %v %d %s", o.Entry.Key, o.Entry.Value, o.OK, o.N, err))
	}
	want := []string{
		"= false 0 " + strings.TrimPrefix(ErrNotFound.Error(), "sider: "),
		"= true 0 ok",
		"a=1 false 0 ok",
		"= false 2 ok",
		"a=2 true 0 ok",
		"= false 0 " + strings.TrimPrefix(ErrNotInteger.Error(), "sider: "),
		"= false 0 " + strings.TrimPrefix(ErrEmptyKey.Error(), "sider: "),
		"= false 0 " + strings.TrimPrefix(ErrValueTooLarge.Error(), "sider: "),
		"= false 0 unknown kind of operation",
		"= false 0 unknown kind of operation",
		"a=x false 0 ok",
		"= false 0 ok",
		"= false 2 ok",
		"= false 0 " + strings.TrimPrefix(ErrNotFound.Error(), "sider: "),
		"= true 0 ok",
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("operation %d: got %q, want %q", i, got[i], want[i])
		}
	}
	wantDump(t, db, map[string]string{"a": "x"})
	wantDump(t, reopen(t, db), map[string]string{"a": "x"})

	if n := db.Run(nil); n != 0 {
		t.Errorf("Run(nil) = %d", n)
	}
}

func TestRunOnAClosedDatabase(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	mustPut(t, db, "k", "v")
	must(t, db.Close())
	ops := []Op{{Kind: OpGet, Key: "k"}, {Kind: OpSet, Key: "k"}}
	if n := db.Run(ops); n != 2 {
		t.Fatalf("Run did %d of 2", n)
	}
	for _, o := range ops {
		wantErr(t, o.Err, ErrClosed)
	}
}

// What is read has to be held in memory until Run returns, so it returns early
// when that becomes much. Every operation is still done once, in order.
func TestRunReturnsEarlyWhenReadingALot(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	big := bytes.Repeat([]byte("x"), 1<<20)
	must(t, db.Put("big", big, 0))
	var ops []Op
	for range 20 {
		ops = append(ops, Op{Kind: OpGet, Key: "big"}, Op{Kind: OpIncr, Key: "n", Delta: 1})
	}
	rounds := 0
	for done := 0; done < len(ops); rounds++ {
		n := db.Run(ops[done:])
		if n < 1 || n > 12 {
			t.Fatalf("Run did %d operations", n)
		}
		done += n
	}
	if rounds < 4 {
		t.Errorf("%d rounds", rounds)
	}
	for i := 0; i < len(ops); i += 2 {
		if ops[i].Err != nil || !bytes.Equal(ops[i].Entry.Value, big) || ops[i+1].N != int64(i/2+1) {
			t.Fatalf("operation %d: %v, %d bytes, then N = %d", i, ops[i].Err, len(ops[i].Entry.Value), ops[i+1].N)
		}
	}
}

// Results belong to the caller, and what the caller passed is not referred to
// any more.
func TestRunSharesNoMemory(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	value := []byte("before")
	ops := []Op{
		{Kind: OpSet, Key: "a", Value: value},
		{Kind: OpGet, Key: "a"},
		{Kind: OpSet, Key: "a", Value: value, ReturnOld: true},
	}
	db.Run(ops)
	copy(value, "XXXXXX")
	for _, i := range []int{1, 2} {
		if got := string(ops[i].Entry.Value); got != "before" {
			t.Errorf("operation %d: got %q", i, got)
		}
		copy(ops[i].Entry.Value, "YYYYYY")
	}
	wantGet(t, db, "a", "before")
}

// A request that spans many operations must not starve or overtake others.
func TestRunWithOtherWriters(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 64 << 10})
	const callers, rounds, each = 8, 30, 50
	var wg group
	for range callers {
		wg.run(func() {
			for range rounds {
				ops := make([]Op, each)
				for i := range ops {
					ops[i] = Op{Kind: OpIncr, Key: "n", Delta: 1}
				}
				if n := db.Run(ops); n != each {
					t.Errorf("Run did %d of %d", n, each)
				}
				for i := range ops {
					// Nobody else's increments come in between.
					if ops[i].Err != nil || ops[i].N != ops[0].N+int64(i) {
						t.Errorf("operation %d: %d after %d, %v", i, ops[i].N, ops[0].N, ops[i].Err)
						return
					}
				}
				if _, err := db.IncrBy("n", 1); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	wantGet(t, db, "n", fmt.Sprint(callers*rounds*(each+1)))
}

// View returns what is in memory, which must therefore never change.
func TestViewIsStable(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	mustPut(t, db, "k", "first")
	inMemtable, err := db.View("k")
	must(t, err)
	must(t, db.Flush(bg))
	inTable, err := db.View("k")
	must(t, err)
	if inMemtable.Tier != "memtable" || inTable.Tier != "sstable" {
		t.Fatalf("tiers %q and %q", inMemtable.Tier, inTable.Tier)
	}
	copied, err := db.Get("k")
	must(t, err)
	copy(copied.Value, "XXXXX")
	mustPut(t, db, "k", "second")
	must(t, db.Compact(bg))
	for i := range 1000 {
		mustPut(t, db, fmt.Sprint(i), "other")
	}
	must(t, db.Compact(bg))
	if string(inMemtable.Value) != "first" || string(inTable.Value) != "first" {
		t.Errorf("got %q and %q", inMemtable.Value, inTable.Value)
	}
	if _, err := db.View("nope"); !errors.Is(err, ErrNotFound) {
		t.Errorf("View of a missing key: %v", err)
	}
}
