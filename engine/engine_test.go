package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

var bg = context.Background()

func TestValidation(t *testing.T) {
	if _, err := Open(Options{}); err == nil {
		t.Error("Open without Dir succeeded")
	}
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MaxKeySize: 4, MaxValueSize: 5})
	wantErr(t, db.Put("", nil, 0), ErrEmptyKey)
	wantErr(t, db.Put("12345", nil, 0), ErrKeyTooLarge)
	wantErr(t, db.Put("1234", []byte("123456"), 0), ErrValueTooLarge)
	must(t, db.Put("1234", []byte("12345"), 0))
	_, err := db.IncrBy("", 1)
	wantErr(t, err, ErrEmptyKey)
	if _, err := db.Set("k", nil, SetOptions{NX: true, XX: true}); err == nil {
		t.Error("NX with XX accepted")
	}
	wantGet(t, db, "", "(none)")
	if n, err := db.Delete(); n != 0 || err != nil {
		t.Errorf("Delete() = %d, %v", n, err)
	}
}

// Every operation must behave the same whether the data is in the memtable, in
// a table, or both.
func TestOperations(t *testing.T) {
	places := map[string]func(t *testing.T, db *DB){
		"memtable": func(*testing.T, *DB) {},
		"table":    func(t *testing.T, db *DB) { must(t, db.Flush(bg)) },
		"compacted": func(t *testing.T, db *DB) {
			must(t, db.Compact(bg))
		},
	}
	for name, settle := range places {
		t.Run(name, func(t *testing.T) {
			clock := newTestClock()
			db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, Now: clock.Now})
			set := func(key, value string, opts SetOptions, want bool) {
				t.Helper()
				if ok, err := db.Set(key, []byte(value), opts); ok != want || err != nil {
					t.Fatalf("Set(%q, %q, %+v) = %v, %v; want %v", key, value, opts, ok, err, want)
				}
				settle(t, db)
			}
			expiry := func(key string, want time.Duration) {
				t.Helper()
				e, err := db.Get(key)
				must(t, err)
				if want == 0 && !e.ExpiresAt.IsZero() || want != 0 && !e.ExpiresAt.Equal(clock.Now().Add(want)) {
					t.Fatalf("%q expires at %v, want in %v", key, e.ExpiresAt, want)
				}
			}
			val := func(s string) *[]byte { b := []byte(s); return &b }

			set("k", "1", SetOptions{XX: true}, false)
			set("k", "1", SetOptions{IfEqual: val("")}, false)
			wantGet(t, db, "k", "(none)")
			set("k", "1", SetOptions{NX: true, TTL: time.Minute}, true)
			set("k", "2", SetOptions{NX: true}, false)
			wantGet(t, db, "k", "1")
			expiry("k", time.Minute)
			set("k", "2", SetOptions{XX: true, KeepTTL: true}, true)
			expiry("k", time.Minute)
			set("k", "3", SetOptions{IfEqual: val("1")}, false)
			set("k", "3", SetOptions{IfEqual: val("2")}, true)
			wantGet(t, db, "k", "3")
			expiry("k", 0)

			if ok, err := db.DeleteIfEqual("k", []byte("x")); ok || err != nil {
				t.Fatalf("DeleteIfEqual = %v, %v", ok, err)
			}
			if ok, err := db.DeleteIfEqual("k", []byte("3")); !ok || err != nil {
				t.Fatalf("DeleteIfEqual = %v, %v", ok, err)
			}
			settle(t, db)
			wantGet(t, db, "k", "(none)")

			// An expired key is absent for every operation, even over an older
			// live version.
			resurrect := func() {
				mustPut(t, db, "x", "7")
				settle(t, db)
				must(t, db.Put("x", []byte("8"), time.Second))
				settle(t, db)
				clock.advance(time.Second)
				settle(t, db)
			}
			resurrect()
			wantDump(t, db, map[string]string{})
			wantGet(t, db, "x", "(none)")
			if n, err := db.Delete("x"); n != 0 || err != nil {
				t.Fatalf("Delete of expired = %d, %v", n, err)
			}
			if ok, err := db.DeleteIfEqual("x", []byte("8")); ok || err != nil {
				t.Fatalf("DeleteIfEqual of expired = %v, %v", ok, err)
			}
			if ok, err := db.Expire("x", clock.Now().Add(time.Hour)); ok || err != nil {
				t.Fatalf("Expire of expired = %v, %v", ok, err)
			}
			if ok, err := db.Persist("x"); ok || err != nil {
				t.Fatalf("Persist of expired = %v, %v", ok, err)
			}
			if n, err := db.ClearPrefix("x"); n != 0 || err != nil {
				t.Fatalf("ClearPrefix of expired = %d, %v", n, err)
			}
			set("x", "9", SetOptions{XX: true}, false)
			set("x", "9", SetOptions{IfEqual: val("8")}, false)
			set("x", "9", SetOptions{NX: true, KeepTTL: true}, true)
			expiry("x", 0)
			resurrect()
			if n, err := db.IncrBy("x", 5); n != 5 || err != nil {
				t.Fatalf("IncrBy of expired = %d, %v", n, err)
			}
			expiry("x", 0)

			// Expire and Persist keep the value.
			if ok, err := db.Persist("x"); ok || err != nil {
				t.Fatalf("Persist without expiry = %v, %v", ok, err)
			}
			if ok, err := db.Expire("x", clock.Now().Add(time.Hour)); !ok || err != nil {
				t.Fatalf("Expire = %v, %v", ok, err)
			}
			settle(t, db)
			wantGet(t, db, "x", "5")
			expiry("x", time.Hour)
			if n, err := db.IncrBy("x", -7); n != -2 || err != nil {
				t.Fatalf("IncrBy = %d, %v", n, err)
			}
			settle(t, db)
			wantGet(t, db, "x", "-2")
			expiry("x", time.Hour)
			if ok, err := db.Persist("x"); !ok || err != nil {
				t.Fatalf("Persist = %v, %v", ok, err)
			}
			settle(t, db)
			expiry("x", 0)
			if ok, err := db.Expire("x", clock.Now()); !ok || err != nil {
				t.Fatalf("Expire now = %v, %v", ok, err)
			}
			settle(t, db)
			wantGet(t, db, "x", "(none)")
			if ok, err := db.Expire("x", clock.Now().Add(time.Hour)); ok || err != nil {
				t.Fatalf("Expire of absent = %v, %v", ok, err)
			}

			// Delete counts distinct live keys.
			mustPut(t, db, "a", "")
			mustPut(t, db, "b", "")
			settle(t, db)
			if n, err := db.Delete("a", "nope", "b", "a", ""); n != 2 || err != nil {
				t.Fatalf("Delete = %d, %v", n, err)
			}
			settle(t, db)
			wantDump(t, db, map[string]string{})
			must(t, db.Put("neg", []byte("v"), -time.Second))
			wantGet(t, db, "neg", "(none)")
		})
	}
}

func TestIncrByRange(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	mustPut(t, db, "max", strconv.Itoa(math.MaxInt64-1))
	if n, err := db.IncrBy("max", 1); n != math.MaxInt64 || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}
	_, err := db.IncrBy("max", 1)
	wantErr(t, err, ErrOverflow)
	mustPut(t, db, "min", strconv.Itoa(math.MinInt64))
	_, err = db.IncrBy("min", math.MinInt64)
	wantErr(t, err, ErrOverflow)
	for _, bad := range []string{"", "x", "1.0", " 1", "01", "-0", "+1", "9223372036854775808"} {
		mustPut(t, db, "bad", bad)
		_, err := db.IncrBy("bad", 1)
		wantErr(t, err, ErrNotInteger)
		wantGet(t, db, "bad", bad)
	}
	wantGet(t, db, "max", strconv.Itoa(math.MaxInt64))
}

func TestExtremeExpiries(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	must(t, db.Put("a", []byte("v"), math.MaxInt64))
	wantGet(t, db, "a", "v")
	for _, at := range []time.Time{time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC), time.Unix(math.MaxInt64, 0)} {
		if ok, err := db.Expire("a", at); !ok || err != nil {
			t.Fatalf("Expire(%v) = %v, %v", at, ok, err)
		}
		wantGet(t, db, "a", "v")
	}
	if ok, err := db.Expire("a", time.Time{}); !ok || err != nil {
		t.Fatalf("Expire(zero) = %v, %v", ok, err)
	}
	wantGet(t, db, "a", "(none)")
}

func TestCallerOwnsItsSlices(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	in := []byte("value")
	must(t, db.Put("k", in, 0))
	copy(in, "XXXXX")
	for range 2 {
		e, err := db.Get("k")
		must(t, err)
		if string(e.Value) != "value" {
			t.Fatalf("got %q", e.Value)
		}
		copy(e.Value, "YYYYY")
		entries, _, err := db.Scan(ScanOptions{})
		must(t, err)
		copy(entries[0].Value, "ZZZZZ")
		wantGet(t, db, "k", "value")
		must(t, db.Flush(bg))
	}
}

func TestScan(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever})
	keys := []string{"a", "a\x00", "a\x00b", "a\xff", "a\xff\xff", "a\xff\xffz", "b", "\x00", "\xff", "\xff\xff", "\xff\xffa"}
	for i, k := range keys {
		must(t, db.Put(k, []byte{0, byte(i), '\n', 0xff}[:i%5], 0))
		if i == 5 {
			must(t, db.Flush(bg))
		}
	}
	mustPut(t, db, "a", "newer")
	slices.Sort(keys)
	for _, prefix := range []string{"", "a", "a\x00", "a\xff", "a\xff\xff", "\xff", "\xff\xff", "\xff\xff\xff", "c"} {
		var want []string
		for _, k := range keys {
			if strings.HasPrefix(k, prefix) {
				want = append(want, k)
			}
		}
		if n, err := db.Count(prefix); n != len(want) || err != nil {
			t.Errorf("Count(%q) = %d, %v; want %d", prefix, n, err, len(want))
		}
		for limit := 0; limit <= len(want)+1; limit++ {
			var got []string
			opts := ScanOptions{Prefix: prefix, Limit: limit, KeysOnly: limit%2 == 1}
			for pages := 1; ; pages++ {
				entries, next, err := db.Scan(opts)
				must(t, err)
				if limit > 0 && len(entries) > limit {
					t.Fatalf("%d entries, limit %d", len(entries), limit)
				}
				for _, e := range entries {
					got = append(got, e.Key)
					if (e.Value == nil) != opts.KeysOnly {
						t.Fatalf("KeysOnly %v but value %v", opts.KeysOnly, e.Value)
					}
				}
				if next == "" {
					if limit > 0 && pages != max(1, (len(want)+limit-1)/limit) {
						t.Errorf("prefix %q limit %d took %d pages", prefix, limit, pages)
					}
					break
				}
				opts.After = next
			}
			if !slices.Equal(got, want) {
				t.Errorf("prefix %q limit %d: got %q, want %q", prefix, limit, got, want)
			}
		}
	}
	// A cursor need not exist, nor have the prefix.
	for after, want := range map[string]string{"": "a", "\x01": "a", "a\x00a": "a\x00b", "a\xff\xffz": "", "zzz": ""} {
		entries, _, err := db.Scan(ScanOptions{Prefix: "a", After: after, Limit: 1})
		must(t, err)
		got := ""
		if len(entries) > 0 {
			got = entries[0].Key
		}
		if got != want {
			t.Errorf("after %q: got %q, want %q", after, got, want)
		}
	}
	entries, _, err := db.Scan(ScanOptions{Prefix: "a", Limit: 2})
	must(t, err)
	if entries[0].Tier != "memtable" || string(entries[0].Value) != "newer" || entries[1].Tier != "sstable" {
		t.Errorf("got %+v", entries)
	}
}

// Keys that exist throughout must appear exactly once in a paged scan, whatever
// else is being written, flushed and compacted.
func TestScanPagesWithConcurrentWrites(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 16 << 10})
	const stable = 300
	for i := range stable {
		mustPut(t, db, fmt.Sprintf("k%04d", i), "stable")
	}
	stop := make(chan struct{})
	var wg group
	wg.run(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := fmt.Sprintf("k%04d-%d", i%stable, i%3)
			if i%2 == 0 {
				db.Put(key, []byte("noise"), 0)
			} else {
				db.Delete(key)
			}
			db.Put(fmt.Sprintf("k%04d", i%stable), []byte("stable"), 0)
		}
	})
	for range 15 {
		seen := map[string]int{}
		last := ""
		opts := ScanOptions{Prefix: "k", Limit: 7}
		for {
			entries, next, err := db.Scan(opts)
			must(t, err)
			for _, e := range entries {
				if e.Key <= last {
					t.Fatalf("%q after %q", e.Key, last)
				}
				last = e.Key
				if string(e.Value) == "stable" {
					seen[e.Key]++
				}
			}
			if next == "" {
				break
			}
			opts.After = next
		}
		if len(seen) != stable {
			t.Fatalf("scan saw %d of %d stable keys", len(seen), stable)
		}
	}
	close(stop)
	wg.Wait()
}

func TestClearPrefix(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, MemtableBytes: 64 << 10})
	const n = 3*clearChunkKeys + 17 // several records, and more than one memtable
	for i := range n {
		mustPut(t, db, fmt.Sprintf("p:%06d", i), "v")
	}
	mustPut(t, db, "p", "stays")
	mustPut(t, db, "p;", "stays")
	if got, err := db.ClearPrefix("p:"); got != n || err != nil {
		t.Fatalf("ClearPrefix = %d, %v; want %d", got, err, n)
	}
	want := map[string]string{"p": "stays", "p;": "stays"}
	wantDump(t, db, want)
	db = reopen(t, db)
	wantDump(t, db, want)
	if got, err := db.ClearPrefix(""); got != 2 || err != nil {
		t.Fatalf("ClearPrefix(\"\") = %d, %v", got, err)
	}
	wantDump(t, db, map[string]string{})
}

// Random operations against a map, across flushes, compactions, restarts and
// the passage of time.
func TestModel(t *testing.T) {
	type entry struct {
		value   string
		expires int64
	}
	rng := testRand()
	clock := newTestClock()
	db := mustOpen(t, Options{Dir: t.TempDir(), Sync: SyncNever, Now: clock.Now, MemtableBytes: 6 << 10})
	model := map[string]entry{}
	for step := range 12000 {
		now := clock.Now().UnixNano()
		maps.DeleteFunc(model, func(_ string, e entry) bool { return expired(e.expires, now) })
		key := fmt.Sprintf("%c%02d", 'a'+rng.IntN(3), rng.IntN(25))
		value := strconv.Itoa(rng.IntN(50))
		cur, exists := model[key]
		ttl := time.Duration(0)
		if rng.IntN(3) == 0 {
			ttl = time.Duration(1+rng.IntN(200)) * time.Second
		}
		next := entry{value, 0}
		if ttl > 0 {
			next.expires = now + int64(ttl)
		}
		var got, want any
		var err error
		switch op := rng.IntN(100); {
		case op < 35:
			err = db.Put(key, []byte(value), ttl)
			model[key] = next
		case op < 40:
			other := fmt.Sprintf("a%02d", rng.IntN(25))
			err = db.PutAll([]KeyValue{{key, []byte("0")}, {other, []byte("7")}, {key, []byte(value)}})
			model[other] = entry{"7", 0}
			model[key] = entry{value, 0}
		case op < 55:
			opts := SetOptions{TTL: ttl, KeepTTL: rng.IntN(2) == 0}
			ok := true
			switch rng.IntN(4) {
			case 0:
				opts.NX, ok = true, !exists
			case 1:
				opts.XX, ok = true, exists
			case 2:
				expect := []byte(strconv.Itoa(rng.IntN(3)))
				if exists && rng.IntN(2) == 0 {
					expect = []byte(cur.value)
				}
				opts.IfEqual, ok = &expect, exists && cur.value == string(expect)
			}
			if opts.KeepTTL && ttl == 0 && exists {
				next.expires = cur.expires
			}
			if ok {
				model[key] = next
			}
			want = ok
			got, err = db.Set(key, []byte(value), opts)
		case op < 65:
			other := fmt.Sprintf("a%02d", rng.IntN(25))
			n := 0
			for _, k := range []string{key, other} {
				if _, ok := model[k]; ok {
					delete(model, k)
					n++
				}
			}
			want = n
			got, err = db.Delete(key, other)
		case op < 72:
			n, _ := strconv.ParseInt(cur.value, 10, 64)
			model[key] = entry{strconv.FormatInt(n+3, 10), cur.expires}
			want = n + 3
			got, err = db.IncrBy(key, 3)
		case op < 77:
			at := clock.Now().Add(time.Duration(rng.IntN(100)-10) * time.Second)
			if exists {
				cur.expires = at.UnixNano()
				if model[key] = cur; !at.After(clock.Now()) {
					delete(model, key)
				}
			}
			want = exists
			got, err = db.Expire(key, at)
		case op < 80:
			want = exists && cur.expires != 0
			if exists {
				model[key] = entry{cur.value, 0}
			}
			got, err = db.Persist(key)
		case op < 81:
			prefix := key[:2]
			n := 0
			maps.DeleteFunc(model, func(k string, _ entry) bool {
				if strings.HasPrefix(k, prefix) {
					n++
					return true
				}
				return false
			})
			want = n
			got, err = db.ClearPrefix(prefix)
		case op < 97:
			want = "(none)"
			if exists {
				want = cur.value
			}
			got = show(db, key)
		case op < 98:
			clock.advance(time.Duration(rng.IntN(60)) * time.Second)
		default:
			switch rng.IntN(12) {
			case 0:
				err = db.Compact(bg)
			case 1:
				db = reopen(t, db)
			case 2:
				err = db.Flush(bg)
			}
		}
		if err != nil || got != want {
			t.Fatalf("step %d, key %q: got %v, want %v, err %v", step, key, got, want, err)
		}
		if step%500 == 0 {
			now := clock.Now().UnixNano()
			live := map[string]string{}
			for k, e := range model {
				if !expired(e.expires, now) {
					live[k] = e.value
				}
			}
			wantDump(t, db, live)
		}
	}
	s := db.Stats()
	if s.Compactions == 0 && s.Flushes == 0 {
		t.Errorf("the test never exercised tables: %+v", s)
	}
}

func TestLocked(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, Options{Dir: dir})
	_, err := Open(Options{Dir: dir, Logger: quiet})
	wantErr(t, err, ErrLocked)
	mustPut(t, db, "k", "v") // the failed attempt must not have disturbed anything
	db = reopen(t, db)
	wantGet(t, db, "k", "v")
}

func TestClosed(t *testing.T) {
	db := mustOpen(t, Options{Dir: t.TempDir()})
	mustPut(t, db, "k", "v")
	must(t, db.Close())
	must(t, db.Close())
	_, err := db.Get("k")
	wantErr(t, err, ErrClosed)
	wantErr(t, db.Put("k", nil, 0), ErrClosed)
	_, _, err = db.Scan(ScanOptions{})
	wantErr(t, err, ErrClosed)
	_, err = db.Count("")
	wantErr(t, err, ErrClosed)
	wantErr(t, db.Flush(bg), ErrClosed)
	wantErr(t, db.Compact(bg), ErrClosed)
	wantErr(t, db.Checkpoint(bg, filepath.Join(t.TempDir(), "c")), ErrClosed)
	wantErr(t, db.Health(), ErrClosed)
	db.Stats()
}

func TestCheckpoint(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, Options{Dir: filepath.Join(dir, "db"), Sync: SyncNever, MemtableBytes: 32 << 10})
	// Each writer stores i in a and then in b, so in any single moment a is b
	// or b+1.
	stop := make(chan struct{})
	var wg group
	for w := range 4 {
		wg.run(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				value := []byte(strconv.Itoa(i))
				if err := errors.Join(db.Put(fmt.Sprintf("a%d", w), value, 0), db.Put(fmt.Sprintf("b%d", w), value, 0)); err != nil {
					t.Error(err)
					return
				}
				db.Put(fmt.Sprintf("fill%d-%d", w, i%500), bytes.Repeat([]byte("x"), 100), 0)
			}
		})
	}
	var copies []string
	for i := range 4 {
		time.Sleep(20 * time.Millisecond)
		target := filepath.Join(dir, "deep", fmt.Sprint("copy", i))
		must(t, db.Checkpoint(bg, target))
		copies = append(copies, target)
	}
	close(stop)
	wg.Wait()
	must(t, db.Compact(bg)) // deletes the original names of the linked tables
	for i, c := range copies {
		// The WAL may go somewhere else than it was.
		cp := mustOpen(t, Options{Dir: c, WALPath: filepath.Join(dir, fmt.Sprint("wal", i)), Sync: SyncNever})
		for w := range 4 {
			a, errA := strconv.Atoi(show(cp, fmt.Sprintf("a%d", w)))
			b, errB := strconv.Atoi(show(cp, fmt.Sprintf("b%d", w)))
			if errA != nil || errB != nil || (a != b && a != b+1) {
				t.Errorf("copy %d writer %d: a=%d b=%d (%v, %v)", i, w, a, b, errA, errB)
			}
		}
		before := dump(t, cp)
		mustPut(t, cp, "only-here", "1")
		before["only-here"] = "1"
		cp = reopen(t, cp)
		wantDump(t, cp, before)
		wantGet(t, db, "only-here", "(none)")
	}
	if err := db.Checkpoint(bg, copies[0]); err == nil {
		t.Error("Checkpoint into a non-empty directory succeeded")
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	wantErr(t, db.Checkpoint(ctx, filepath.Join(dir, "cancelled")), context.Canceled)
}

func TestCheckpointCopiesWhenItCannotLink(t *testing.T) {
	db, ffs := faulty(t, Options{Sync: SyncNever})
	want := map[string]string{}
	for i := range 3 {
		for j := range 100 {
			k, v := fill(i*50 + j)
			mustPut(t, db, k, v)
			want[k] = v
		}
		must(t, db.Flush(bg))
	}
	link := ffs.Add(vfs.FaultRule{Op: vfs.OpLink, Err: syscall.EXDEV})
	target := filepath.Join(t.TempDir(), "copy")
	must(t, db.Checkpoint(bg, target))
	if link.Fired() == 0 || len(glob(t, target, "*")) != db.Stats().Tables+1 {
		t.Errorf("%d links refused, files %v", link.Fired(), glob(t, target, "*"))
	}
	wantDump(t, mustOpen(t, Options{Dir: target}), want)

	// A failed checkpoint leaves nothing behind, so it can be retried in place.
	target = filepath.Join(t.TempDir(), "copy")
	fault := ffs.Add(vfs.FaultRule{Op: vfs.OpWrite, Path: "*.sst.tmp", Nth: 2})
	if err := db.Checkpoint(bg, target); err == nil {
		t.Fatal("Checkpoint succeeded")
	}
	fault.Disable()
	must(t, db.Checkpoint(bg, target))
	wantDump(t, mustOpen(t, Options{Dir: target}), want)
}
