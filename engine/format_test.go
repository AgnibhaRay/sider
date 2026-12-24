package engine

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

func collectSegment(raw []byte) (ops []op, valid int64, err error) {
	valid, err = readSegment(bytes.NewReader(raw), int64(len(raw)), func(_ uint64, o []op) error {
		for _, o := range o {
			o.value = bytes.Clone(o.value)
			ops = append(ops, o)
		}
		return nil
	})
	return ops, valid, err
}

func sampleRecords() (raw []byte, ends []int64, ops []op) {
	raw = walHeader(7)
	seq := uint64(1)
	for _, rec := range [][]op{
		{{key: "a", value: []byte("1")}},
		{{key: "b\x00\xff", value: []byte{}, expires: 42}, {key: "a", tombstone: true}},
		{{key: strings.Repeat("k", 300), value: bytes.Repeat([]byte{0}, 5000)}},
	} {
		raw = appendRecord(raw, seq, rec)
		seq += uint64(len(rec))
		ends = append(ends, int64(len(raw)))
		ops = append(ops, rec...)
	}
	return raw, ends, ops
}

func TestWALRoundTrip(t *testing.T) {
	raw, _, want := sampleRecords()
	got, valid, err := collectSegment(raw)
	if err != nil || valid != int64(len(raw)) || len(got) != len(want) {
		t.Fatalf("valid %d of %d, %d ops, %v", valid, len(raw), len(got), err)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.key != w.key || !bytes.Equal(g.value, w.value) || g.expires != w.expires || g.tombstone != w.tombstone {
			t.Errorf("op %d: got %+v, want %+v", i, g, w)
		}
	}
}

// Whatever the damage, reading must stop exactly at the last whole record
// before it.
func TestWALTruncatedOrFlipped(t *testing.T) {
	raw, ends, _ := sampleRecords()
	lastBefore := func(offset int64) int64 {
		valid := walHeaderSize
		for _, end := range ends {
			if end <= offset {
				valid = end
			}
		}
		if offset < walHeaderSize {
			valid = 0
		}
		return valid
	}
	for n := range raw {
		if _, valid, err := collectSegment(raw[:n]); err != nil || valid != lastBefore(int64(n)) {
			t.Fatalf("truncated to %d: valid %d, %v; want %d", n, valid, err, lastBefore(int64(n)))
		}
		flipped := bytes.Clone(raw)
		flipped[n] ^= 0x10
		if _, valid, err := collectSegment(flipped); err != nil || valid != lastBefore(int64(n)) {
			t.Fatalf("bit flipped at %d: valid %d, %v; want %d", n, valid, err, lastBefore(int64(n)))
		}
	}
}

func TestWALHugeLengthsAreNotAllocated(t *testing.T) {
	// A record whose length field says 4 GiB.
	raw := append(walHeader(7), 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff)
	raw = append(raw, make([]byte, 100)...)
	// A record with a good CRC whose operation count and lengths are absurd.
	payload := le.AppendUint64(nil, 1)
	payload = le.AppendUint32(payload, 1<<31)
	payload = append(payload, bytes.Repeat([]byte{0xff}, 40)...)
	rec := le.AppendUint32(make([]byte, 4), uint32(len(payload)))
	rec = append(rec, payload...)
	le.PutUint32(rec, crc32.Checksum(rec[4:], castagnoli))
	for _, raw := range [][]byte{raw, append(walHeader(7), rec...)} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if ops, valid, err := collectSegment(raw); err != nil || valid != walHeaderSize || len(ops) != 0 {
			t.Errorf("valid %d, %d ops, %v", valid, len(ops), err)
		}
		runtime.ReadMemStats(&after)
		if n := after.TotalAlloc - before.TotalAlloc; n > 2<<20 {
			t.Errorf("allocated %d bytes for a %d-byte segment", n, len(raw))
		}
	}
}

func FuzzWAL(f *testing.F) {
	raw, _, _ := sampleRecords()
	f.Add(raw)
	f.Add(raw[:len(raw)-7])
	f.Add(walHeader(7))
	f.Fuzz(func(t *testing.T, raw []byte) {
		ops, valid, err := collectSegment(raw)
		if err != nil {
			t.Fatal(err)
		}
		if valid > int64(len(raw)) {
			t.Fatalf("valid %d of %d", valid, len(raw))
		}
		if valid == 0 {
			return
		}
		again, validAgain, err := collectSegment(raw[:valid])
		if err != nil || validAgain != valid || len(again) != len(ops) {
			t.Fatalf("valid prefix reads as %d ops, valid %d of %d, %v", len(again), validAgain, valid, err)
		}
	})
}

// The payload decoder is only reachable in FuzzWAL past a CRC, so it gets its
// own target.
func FuzzPayload(f *testing.F) {
	raw, _, _ := sampleRecords()
	f.Add(raw[walHeaderSize+recordHeaderSize:][:40])
	f.Add(appendRecord(nil, 7, []op{{key: "k", value: []byte("v")}, {key: "l", tombstone: true}})[recordHeaderSize:])
	f.Fuzz(func(t *testing.T, payload []byte) {
		seq, ops, err := decodePayload(payload, nil)
		if err != nil {
			return
		}
		if got := appendRecord(nil, seq, ops)[recordHeaderSize:]; !bytes.Equal(got, payload) {
			t.Fatalf("re-encoding %x gave %x", payload, got)
		}
	})
}

func encodeTable(t testing.TB, records []record) []byte {
	t.Helper()
	name := filepath.Join(t.TempDir(), "t")
	f, err := vfs.OS().OpenFile(name, os.O_CREATE|os.O_WRONLY, 0o600)
	must(t, err)
	defer f.Close()
	w := newTableWriter(f, uint64(len(records)))
	for i := range records {
		must(t, w.add(&records[i]))
	}
	size, err := w.finish()
	must(t, err)
	raw, err := os.ReadFile(name)
	must(t, err)
	if int64(len(raw)) != size {
		t.Fatalf("finish says %d bytes, file has %d", size, len(raw))
	}
	return raw
}

func sampleTable() []record {
	var records []record
	for i := range 400 {
		r := record{key: fmt.Appendf(nil, "key%05d", i*2), value: bytes.Repeat([]byte{byte(i)}, i)}
		switch i % 5 {
		case 1:
			r.expires = int64(i + 1)
		case 2:
			r.value, r.tombstone = nil, true
		}
		records = append(records, r)
	}
	return append(records, record{key: []byte("zz"), value: make([]byte, 3*blockSize)}, record{key: []byte("zzz"), value: []byte{}})
}

func TestTableRoundTrip(t *testing.T) {
	want := sampleTable()
	tab, err := openTable(newMemFile(encodeTable(t, want)), 1)
	must(t, err)
	if len(tab.index) < 5 || tab.entries != uint64(len(want)) || tab.volatile != 160 {
		t.Fatalf("%d blocks, %d entries, %d volatile", len(tab.index), tab.entries, tab.volatile)
	}
	it := tab.iter("")
	for _, w := range want {
		if !it.valid() {
			t.Fatalf("iterator ended before %q: %v", w.key, it.err())
		}
		g := it.entry()
		same := func(g *record) bool {
			return bytes.Equal(g.value, w.value) && g.expires == w.expires && g.tombstone == w.tombstone
		}
		if !bytes.Equal(g.key, w.key) || !same(g) {
			t.Fatalf("iterator at %q, want %q", g.key, w.key)
		}
		got, found, err := tab.get(string(w.key), true)
		if err != nil || !found || !same(&got) || !tab.filter.mayContain(bloomHash(w.key)) {
			t.Fatalf("get(%q): found %v, err %v", w.key, found, err)
		}
		it.next()
	}
	if it.valid() || it.err() != nil {
		t.Fatalf("iterator did not end: %v", it.err())
	}
	for _, missing := range []string{"", "a", "key00001", "key00797", "key1", "zy", "zzzz"} {
		if _, found, err := tab.get(missing, true); found || err != nil {
			t.Errorf("get(%q): found %v, err %v", missing, found, err)
		}
	}
	for start, want := range map[string]string{"": "key00000", "key00001": "key00002", "key00002": "key00002", "key9": "zz", "zzz": "zzz"} {
		if it := tab.iter(start); !it.valid() || string(it.entry().key) != want {
			t.Errorf("iter(%q) does not start at %q", start, want)
		}
	}
	if it := tab.iter("zzzz"); it.valid() || it.err() != nil {
		t.Error("iterator past the end is valid")
	}
}

// Every single corrupted byte must surface as ErrCorrupt, not as a wrong or
// missing value.
func TestTableEveryFlippedByteIsDetected(t *testing.T) {
	var records []record
	for i := range 120 {
		records = append(records, record{key: fmt.Appendf(nil, "k%03d", i), value: bytes.Repeat([]byte("v"), 400), expires: int64(i % 2)})
	}
	raw := encodeTable(t, records)
	readAll := func(raw []byte) error {
		tab, err := openTable(newMemFile(raw), 1)
		if err != nil {
			return err
		}
		for _, r := range records {
			got, found, err := tab.get(string(r.key), true)
			if err != nil {
				return err
			}
			if !found || !bytes.Equal(got.value, r.value) {
				t.Fatalf("silent damage: get(%q) found %v", r.key, found)
			}
		}
		return nil
	}
	must(t, readAll(raw))
	for i := 0; i < len(raw); i += 1 + i%7 {
		bad := bytes.Clone(raw)
		bad[i] ^= 0x04
		if err := readAll(bad); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("byte %d of %d flipped: %v", i, len(raw), err)
		}
	}
	for n := 0; n < len(raw); n += 997 {
		if err := readAll(raw[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncated to %d: %v", n, err)
		}
	}
}

func TestTableBlockInWrongPlace(t *testing.T) {
	var records []record
	for i := range 40 {
		records = append(records, record{key: fmt.Appendf(nil, "k%03d", i), value: make([]byte, 2000)})
	}
	raw := encodeTable(t, records)
	tab, err := openTable(newMemFile(raw), 1)
	must(t, err)
	a, b := tab.index[0], tab.index[1]
	if a.length != b.length {
		t.Fatal("test needs blocks of equal size")
	}
	first := bytes.Clone(raw[a.offset:][:a.length])
	copy(raw[a.offset:], raw[b.offset:][:b.length])
	copy(raw[b.offset:], first)
	tab, err = openTable(newMemFile(raw), 1)
	must(t, err)
	_, _, err = tab.get("k000", true)
	wantErr(t, err, ErrCorrupt)
	wantErr(t, tab.iter("").err(), ErrCorrupt)
}

func TestTableWriterRejectsDisorder(t *testing.T) {
	w := newTableWriter(nil, 2)
	must(t, w.add(&record{key: []byte("b")}))
	if w.add(&record{key: []byte("b")}) == nil || w.add(&record{key: []byte("a")}) == nil {
		t.Fatal("out-of-order key accepted")
	}
}

func FuzzTable(f *testing.F) {
	raw := encodeTable(f, sampleTable()[:60])
	f.Add(raw)
	f.Add(encodeTable(f, sampleTable()[:1]))
	f.Add(raw[len(raw)-footerSize:])
	f.Fuzz(func(t *testing.T, raw []byte) {
		tab, err := openTable(newMemFile(raw), 1)
		if err != nil {
			wantErr(t, err, ErrCorrupt)
			return
		}
		it := tab.iter("")
		for it.valid() {
			it.next()
		}
		if err := it.err(); err != nil {
			wantErr(t, err, ErrCorrupt)
		}
		if _, _, err := tab.get("key00010", true); err != nil {
			wantErr(t, err, ErrCorrupt)
		}
	})
}

// FuzzTableParts reaches the parsers that checksums guard, by signing the
// fuzzed bytes.
func FuzzTableParts(f *testing.F) {
	sample := encodeTable(f, sampleTable()[:20])
	tab, err := openTable(newMemFile(sample), 1)
	must(f, err)
	indexStart := int(tab.index[len(tab.index)-1].offset) + int(tab.index[len(tab.index)-1].length)
	f.Add(sample[:tab.index[0].length-crcSize], sample[indexStart:indexStart+30])
	f.Fuzz(func(t *testing.T, block, index []byte) {
		signedIndex := appendCRC(bytes.Clone(index), 0)
		signedBlock := appendCRC(bytes.Clone(block), 0)
		if _, err := readIndex(newMemFile(append(bytes.Clone(signedBlock), signedIndex...)), int64(len(signedBlock)), int64(len(signedIndex))); err != nil {
			wantErr(t, err, ErrCorrupt)
		}
		var first record
		if _, ok := decodeEntry(block, &first); !ok {
			return
		}
		tab := &table{f: newMemFile(signedBlock), index: []blockRef{{firstKey: string(first.key), length: uint32(len(signedBlock))}}}
		it := tab.iter("")
		for it.valid() {
			it.next()
		}
		if err := it.err(); err != nil {
			wantErr(t, err, ErrCorrupt)
		}
		if _, _, err := tab.get(string(first.key)+"x", true); err != nil {
			wantErr(t, err, ErrCorrupt)
		}
	})
}

func TestBloomFalsePositiveRate(t *testing.T) {
	const n = 20000
	b := newBloom(n)
	for i := range n {
		b.add(bloomHash(fmt.Sprintf("user:%d", i)))
	}
	hits := 0
	for i := range n {
		if !b.mayContain(bloomHash(fmt.Sprintf("user:%d", i))) {
			t.Fatalf("false negative for %d", i)
		}
		if b.mayContain(bloomHash(fmt.Sprintf("user:%d", n+i))) {
			hits++
		}
	}
	if hits > n*2/100 { // the theoretical rate is 0.8%
		t.Errorf("%d false positives in %d", hits, n)
	}
}

func TestManifestRoundTripAndDamage(t *testing.T) {
	m := &manifest{id: 5, nextFile: 9, lastSeq: 77, walSegment: 3, tables: []tableMeta{{8, 100, 5}, {2, 300, 6}}}
	raw := m.encode()
	got, err := decodeManifest(raw)
	must(t, err)
	if got.id != 5 || got.nextFile != 9 || got.lastSeq != 77 || got.walSegment != 3 || !slices.Equal(got.tables, m.tables) {
		t.Fatalf("got %+v", got)
	}
	for i := range raw {
		bad := bytes.Clone(raw)
		bad[i] ^= 1
		if _, err := decodeManifest(bad); err == nil {
			t.Fatalf("flip at %d accepted", i)
		}
		if _, err := decodeManifest(raw[:i]); err == nil {
			t.Fatalf("truncation to %d accepted", i)
		}
	}
	for _, bad := range []*manifest{
		{nextFile: 2, tables: []tableMeta{{2, 1, 1}}},
		{nextFile: 9, tables: []tableMeta{{2, 1, 1}, {2, 1, 1}}},
	} {
		if _, err := decodeManifest(bad.encode()); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestMergeIterNewestWins(t *testing.T) {
	src := func(kv ...string) iterator {
		ops := map[string]op{}
		for i := 0; i < len(kv); i += 2 {
			ops[kv[i]] = op{key: kv[i], value: []byte(kv[i+1]), tombstone: kv[i+1] == "-"}
		}
		return newOpIter(ops)
	}
	it := newMergeIter([]iterator{
		src("b", "new", "d", "-"),
		src(),
		src("a", "mid", "b", "mid", "e", "mid"),
		src("a", "old", "b", "old", "c", "old", "d", "old", "e", "old"),
	})
	var got []string
	for ; it.valid(); it.next() {
		r := it.entry()
		got = append(got, fmt.Sprintf("%s=%s%v@%d", r.key, r.value, r.tombstone, it.rank()))
	}
	want := []string{"a=midfalse@2", "b=newfalse@0", "c=oldfalse@3", "d=-true@0", "e=midfalse@2"}
	if !slices.Equal(got, want) || it.err() != nil {
		t.Fatalf("got %v, %v; want %v", got, it.err(), want)
	}
}
