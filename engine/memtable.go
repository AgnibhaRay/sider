package engine

import (
	"math/rand/v2"
	"sync/atomic"
	"unsafe"
)

const (
	maxHeight = 16
	// nodeOverhead approximates the memory of a node beyond its key and value.
	nodeOverhead = 128
)

// memtable is a skip list ordered by key, then newest sequence first. One
// goroutine may add while any number read without locks. Nodes never change or
// move once linked, so readers can keep references to them.
type memtable struct {
	head   node
	height atomic.Int32
	bytes  atomic.Int64
	keys   atomic.Int64 // distinct keys

	// Set once, when the memtable becomes immutable.
	lastSeq     uint64 // of the newest entry, in this memtable or before it
	nextSegment uint64 // oldest WAL segment needed after this memtable is flushed
}

type node struct {
	key       string
	value     []byte
	seq       uint64
	expires   int64
	tombstone bool
	next      []atomic.Pointer[node]
	inline    [1]atomic.Pointer[node] // backs next for the common height of 1
}

func newMemtable() *memtable {
	m := &memtable{}
	m.head.next = make([]atomic.Pointer[node], maxHeight)
	m.height.Store(1)
	return m
}

// before reports whether n sorts before (key, seq).
func (n *node) before(key string, seq uint64) bool {
	return n.key < key || (n.key == key && n.seq > seq)
}

// add inserts a copy of o. seq must be higher than any earlier one.
func (m *memtable) add(seq uint64, o *op) {
	var prev [maxHeight]*node
	x := &m.head
	height := int(m.height.Load())
	for level := height - 1; level >= 0; level-- {
		for next := x.next[level].Load(); next != nil && next.before(o.key, seq); next = x.next[level].Load() {
			x = next
		}
		prev[level] = x
	}

	h := 1
	for h < maxHeight && rand.Uint32()&3 == 0 {
		h++
	}
	for ; height < h; height++ {
		prev[height] = &m.head
	}

	data := make([]byte, len(o.key)+len(o.value))
	copy(data, o.key)
	copy(data[len(o.key):], o.value)
	n := &node{
		key:       unsafe.String(unsafe.SliceData(data), len(o.key)),
		value:     data[len(o.key):],
		seq:       seq,
		expires:   o.expires,
		tombstone: o.tombstone,
	}
	if h == 1 {
		n.next = n.inline[:]
	} else {
		n.next = make([]atomic.Pointer[node], h)
	}

	if older := prev[0].next[0].Load(); older == nil || older.key != o.key {
		m.keys.Add(1)
	}
	m.bytes.Add(int64(len(data)) + nodeOverhead)
	for level := range n.next {
		n.next[level].Store(prev[level].next[level].Load())
		prev[level].next[level].Store(n) // publishes n
	}
	if int32(h) > m.height.Load() {
		m.height.Store(int32(h))
	}
}

// seek returns the first node at or after (key, seq).
func (m *memtable) seek(key string, seq uint64) *node {
	x := &m.head
	var next *node
	for level := int(m.height.Load()) - 1; level >= 0; level-- {
		for next = x.next[level].Load(); next != nil && next.before(key, seq); next = x.next[level].Load() {
			x = next
		}
	}
	// Not x.next[0].Load(): a node before (key, seq) may have been linked there
	// since next was compared.
	return next
}

// get returns the newest entry for key visible at seq, or nil.
func (m *memtable) get(key string, seq uint64) *node {
	if n := m.seek(key, seq); n != nil && n.key == key {
		return n
	}
	return nil
}

// memIter yields the newest version visible at seq of each key.
type memIter struct {
	n   *node
	seq uint64
	rec record
}

func (m *memtable) iter(start string, seq uint64) *memIter {
	it := &memIter{n: m.seek(start, seq), seq: seq}
	it.settle()
	return it
}

// settle skips versions newer than the snapshot.
func (it *memIter) settle() {
	for it.n != nil && it.n.seq > it.seq {
		it.n = it.n.next[0].Load()
	}
	if it.n != nil {
		it.rec = record{
			key:       unsafe.Slice(unsafe.StringData(it.n.key), len(it.n.key)),
			value:     it.n.value,
			expires:   it.n.expires,
			tombstone: it.n.tombstone,
		}
	}
}

func (it *memIter) next() {
	key := it.n.key
	for it.n = it.n.next[0].Load(); it.n != nil && it.n.key == key; {
		it.n = it.n.next[0].Load()
	}
	it.settle()
}

func (it *memIter) valid() bool    { return it.n != nil }
func (it *memIter) entry() *record { return &it.rec }
func (it *memIter) err() error     { return nil }
