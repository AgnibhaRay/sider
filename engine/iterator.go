package engine

import "bytes"

// record is an entry met while iterating. Its slices are read-only and valid
// until the iterator moves.
type record struct {
	key, value []byte
	expires    int64
	tombstone  bool
	owned      bool // value is a copy; only set by lookups
}

func (r *record) live(now int64) bool { return !r.tombstone && !expired(r.expires, now) }

// iterator yields entries in ascending key order, each key once. It starts
// positioned on the first entry. err must be checked once valid is false.
type iterator interface {
	valid() bool
	entry() *record
	next()
	err() error
}

// mergeIter merges sources, given newest first, yielding for each key only the
// entry from the newest source that has it. That entry may be a tombstone or
// expired: it is up to the caller to interpret it, but older versions of the
// key are never seen.
type mergeIter struct {
	heap   []mergeSource
	key    []byte
	failed error
}

type mergeSource struct {
	iterator
	rank int // position in the argument of newMergeIter
}

func newMergeIter(sources []iterator) *mergeIter {
	m := &mergeIter{heap: make([]mergeSource, 0, len(sources))}
	for rank, it := range sources {
		if it.valid() {
			m.heap = append(m.heap, mergeSource{it, rank})
		} else if err := it.err(); err != nil {
			m.failed = err
			return m
		}
	}
	for i := len(m.heap)/2 - 1; i >= 0; i-- {
		m.down(i)
	}
	return m
}

func (m *mergeIter) less(i, j int) bool {
	c := bytes.Compare(m.heap[i].entry().key, m.heap[j].entry().key)
	return c < 0 || (c == 0 && m.heap[i].rank < m.heap[j].rank)
}

func (m *mergeIter) down(i int) {
	for {
		child := 2*i + 1
		if child >= len(m.heap) {
			return
		}
		if child+1 < len(m.heap) && m.less(child+1, child) {
			child++
		}
		if !m.less(child, i) {
			return
		}
		m.heap[i], m.heap[child] = m.heap[child], m.heap[i]
		i = child
	}
}

func (m *mergeIter) valid() bool    { return m.failed == nil && len(m.heap) > 0 }
func (m *mergeIter) entry() *record { return m.heap[0].entry() }
func (m *mergeIter) rank() int      { return m.heap[0].rank }
func (m *mergeIter) err() error     { return m.failed }

func (m *mergeIter) next() {
	m.key = append(m.key[:0], m.entry().key...)
	for len(m.heap) > 0 && bytes.Equal(m.entry().key, m.key) {
		top := m.heap[0].iterator
		top.next()
		if !top.valid() {
			if err := top.err(); err != nil {
				m.failed = err
				return
			}
			last := len(m.heap) - 1
			m.heap[0] = m.heap[last]
			m.heap[last] = mergeSource{}
			m.heap = m.heap[:last]
		}
		m.down(0)
	}
}
