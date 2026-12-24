package server

import (
	"container/list"
	"math/rand/v2"
	"strings"
	"sync"
)

// cursorTable maps the numeric cursors Redis clients require to positions in the
// key space (the last key examined).
//
// A cursor is a random 52-bit number: random so that one from before a restart
// is not mistaken for a live one, 52 bits so that clients which parse it into a
// floating-point number keep it exact. It stays valid after use, so a client can
// retry a lost reply, until its successor is used. A running scan therefore holds
// at most two entries and does not push out other scans; only abandoned scans
// accumulate. When the table is full the least recently used cursor goes. Using
// one that is gone is an error ("ERR invalid cursor ..."), never an empty or
// shortened result, so a client always knows that it has to start over.
type cursorTable struct {
	mu       sync.Mutex
	byID     map[uint64]*list.Element
	recent   *list.List // of *cursor, most recently used first
	bytes    int
	maxItems int
	maxBytes int
}

type cursor struct {
	id, prev uint64
	after    string
}

func newCursorTable(maxItems, maxBytes int) *cursorTable {
	return &cursorTable{
		byID: make(map[uint64]*list.Element), recent: list.New(),
		maxItems: maxItems, maxBytes: maxBytes,
	}
}

// create returns a cursor positioned after the given key. prev is the cursor
// that led here, or 0.
func (t *cursorTable) create(prev uint64, after string) uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := uint64(0)
	for id == 0 || t.byID[id] != nil {
		id = rand.Uint64N(1 << 52)
	}
	t.byID[id] = t.recent.PushFront(&cursor{id: id, prev: prev, after: strings.Clone(after)})
	t.bytes += len(after)
	for t.recent.Len() > 1 && (t.recent.Len() > t.maxItems || t.bytes > t.maxBytes) {
		t.remove(t.recent.Back())
	}
	return id
}

// resolve returns the position of a cursor.
func (t *cursorTable) resolve(id uint64) (after string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	el := t.byID[id]
	if el == nil {
		return "", false
	}
	t.recent.MoveToFront(el)
	c := el.Value.(*cursor)
	// The client holds this cursor, so it will not retry the one before.
	if prev := t.byID[c.prev]; prev != nil {
		t.remove(prev)
	}
	return c.after, true
}

func (t *cursorTable) remove(el *list.Element) {
	c := t.recent.Remove(el).(*cursor)
	delete(t.byID, c.id)
	t.bytes -= len(c.after)
}

// literalPrefix returns the text every match of a glob must start with.
func literalPrefix(pattern string) string {
	var prefix []byte
	for i := 0; i < len(pattern); i++ {
		switch c := pattern[i]; {
		case c == '*' || c == '?' || c == '[':
			return string(prefix)
		case c == '\\' && i+1 < len(pattern):
			i++
			fallthrough
		default:
			prefix = append(prefix, pattern[i])
		}
	}
	return string(prefix)
}

// globMatch implements Redis glob patterns: * ? [abc] [a-z] [^a] and \ escapes.
// Only the most recent * is ever retried, so the cost is at most
// len(pattern)*len(s).
func globMatch(pattern, s string) bool {
	p, i := 0, 0
	star, starAt := -1, 0
	for i < len(s) {
		if p < len(pattern) {
			if pattern[p] == '*' {
				star, starAt = p, i
				p++
				continue
			}
			if width, ok := globMatchOne(pattern[p:], s[i]); ok {
				p += width
				i++
				continue
			}
		}
		if star < 0 {
			return false
		}
		starAt++
		p, i = star+1, starAt
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// globMatchOne matches c against the single-character element at the start of a
// non-empty pattern and returns the element's width.
func globMatchOne(pattern string, c byte) (width int, ok bool) {
	switch pattern[0] {
	case '?':
		return 1, true
	case '\\':
		if len(pattern) > 1 {
			return 2, pattern[1] == c
		}
		return 1, c == '\\'
	case '[':
	default:
		return 1, pattern[0] == c
	}

	p := 1
	negate := p < len(pattern) && pattern[p] == '^'
	if negate {
		p++
	}
	matched := false
	for p < len(pattern) && pattern[p] != ']' {
		switch {
		case pattern[p] == '\\' && p+1 < len(pattern):
			p++
			matched = matched || pattern[p] == c
			p++
		case p+2 < len(pattern) && pattern[p+1] == '-':
			lo, hi := pattern[p], pattern[p+2]
			if lo > hi {
				lo, hi = hi, lo
			}
			matched = matched || lo <= c && c <= hi
			p += 3
		default:
			matched = matched || pattern[p] == c
			p++
		}
	}
	if p < len(pattern) {
		p++ // the closing bracket; Redis tolerates its absence
	}
	return p, matched != negate
}
