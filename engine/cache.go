package engine

import (
	"sync"
	"sync/atomic"
)

// blockCache keeps the table blocks that are looked up most in memory. Every
// table has a slot for each of its blocks, so finding one takes no lock. Eviction
// is second chance: a block that has been used since the hand last passed stays.
type blockCache struct {
	limit int64 // none is kept if this is not positive
	reads atomic.Uint64

	mu     sync.Mutex
	size   int64
	ring   []*cachedBlock
	hand   int
	misses int    // in this round
	round  uint32 // counts up after as many misses as there are blocks
}

// blockSlot is where a table finds a block of its own.
type blockSlot struct {
	block atomic.Pointer[cachedBlock]
	seen  uint32 // the round of the last miss; guarded by blockCache.mu
}

// cachedBlock is a verified block. A reader may go on using it after it has been
// evicted.
type cachedBlock struct {
	entries []byte
	starts  []uint32 // of each entry
	slot    *blockSlot
	pos     int // in blockCache.ring; guarded by blockCache.mu
	used    atomic.Bool
}

// size is what b takes, including the bookkeeping.
func (b *cachedBlock) size() int64 { return int64(cap(b.entries)+4*cap(b.starts)) + 128 }

func newBlockCache(limit int64) *blockCache { return &blockCache{limit: limit, round: 1} }

// missed is called when a lookup has to read a block. It reports whether that
// should be added to the cache. When this means evicting another, the block must
// have been missed before, not long ago. Reading everything once can so not push
// out what is read all the time.
func (c *blockCache) missed(slot *blockSlot, size int64) (add bool) {
	c.reads.Add(1)
	if size > min(c.limit/8, maxPooledBlock) {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.size+size+size/8 <= c.limit {
		return true
	}
	if c.misses++; c.misses > len(c.ring) {
		c.misses = 0
		c.round++
	}
	again := slot.seen != 0 && c.round-slot.seen <= 1
	slot.seen = c.round
	return again
}

func (c *blockCache) add(b *cachedBlock) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b.slot.block.Load() != nil {
		return // another reader was faster
	}
	size := b.size()
	for c.size+size > c.limit && len(c.ring) > 0 {
		c.evict()
	}
	b.used.Store(true)
	b.pos = len(c.ring)
	c.ring = append(c.ring, b)
	c.size += size
	b.slot.block.Store(b)
}

func (c *blockCache) evict() {
	for {
		if c.hand >= len(c.ring) {
			c.hand = 0
		}
		b := c.ring[c.hand]
		if !b.used.Swap(false) {
			c.remove(b)
			return
		}
		c.hand++
	}
}

func (c *blockCache) remove(b *cachedBlock) {
	last := len(c.ring) - 1
	c.ring[b.pos] = c.ring[last]
	c.ring[b.pos].pos = b.pos
	c.ring[last] = nil
	c.ring = c.ring[:last]
	c.size -= b.size()
	b.slot.block.Store(nil)
}

// drop forgets the blocks of a table that has no readers left.
func (c *blockCache) drop(t *table) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range t.slots {
		if b := t.slots[i].block.Load(); b != nil {
			c.remove(b)
		}
	}
}

func (c *blockCache) bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.size
}

// find returns the entry for key, aliasing the block.
func (b *cachedBlock) find(key string) (r record, found bool) {
	lo, hi := 0, len(b.starts)
	for lo < hi {
		mid := int(uint(lo+hi) / 2)
		decodeEntry(b.entries[b.starts[mid]:], &r) // has been checked
		switch k := string(r.key); {
		case k == key:
			return r, true
		case k < key:
			lo = mid + 1
		default:
			hi = mid
		}
	}
	return record{}, false
}
