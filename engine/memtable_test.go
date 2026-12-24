package engine

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemtableVersions(t *testing.T) {
	m := newMemtable()
	for seq := uint64(1); seq <= 300; seq++ {
		m.add(seq, &op{key: fmt.Sprint("k", seq%3), value: fmt.Append(nil, seq), tombstone: seq%50 == 0})
	}
	for seq := uint64(1); seq <= 300; seq++ {
		// k<seq%3> was last written at seq, k<(seq+1)%3> at seq-2.
		if n := m.get(fmt.Sprint("k", seq%3), seq); n == nil || n.seq != seq || n.tombstone != (seq%50 == 0) {
			t.Fatalf("at %d: %+v", seq, n)
		}
		n := m.get(fmt.Sprint("k", (seq+1)%3), seq)
		if (seq < 3) != (n == nil) || (n != nil && n.seq != seq-2) {
			t.Fatalf("at %d: %+v", seq, n)
		}
		count := 0
		for it := m.iter("", seq); it.valid(); it.next() {
			count++
		}
		if count != min(int(seq), 3) {
			t.Fatalf("iterator at %d yields %d keys", seq, count)
		}
	}
	if m.keys.Load() != 3 {
		t.Errorf("%d keys", m.keys.Load())
	}
}

// A key that is present must be found on every read, whatever is being linked
// in around it at that moment.
func TestMemtableReadsDuringInserts(t *testing.T) {
	m := newMemtable()
	const present = 64
	for i := range present {
		m.add(uint64(i+1), &op{key: fmt.Sprintf("%04d-m", i)})
	}
	var visible atomic.Uint64
	visible.Store(present)
	var stop atomic.Bool
	var wg group
	for range 3 {
		wg.run(func() {
			for i := 0; !stop.Load(); i++ {
				key := fmt.Sprintf("%04d-m", i%present)
				seq := visible.Load()
				if n := m.get(key, seq); n == nil || n.seq > seq {
					t.Errorf("Get(%q) at %d = %+v", key, seq, n)
					return
				}
			}
		})
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for seq := uint64(present + 1); time.Now().Before(deadline); seq++ {
		// Right before a present key, alternating new keys and new versions.
		key := fmt.Sprintf("%04d-l%d", seq%present, seq)
		if seq%2 == 0 {
			key = fmt.Sprintf("%04d-m", seq%present)
		}
		m.add(seq, &op{key: key})
		visible.Store(seq)
	}
	stop.Store(true)
	wg.Wait()
}
