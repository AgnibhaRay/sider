package engine

const (
	bloomBitsPerKey = 10
	bloomProbes     = 7
)

// bloom is a Bloom filter. Its encoding is the bits themselves.
type bloom []byte

func newBloom(keys uint64) bloom {
	return make(bloom, max(8, (keys*bloomBitsPerKey+7)/8))
}

// bloomHash is part of the table format: FNV-1a with a final mix, because raw
// FNV-1a leaves the high bits of short keys nearly constant.
func bloomHash[T string | []byte](key T) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(key); i++ {
		h = (h ^ uint64(key[i])) * 1099511628211
	}
	h = (h ^ h>>33) * 0xff51afd7ed558ccd
	h = (h ^ h>>33) * 0xc4ceb9fe1a85ec53
	return h ^ h>>33
}

func (b bloom) add(h uint64) {
	bits, delta := uint64(len(b))*8, h>>32|h<<32|1
	for i := 0; i < bloomProbes; i++ {
		b[h%bits/8] |= 1 << (h % bits % 8)
		h += delta
	}
}

func (b bloom) mayContain(h uint64) bool {
	bits, delta := uint64(len(b))*8, h>>32|h<<32|1
	for i := 0; i < bloomProbes; i++ {
		if b[h%bits/8]&(1<<(h%bits%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
