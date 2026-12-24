package engine

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"time"
)

var (
	castagnoli = crc32.MakeTable(crc32.Castagnoli)
	le         = binary.LittleEndian
)

// op is one mutation: a put, or a delete if tombstone is set.
type op struct {
	key       string
	value     []byte
	expires   int64 // unix nanoseconds; 0 means never
	tombstone bool
}

func (o *op) live(now int64) bool { return !o.tombstone && !expired(o.expires, now) }

func expired(expires, now int64) bool { return expires != 0 && now >= expires }

// expiryAfter returns the expiry for a positive ttl, saturating instead of
// overflowing into the past.
func expiryAfter(now int64, ttl time.Duration) int64 {
	if int64(ttl) > math.MaxInt64-now {
		return math.MaxInt64
	}
	return now + int64(ttl)
}

// unixNanos is t.UnixNano saturated to its representable range.
func unixNanos(t time.Time) int64 {
	switch s := t.Unix(); {
	case s >= math.MaxInt64/int64(time.Second):
		return math.MaxInt64
	case s <= math.MinInt64/int64(time.Second):
		return math.MinInt64
	}
	return t.UnixNano()
}

func expiryTime(expires int64) time.Time {
	if expires == 0 {
		return time.Time{}
	}
	return time.Unix(0, expires)
}

// A WAL record is crc32c(u32) | length(u32) | payload. The CRC covers the
// length and the payload. The payload is first sequence(u64) | count(u32) and
// then count times kind(u8) | key length(u32) | value length(u32) |
// expiry(i64) | key | value.
const (
	recordHeaderSize  = 8
	payloadHeaderSize = 12
	opHeaderSize      = 17

	// maxRecordSize keeps lengths comfortably inside a u32.
	maxRecordSize = 1 << 30

	walPut    = 1
	walDelete = 2
)

func recordSize(ops []op) int {
	n := recordHeaderSize + payloadHeaderSize
	for i := range ops {
		n += opHeaderSize + len(ops[i].key) + len(ops[i].value)
	}
	return n
}

func appendRecord(buf []byte, firstSeq uint64, ops []op) []byte {
	start := len(buf)
	buf = append(buf, make([]byte, recordHeaderSize)...)
	buf = le.AppendUint64(buf, firstSeq)
	buf = le.AppendUint32(buf, uint32(len(ops)))
	for i := range ops {
		o := &ops[i]
		kind := byte(walPut)
		if o.tombstone {
			kind = walDelete
		}
		buf = append(buf, kind)
		buf = le.AppendUint32(buf, uint32(len(o.key)))
		buf = le.AppendUint32(buf, uint32(len(o.value)))
		buf = le.AppendUint64(buf, uint64(o.expires))
		buf = append(buf, o.key...)
		buf = append(buf, o.value...)
	}
	rec := buf[start:]
	le.PutUint32(rec[4:], uint32(len(rec)-recordHeaderSize))
	le.PutUint32(rec, crc32.Checksum(rec[4:], castagnoli))
	return buf
}

// decodePayload appends the operations in a record payload to ops. Values
// alias payload.
func decodePayload(payload []byte, ops []op) (firstSeq uint64, _ []op, err error) {
	if len(payload) < payloadHeaderSize {
		return 0, ops, fmt.Errorf("record payload of %d bytes is too short", len(payload))
	}
	firstSeq = le.Uint64(payload)
	count := le.Uint32(payload[8:])
	rest := payload[payloadHeaderSize:]
	if count == 0 || uint64(count) > uint64(len(rest)/opHeaderSize) || firstSeq == 0 || firstSeq > math.MaxUint64-uint64(count) {
		return 0, ops, fmt.Errorf("record claims %d operations from sequence %d in %d bytes", count, firstSeq, len(rest))
	}
	for i := uint32(0); i < count; i++ {
		if len(rest) < opHeaderSize {
			return 0, ops, fmt.Errorf("operation %d is truncated", i)
		}
		kind := rest[0]
		klen, vlen := uint64(le.Uint32(rest[1:])), uint64(le.Uint32(rest[5:]))
		expires := int64(le.Uint64(rest[9:]))
		rest = rest[opHeaderSize:]
		if (kind != walPut && kind != walDelete) || klen+vlen > uint64(len(rest)) {
			return 0, ops, fmt.Errorf("operation %d is malformed", i)
		}
		ops = append(ops, op{
			key:       string(rest[:klen]),
			value:     rest[klen : klen+vlen : klen+vlen],
			expires:   expires,
			tombstone: kind == walDelete,
		})
		rest = rest[klen+vlen:]
	}
	if len(rest) != 0 {
		return 0, ops, fmt.Errorf("%d stray bytes after the last operation", len(rest))
	}
	return firstSeq, ops, nil
}
