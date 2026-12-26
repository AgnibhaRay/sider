package replication

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"time"
)

// A replica connects like any client, authenticates and sends
//
//	REPLICATE <version> <node> <name> <address> <term> <epoch or -> <sequence>
//
// The answer is +CONTINUE if the log has what follows that place, or +SNAPSHOT.
// From then on both sides send frames: type (u8) | length (u32) | CRC-32C (u32) of
// type, length and payload | payload.
//
// The primary first sends its history. After +SNAPSHOT the files of a checkpoint
// follow, each announced by a frameFile, and frameEnd. Then it sends the log for as
// long as the connection lasts.
const (
	protocolVersion = "1"

	replyContinue = "+CONTINUE"
	replySnapshot = "+SNAPSHOT"

	frameHistory = 'h' // JSON history
	frameMembers = 'm' // JSON members
	frameFile    = 'f' // JSON fileHeader
	frameData    = 'd' // of the file
	frameEnd     = 'e' // of the snapshot
	frameLog     = 'l' // records
	framePing    = 'p' // last sequence of the primary (u64)
	frameError   = 'x' // text; the primary gives up
	frameAck     = 'a' // the replica has everything up to this sequence (u64)

	frameHeaderSize = 9
	maxFrame        = 1<<30 + 1<<20 // a record can be 1 GiB
	maxAckFrame     = 64
	dataChunk       = 256 << 10
)

type members struct {
	Primary  Replica   `json:"primary"`
	Replicas []Replica `json:"replicas"`
}

type fileHeader struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// frameWriter is for one goroutine at a time.
type frameWriter struct {
	w *bufio.Writer
}

func newFrameWriter(nc net.Conn, patience time.Duration) *frameWriter {
	return &frameWriter{bufio.NewWriterSize(&patientWriter{nc, patience}, 64<<10)}
}

// send writes a frame and flushes it.
func (w *frameWriter) send(kind byte, payload []byte) error {
	var head [frameHeaderSize]byte
	head[0] = kind
	binary.LittleEndian.PutUint32(head[1:], uint32(len(payload)))
	crc := crc32.Update(crc32.Checksum(head[:5], castagnoli), castagnoli, payload)
	binary.LittleEndian.PutUint32(head[5:], crc)
	w.w.Write(head[:]) // an error is sticky
	w.w.Write(payload)
	return w.w.Flush()
}

func (w *frameWriter) sendJSON(kind byte, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.send(kind, b)
}

func (w *frameWriter) sendNumber(kind byte, n uint64) error {
	return w.send(kind, binary.LittleEndian.AppendUint64(nil, n))
}

// patientWriter fails when the other side accepts nothing for a while.
type patientWriter struct {
	nc       net.Conn
	patience time.Duration
}

func (w *patientWriter) Write(p []byte) (int, error) {
	const chunk = 64 << 10
	for done := 0; ; {
		w.nc.SetWriteDeadline(time.Now().Add(w.patience))
		n, err := w.nc.Write(p[done:min(len(p), done+chunk)])
		if done += n; err != nil || done == len(p) {
			return done, err
		}
	}
}

// frameReader fails when nothing arrives for a while.
type frameReader struct {
	r   *bufio.Reader
	max int
	buf []byte
}

// newFrameReader reads what is in first and then from nc.
func newFrameReader(nc net.Conn, first io.Reader, patience time.Duration, max int) *frameReader {
	var r io.Reader = &patientReader{nc, patience}
	if first != nil {
		r = io.MultiReader(first, r)
	}
	return &frameReader{r: bufio.NewReaderSize(r, 64<<10), max: max}
}

type patientReader struct {
	nc       net.Conn
	patience time.Duration
}

func (r *patientReader) Read(p []byte) (int, error) {
	r.nc.SetReadDeadline(time.Now().Add(r.patience))
	return r.nc.Read(p)
}

// next returns a frame, which is valid until the next call.
func (r *frameReader) next() (kind byte, payload []byte, err error) {
	var head [frameHeaderSize]byte
	if _, err := io.ReadFull(r.r, head[:]); err != nil {
		return 0, nil, err
	}
	size := int64(binary.LittleEndian.Uint32(head[1:]))
	if size > int64(r.max) {
		return 0, nil, fmt.Errorf("a frame of %d bytes is too large", size)
	}
	if cap(r.buf) > 8<<20 && size < 1<<20 {
		r.buf = nil
	}
	// A length that is wrong must not make us allocate that much.
	for r.buf = r.buf[:0]; int64(len(r.buf)) < size; {
		n := len(r.buf)
		more := int(min(size-int64(n), int64(max(1<<20, n))))
		if cap(r.buf)-n < more {
			r.buf = append(make([]byte, 0, n+more), r.buf...)
		}
		r.buf = r.buf[:n+more]
		if _, err := io.ReadFull(r.r, r.buf[n:]); err != nil {
			return 0, nil, err
		}
	}
	crc := crc32.Update(crc32.Checksum(head[:5], castagnoli), castagnoli, r.buf)
	if crc != binary.LittleEndian.Uint32(head[5:]) {
		return 0, nil, errors.New("a frame arrived damaged")
	}
	return head[0], r.buf, nil
}

func number(payload []byte) (uint64, error) {
	if len(payload) != 8 {
		return 0, errors.New("malformed frame")
	}
	return binary.LittleEndian.Uint64(payload), nil
}
