package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// respLimits bounds one RESP request. Every length is checked against them
// before memory is allocated for it.
type respLimits struct {
	args  int   // elements per command
	bulk  int   // bytes per element
	total int64 // bytes per command, including a fixed overhead per element
}

const (
	maxRESPArgs     = 1 << 20
	maxRequestBytes = 64 << 20
	argOverhead     = 32

	// What a client may send before authenticating (the values Redis uses), with
	// unauthLine for the whole command.
	unauthArgs = 10
	unauthBulk = 16 << 10
)

// protocolError is a malformed request. The stream cannot be resynchronised, so
// the connection is closed after reporting it.
type protocolError string

func (e protocolError) Error() string { return "Protocol error: " + string(e) }

var errRequestTooLarge = protocolError("request too large")

// readCommand reads one RESP array of bulk strings. It returns an empty slice
// for an empty array or line, which Redis ignores. The returned slices are freshly
// allocated and may be retained.
func readCommand(r *bufio.Reader, lim respLimits) ([][]byte, error) {
	marker, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if marker == '\r' {
		if next, err := r.Peek(1); err == nil && next[0] == '\n' {
			marker, _ = r.ReadByte()
		}
	}
	if marker == '\n' {
		return nil, nil // redis-cli --pipe sends an empty line
	}
	if marker != '*' {
		return nil, protocolError(fmt.Sprintf("expected '*', got '%s'", printable(marker)))
	}
	n, err := readLength(r, "invalid multibulk length")
	if err != nil {
		return nil, err
	}
	if n > maxRESPArgs {
		return nil, protocolError("invalid multibulk length")
	}
	if n > int64(lim.args) {
		return nil, protocolError("unauthenticated multibulk length")
	}
	if n <= 0 {
		return nil, nil
	}

	args := make([][]byte, 0, min(n, 16))
	var total int64
	for range n {
		marker, err := r.ReadByte()
		if err != nil {
			return nil, noEOF(err)
		}
		if marker != '$' {
			return nil, protocolError(fmt.Sprintf("expected '$', got '%s'", printable(marker)))
		}
		size, err := readLength(r, "invalid bulk length")
		if err != nil {
			return nil, err
		}
		if size < 0 {
			return nil, protocolError("invalid bulk length")
		}
		if size > int64(lim.bulk) {
			if lim.bulk == unauthBulk {
				return nil, protocolError("unauthenticated bulk length")
			}
			return nil, protocolError("invalid bulk length")
		}
		if total += size + argOverhead; total > lim.total {
			return nil, errRequestTooLarge
		}
		arg, err := readBulk(r, int(size))
		if err != nil {
			return nil, noEOF(err)
		}
		args = append(args, arg)
	}
	return args, nil
}

// readLength reads a decimal length terminated by CRLF.
func readLength(r *bufio.Reader, invalid string) (int64, error) {
	var digits [21]byte // enough for the longest int64 plus CR
	n := 0
	for {
		b, err := r.ReadByte()
		if err != nil {
			return 0, noEOF(err)
		}
		if b == '\n' {
			break
		}
		if n == len(digits) {
			return 0, protocolError(invalid)
		}
		digits[n] = b
		n++
	}
	if n == 0 || digits[n-1] != '\r' {
		return 0, protocolError(invalid)
	}
	v, ok := parseInt(string(digits[:n-1]))
	if !ok {
		return 0, protocolError(invalid)
	}
	return v, nil
}

// readBulk reads size bytes and the CRLF after them. The buffer grows as data
// arrives, so announcing a large value without sending it costs nothing.
func readBulk(r *bufio.Reader, size int) ([]byte, error) {
	const firstChunk = 64 << 10
	buf := make([]byte, min(size, firstChunk))
	read := 0
	for {
		n, err := io.ReadFull(r, buf[read:])
		read += n
		if err != nil {
			return nil, err
		}
		if read == size {
			break
		}
		grown := make([]byte, min(size, 2*len(buf)))
		copy(grown, buf)
		buf = grown
	}
	for _, want := range []byte("\r\n") {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b != want {
			return nil, protocolError("expected CRLF after bulk string")
		}
	}
	return buf, nil
}

// noEOF reports a stream that ended inside a command as truncated.
func noEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}

// parseInt accepts exactly the integers Redis does: no plus sign, no leading
// zeros, no spaces.
func parseInt(s string) (int64, bool) {
	v, err := strconv.ParseInt(s, 10, 64)
	return v, err == nil && strconv.FormatInt(v, 10) == s
}

func printable(b byte) string {
	if b < ' ' || b > '~' {
		return "?"
	}
	return string(rune(b))
}

// respBuf builds RESP2 replies.
type respBuf []byte

func (b *respBuf) simple(s string) {
	*b = append(*b, '+')
	*b = append(*b, s...)
	*b = append(*b, '\r', '\n')
}

// fail appends an error reply. msg starts with the error code, usually ERR.
func (b *respBuf) fail(msg string) {
	*b = append(*b, '-')
	*b = append(*b, singleLine(msg)...)
	*b = append(*b, '\r', '\n')
}

func (b *respBuf) integer(n int64) {
	*b = append(*b, ':')
	*b = strconv.AppendInt(*b, n, 10)
	*b = append(*b, '\r', '\n')
}

func (b *respBuf) boolean(v bool) {
	if v {
		b.integer(1)
	} else {
		b.integer(0)
	}
}

func (b *respBuf) null() { *b = append(*b, "$-1\r\n"...) }

func (b *respBuf) array(n int) {
	*b = append(*b, '*')
	*b = strconv.AppendInt(*b, int64(n), 10)
	*b = append(*b, '\r', '\n')
}

func (b *respBuf) bulk(p []byte) {
	b.bulkHeader(len(p))
	*b = append(*b, p...)
	*b = append(*b, '\r', '\n')
}

func (b *respBuf) bulkString(s string) {
	b.bulkHeader(len(s))
	*b = append(*b, s...)
	*b = append(*b, '\r', '\n')
}

func (b *respBuf) bulkHeader(n int) {
	*b = append(*b, '$')
	*b = strconv.AppendInt(*b, int64(n), 10)
	*b = append(*b, '\r', '\n')
}

var lineBreaks = strings.NewReplacer("\r", " ", "\n", " ")

// singleLine keeps text that may echo client input from breaking the framing.
func singleLine(s string) string { return lineBreaks.Replace(s) }
