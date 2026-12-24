package client

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
)

const (
	maxBulk        = 512 << 20
	maxArray       = 1 << 24
	maxDepth       = 4
	allocStep      = 64 << 10
	readBufferSize = 16 << 10
)

// ErrProtocol reports a reply that is not valid RESP2 or not the type the
// command returns. The connection it arrived on is discarded.
var ErrProtocol = errors.New("sider: protocol error")

// ServerError is an error reply from the server, such as "ERR value is not an
// integer or out of range". The command was received and refused.
type ServerError string

func (e ServerError) Error() string { return "sider: server replied: " + string(e) }

func protocolError(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrProtocol}, args...)...)
}

// reply is one RESP2 value. kind is the type byte: + - : $ or *.
type reply struct {
	kind byte
	null bool
	str  []byte
	num  int64
	arr  []reply
}

func appendCommand(buf []byte, args [][]byte) []byte {
	buf = append(buf, '*')
	buf = strconv.AppendInt(buf, int64(len(args)), 10)
	buf = append(buf, "\r\n"...)
	for _, a := range args {
		buf = append(buf, '$')
		buf = strconv.AppendInt(buf, int64(len(a)), 10)
		buf = append(buf, "\r\n"...)
		buf = append(buf, a...)
		buf = append(buf, "\r\n"...)
	}
	return buf
}

func readReply(br *bufio.Reader, depth int) (reply, error) {
	line, err := br.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return reply{}, protocolError("reply line longer than %d bytes", readBufferSize)
		}
		return reply{}, unexpectedEOF(err, len(line) > 0)
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return reply{}, protocolError("malformed reply line %.64q", line)
	}
	r := reply{kind: line[0]}
	body := line[1 : len(line)-2]
	switch r.kind {
	case '+', '-':
		r.str = append([]byte{}, body...)
		return r, nil
	case ':', '$', '*':
	default:
		return reply{}, protocolError("unknown reply type %q", r.kind)
	}
	if r.num, err = strconv.ParseInt(string(body), 10, 64); err != nil {
		return reply{}, protocolError("malformed number %.64q", body)
	}
	switch r.kind {
	case '$':
		if r.num == -1 {
			r.null = true
			return r, nil
		}
		if r.num < 0 || r.num > maxBulk {
			return reply{}, protocolError("bulk length %d out of range", r.num)
		}
		r.str, err = readBulk(br, int(r.num))
	case '*':
		if r.num == -1 {
			r.null = true
			return r, nil
		}
		if r.num < 0 || r.num > maxArray {
			return reply{}, protocolError("array length %d out of range", r.num)
		}
		if depth >= maxDepth {
			return reply{}, protocolError("arrays nested too deeply")
		}
		r.arr = make([]reply, 0, min(r.num, 1024))
		for range r.num {
			var e reply
			if e, err = readReply(br, depth+1); err != nil {
				return reply{}, unexpectedEOF(err, true)
			}
			r.arr = append(r.arr, e)
		}
	}
	return r, err
}

// readBulk allocates as the data arrives, so a corrupt length cannot make the
// client reserve memory the server never fills.
func readBulk(br *bufio.Reader, n int) ([]byte, error) {
	buf := make([]byte, 0, min(n, allocStep))
	for len(buf) < n {
		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, min(n-len(buf), len(buf)))
		}
		have := len(buf)
		buf = buf[:min(n, cap(buf))]
		if _, err := io.ReadFull(br, buf[have:]); err != nil {
			return nil, unexpectedEOF(err, true)
		}
	}
	var crlf [2]byte
	if _, err := io.ReadFull(br, crlf[:]); err != nil {
		return nil, unexpectedEOF(err, true)
	}
	if crlf != [2]byte{'\r', '\n'} {
		return nil, protocolError("bulk string is not terminated by CRLF")
	}
	return buf, nil
}

func unexpectedEOF(err error, midReply bool) error {
	if midReply && errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
