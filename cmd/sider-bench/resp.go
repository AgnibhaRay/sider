package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"time"
)

const (
	ioTimeout    = 30 * time.Second
	maxBulkBytes = 512 << 20 // Redis's own limit
	maxNesting   = 8
)

var errProtocol = errors.New("malformed RESP reply")

// reply is one RESP2 value. Kind is its type byte.
type reply struct {
	kind  byte
	data  []byte // for '+', '-', ':' and '$'
	null  bool
	elems []reply
}

// conn is a RESP2 client connection. Commands are buffered until flush.
type conn struct {
	nc  net.Conn
	r   *bufio.Reader
	w   *bufio.Writer
	buf []byte // reused by read
}

func dial(ctx context.Context, t target) (*conn, error) {
	d := net.Dialer{Timeout: 5 * time.Second}
	nc, err := d.DialContext(ctx, "tcp", t.addr)
	if err != nil {
		return nil, err
	}
	c := &conn{nc: nc, r: bufio.NewReaderSize(nc, 64<<10), w: bufio.NewWriterSize(nc, 64<<10)}
	if t.password != "" {
		if _, err := c.do("AUTH", t.password); err != nil {
			c.close()
			return nil, fmt.Errorf("AUTH: %w", err)
		}
	}
	return c, nil
}

func (c *conn) close() { c.nc.Close() }

func (c *conn) send(args ...string) {
	c.header('*', len(args))
	for _, arg := range args {
		c.header('$', len(arg))
		c.w.WriteString(arg)
		c.w.WriteString("\r\n")
	}
}

func (c *conn) header(kind byte, n int) {
	c.w.WriteByte(kind)
	c.w.Write(strconv.AppendInt(c.w.AvailableBuffer(), int64(n), 10))
	c.w.WriteString("\r\n")
}

// flush sends the buffered commands and allows ioTimeout for them and their
// replies. A bufio.Writer keeps its first error, so earlier writes need no
// checks.
func (c *conn) flush() error {
	if err := c.nc.SetDeadline(time.Now().Add(ioTimeout)); err != nil {
		return err
	}
	return c.w.Flush()
}

// do sends one command and returns its reply, or an error if that is what the
// server replied.
func (c *conn) do(args ...string) (reply, error) {
	c.send(args...)
	if err := c.flush(); err != nil {
		return reply{}, err
	}
	rep, err := c.read()
	if err == nil && rep.kind == '-' {
		err = errors.New(string(rep.data))
	}
	return rep, err
}

// read returns the next reply. Its data is valid until the next call.
func (c *conn) read() (reply, error) {
	rep, err := readReply(c.r, c.buf[:0], 0)
	if cap(rep.data) > cap(c.buf) {
		c.buf = rep.data
	}
	return rep, err
}

// readReply appends the data of a reply that is not an array to buf.
func readReply(r *bufio.Reader, buf []byte, depth int) (reply, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return reply{}, errProtocol
	}
	if err != nil {
		return reply{}, err
	}
	if len(line) < 3 || line[len(line)-2] != '\r' {
		return reply{}, errProtocol
	}
	rep := reply{kind: line[0]}
	body := line[1 : len(line)-2]
	switch rep.kind {
	case '+', '-', ':':
		rep.data = append(buf, body...)
		return rep, nil
	case '$', '*':
	default:
		return reply{}, errProtocol
	}

	n, err := strconv.Atoi(string(body))
	if err != nil || n < -1 || n > maxBulkBytes {
		return reply{}, errProtocol
	}
	if n == -1 {
		rep.null = true
		return rep, nil
	}
	if rep.kind == '*' {
		if depth == maxNesting {
			return reply{}, errProtocol
		}
		for range n {
			elem, err := readReply(r, nil, depth+1)
			if err != nil {
				return reply{}, unexpected(err)
			}
			rep.elems = append(rep.elems, elem)
		}
		return rep, nil
	}
	// Grow with what arrives rather than trusting the announced length.
	rep.data = buf[:0]
	for len(rep.data) < n+2 {
		start := len(rep.data)
		chunk := min(n+2-start, 64<<10)
		rep.data = slices.Grow(rep.data, chunk)[:start+chunk]
		if _, err := io.ReadFull(r, rep.data[start:]); err != nil {
			return reply{}, unexpected(err)
		}
	}
	if string(rep.data[n:]) != "\r\n" {
		return reply{}, errProtocol
	}
	rep.data = rep.data[:n]
	return rep, nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}
