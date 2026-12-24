package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

const (
	writeChunk = 64 << 10
	// Requests up to this size always fit in the socket buffers. Larger ones are
	// written while replies are read; otherwise a long pipeline could deadlock,
	// with the server blocked on replies nobody is reading.
	inlineWrite = 16 << 10
)

// conn is one connection. It is used by one caller at a time, except that Close
// and context cancellation may interrupt it from other goroutines.
type conn struct {
	raw      net.Conn // TCP connection, for deadlines, liveness checks and closing
	nc       net.Conn // raw, or TLS on top of it
	br       *bufio.Reader
	ctx      context.Context // of the current exchange
	readWait time.Duration
	sendWait time.Duration
	lastUsed time.Time
	// broken is true unless every exchange so far finished cleanly. A broken
	// connection may still deliver an old reply and must never be reused.
	broken bool
}

func (c *Client) dial(ctx context.Context) (*conn, error) {
	ctx, cancel := context.WithTimeout(ctx, c.opts.DialTimeout)
	defer cancel()
	defer context.AfterFunc(c.ctx, cancel)()

	d := net.Dialer{KeepAliveConfig: net.KeepAliveConfig{
		Enable: true, Idle: 15 * time.Second, Interval: 5 * time.Second, Count: 3,
	}}
	raw, err := d.DialContext(ctx, "tcp", c.opts.Addr)
	if err != nil {
		return nil, err
	}
	cn := &conn{raw: raw, nc: raw, ctx: ctx, readWait: c.opts.ReadTimeout, sendWait: c.opts.WriteTimeout}
	if !c.track(cn) {
		raw.Close()
		return nil, ErrClosed
	}
	if c.opts.TLS != nil {
		tc := tls.Client(raw, c.opts.TLS)
		if err := tc.HandshakeContext(ctx); err != nil {
			c.discard(cn)
			return nil, fmt.Errorf("TLS handshake: %w", err)
		}
		cn.nc = tc
	}
	cn.br = bufio.NewReaderSize(cn, readBufferSize)
	if c.opts.Token != "" {
		var refused error
		auth := appendCommand(nil, [][]byte{[]byte("AUTH"), []byte(c.opts.Token)})
		_, err := cn.roundTrip(ctx, auth, 1, func(_ int, r reply) error {
			if r.kind == '-' {
				refused = fmt.Errorf("sider: authentication failed: %w", ServerError(r.str))
				return refused
			}
			return expectOK(r)
		})
		if err != nil {
			c.discard(cn)
			if refused != nil {
				return nil, refused
			}
			return nil, fmt.Errorf("authenticate: %w", err)
		}
	}
	return cn, nil
}

// Read applies readWait to each read, so it bounds silence rather than the
// total time of a large reply.
func (cn *conn) Read(p []byte) (int, error) {
	cn.extendRead()
	return cn.nc.Read(p)
}

func (cn *conn) extendRead() {
	cn.raw.SetReadDeadline(time.Now().Add(cn.readWait))
	// Cancellation may have expired the deadline just before it was moved.
	if cn.ctx.Err() != nil {
		cn.interrupt()
	}
}

func (cn *conn) interrupt() { cn.raw.SetDeadline(time.Unix(1, 0)) }

func (cn *conn) write(buf []byte) (int, error) {
	written := 0
	for written < len(buf) {
		cn.raw.SetWriteDeadline(time.Now().Add(cn.sendWait))
		if cn.ctx.Err() != nil {
			cn.interrupt()
		}
		n, err := cn.nc.Write(buf[written:min(len(buf), written+writeChunk)])
		written += n
		if err != nil {
			return written, err
		}
		cn.extendRead()
	}
	return written, nil
}

// roundTrip sends buf, which holds n commands, and passes each reply to each. If
// each returns an error the exchange stops. sent reports whether the server may
// have received any of buf.
func (cn *conn) roundTrip(ctx context.Context, buf []byte, n int, each func(int, reply) error) (sent bool, err error) {
	cn.broken = true
	cn.ctx = ctx
	stop := context.AfterFunc(ctx, cn.interrupt)
	var written int
	var writeErr error
	defer func() {
		// If stop fails the deadline has been, or is about to be, expired.
		if stop() && err == nil && writeErr == nil {
			cn.broken = false
		}
	}()

	if len(buf) <= inlineWrite {
		if written, writeErr = cn.write(buf); writeErr != nil {
			return written > 0, writeErr
		}
		return true, cn.readReplies(n, each)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		written, writeErr = cn.write(buf)
	}()
	if err = cn.readReplies(n, each); err != nil {
		cn.raw.Close() // unblocks the writer
	}
	<-done
	return written > 0, err
}

func (cn *conn) readReplies(n int, each func(int, reply) error) error {
	for i := range n {
		r, err := readReply(cn.br, 0)
		if err != nil {
			return err
		}
		if err := each(i, r); err != nil {
			return err
		}
	}
	return nil
}

// stale reports whether the server closed the connection, or sent something
// nobody asked for, while it was idle.
func (cn *conn) stale() bool {
	if time.Since(cn.lastUsed) > maxIdleTime {
		return true
	}
	cn.raw.SetReadDeadline(time.Time{})
	return peerClosed(cn.raw, time.Since(cn.lastUsed))
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &ne) && ne.Timeout())
}
