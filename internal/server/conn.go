package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"time"
)

const (
	connBufferSize   = 8 << 10
	handshakeTimeout = 10 * time.Second
	// A pipeline of writes that each wait for the disk can run for seconds. Its
	// client must not take that for a dead server.
	flushEvery = 100 * time.Millisecond
	// Longest line accepted from a client that has not authenticated.
	unauthLine = 64 << 10
)

var (
	errShuttingDown = errors.New("server is shutting down")
	errLineTooLong  = errors.New("line too long")
)

// conn is one TCP client. Everything except interrupt runs on the goroutine that
// serves it; once the client subscribes, sub.out.run owns the write side.
type conn struct {
	srv     *Server
	raw     net.Conn // the socket; closing it never blocks
	nc      net.Conn // raw, or TLS over it
	r       *bufio.Reader
	w       *bufio.Writer
	id      uint64
	name    string
	authed  bool
	quit    bool
	sub     *subscriber // nil until the first SUBSCRIBE
	subDone chan struct{}
	buf     respBuf // reply under construction
	flushed time.Time
}

func (s *Server) startConn(raw net.Conn) {
	s.mu.Lock()
	if s.closing || len(s.conns) >= s.cfg.MaxClients {
		full := !s.closing
		s.mu.Unlock()
		// Closed without a message: the protocol is not known yet, and a line
		// client would take a RESP error for a value.
		raw.Close()
		if full {
			s.stats.reject(s.log, "TCP")
		}
		return
	}
	c := &conn{srv: s, raw: raw, nc: raw, id: s.stats.connections.Add(1), authed: s.cfg.AuthToken == ""}
	if s.cfg.TLS != nil {
		c.nc = tls.Server(raw, s.cfg.TLS)
	}
	c.r = bufio.NewReaderSize(connReader{c}, connBufferSize)
	c.w = bufio.NewWriterSize(&deadlineWriter{c.nc, s.cfg.WriteTimeout}, connBufferSize)
	s.conns[c] = struct{}{}
	s.background.Add(1)
	s.mu.Unlock()
	s.stats.clients.Add(1)
	go c.serve()
}

func (c *conn) serve() {
	s := c.srv
	defer func() {
		c.nc.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.stats.clients.Add(-1)
		s.background.Done()
	}()
	defer c.finishWrites()
	defer s.recovered("connection")

	if t, ok := c.nc.(*tls.Conn); ok {
		ctx, cancel := context.WithTimeout(s.ctx, handshakeTimeout)
		err := t.HandshakeContext(ctx)
		cancel()
		if err != nil {
			s.log.Debug("TLS handshake failed", "addr", c.addr(), "error", err)
			return
		}
	}
	first, err := c.r.Peek(1)
	if err != nil {
		return
	}
	if first[0] == '*' {
		c.serveRESP()
	} else {
		c.serveLines()
	}
}

func (c *conn) addr() string { return c.raw.RemoteAddr().String() }

// finishWrites sends what is still queued.
func (c *conn) finishWrites() {
	if c.sub == nil {
		c.w.Flush()
		return
	}
	c.srv.broker.drop(c.sub)
	c.sub.out.close()
	<-c.subDone
}

// interrupt makes the connection end after the command it is running.
// s.closing is already set, which connReader checks after setting a deadline, so
// the deadline set here cannot be lost.
func (c *conn) interrupt() { c.raw.SetReadDeadline(time.Unix(1, 0)) }

// connReader flushes replies before every read that may block. Replies to a
// pipeline are therefore batched, yet never held back while waiting for input.
// send flushes them too when a pipeline runs for longer than flushEvery.
type connReader struct{ c *conn }

func (r connReader) Read(p []byte) (int, error) {
	c := r.c
	if c.sub == nil {
		if err := c.w.Flush(); err != nil {
			return 0, err
		}
		c.flushed = time.Now()
	}
	if idle := c.srv.cfg.IdleTimeout; idle > 0 {
		var deadline time.Time
		if c.sub == nil || c.srv.subscriptionCount(c.sub) == 0 {
			deadline = time.Now().Add(idle)
		}
		c.raw.SetReadDeadline(deadline)
	}
	if c.srv.ctx.Err() != nil {
		return 0, errShuttingDown
	}
	return c.nc.Read(p)
}

func (s *Server) subscriptionCount(sub *subscriber) int {
	s.broker.mu.RLock()
	defer s.broker.mu.RUnlock()
	return len(sub.channels)
}

// deadlineWriter fails when the peer accepts no data for the timeout. Large
// writes are split so that a slow but live peer is not cut off.
type deadlineWriter struct {
	nc      net.Conn
	timeout time.Duration
}

func (w *deadlineWriter) Write(p []byte) (int, error) {
	const chunk = 64 << 10
	written := 0
	for {
		w.nc.SetWriteDeadline(time.Now().Add(w.timeout))
		n, err := w.nc.Write(p[written:min(len(p), written+chunk)])
		written += n
		if err != nil || written == len(p) {
			return written, err
		}
	}
}

// send queues a reply. p may be reused afterwards.
func (c *conn) send(p []byte) {
	if c.sub != nil {
		c.sub.out.reply(bytes.Clone(p))
		return
	}
	_, err := c.w.Write(p)
	if now := time.Now(); err == nil && now.Sub(c.flushed) > flushEvery {
		err = c.w.Flush()
		c.flushed = now
	}
	if err != nil {
		c.quit = true
	}
}

// subscriber returns the connection's subscriber, switching its output to a
// queue first if necessary.
func (c *conn) subscriber(resp bool) *subscriber {
	if c.sub == nil {
		c.w.Flush() // a failure is sticky and ends run below
		c.sub = &subscriber{
			out:      newOutbox(c.srv.cfg.SubscriberQueueBytes, func() { c.raw.Close() }),
			resp:     resp,
			addr:     c.addr(),
			channels: make(map[string]struct{}),
		}
		c.subDone = make(chan struct{})
		go func() {
			defer close(c.subDone)
			c.sub.out.run(c.w)
		}()
	}
	return c.sub
}

// hangUp reports a fatal error so that the client can read it: closing a socket
// with unread input would reset it and discard the message.
func (c *conn) hangUp(msg string) {
	c.send([]byte(msg))
	c.finishWrites()
	if half, ok := c.nc.(interface{ CloseWrite() error }); ok && half.CloseWrite() == nil {
		c.raw.SetReadDeadline(time.Now().Add(time.Second))
		io.Copy(io.Discard, c.nc)
	}
}

func (c *conn) serveLines() {
	s := c.srv
	session := &lineSession{addr: c.addr(), authed: c.authed, conn: c}
	for !c.quit {
		limit := unauthLine
		if session.authed {
			limit = s.maxLine()
		}
		line, err := readLine(c.r, limit)
		if errors.Is(err, errLineTooLong) {
			if session.authed {
				c.hangUp("ERR line too long\n")
			} else {
				c.hangUp("ERR NOAUTH Authentication required\n")
			}
			return
		}
		if err != nil {
			return
		}
		if c.sub != nil {
			c.sub.out.waitForSpace()
		}
		if reply, ok := s.execLine(session, line); ok {
			c.send([]byte(reply + "\n"))
		}
	}
}

// maxLine leaves room for the command, a TTL and separators.
func (s *Server) maxLine() int { return s.cfg.MaxKeyBytes + s.cfg.MaxValueBytes + 128 }

// readLine reads up to and including a newline. Like v2.1 it ignores an
// unterminated line at the end of the stream, which may be a cut-off command.
func readLine(r *bufio.Reader, limit int) (string, error) {
	var long []byte
	for {
		part, err := r.ReadSlice('\n')
		if len(long)+len(part) > limit+2 { // CRLF does not count
			return "", errLineTooLong
		}
		if err == nil && long == nil {
			return string(part), nil
		}
		long = append(long, part...)
		if err == nil {
			return string(long), nil
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return "", err
		}
	}
}

func (c *conn) serveRESP() {
	s := c.srv
	for !c.quit {
		// Twice the value limit, so that a value slightly too large gets an
		// ordinary error from the engine instead of a closed connection.
		bulk := 2 * max(s.cfg.MaxValueBytes, s.cfg.MaxKeyBytes)
		limits := respLimits{maxRESPArgs, bulk, max(maxRequestBytes, 2*int64(bulk))}
		if !c.authed {
			limits = respLimits{unauthArgs, unauthBulk, unauthArgs * (unauthBulk + argOverhead)}
		}
		args, err := readCommand(c.r, limits)
		var malformed protocolError
		if errors.As(err, &malformed) {
			c.buf = c.buf[:0]
			c.buf.fail("ERR " + malformed.Error())
			c.hangUp(string(c.buf))
			return
		}
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		if c.sub != nil {
			c.sub.out.waitForSpace()
		}
		c.buf = c.buf[:0]
		c.execRESP(args)
		if len(c.buf) > 0 {
			c.send(c.buf)
		}
		if cap(c.buf) > 64<<10 {
			c.buf = nil
		}
	}
}

// recovered stops a panic from taking the process down. Use it with defer.
func (s *Server) recovered(where string) {
	if r := recover(); r != nil {
		s.stats.panics.Add(1)
		s.log.Error("panic", "in", where, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	}
}
