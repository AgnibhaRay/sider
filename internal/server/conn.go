package server

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const (
	connBufferSize   = 8 << 10
	handshakeTimeout = 10 * time.Second
	// A pipeline of writes that each wait for the disk can run for seconds. Its
	// client must not take that for a dead server.
	flushEvery = 100 * time.Millisecond
	// Longest line, HTTP body or RESP command accepted from a client that has not
	// authenticated.
	unauthLine = 16 << 10
	// The first byte of a TLS connection.
	tlsHandshake = 0x16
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
	socket  socket   // raw again
	peer    string   // its address
	nc      net.Conn // raw, or TLS over it
	r       *bufio.Reader
	w       *bufio.Writer // over out
	out     *replyWriter
	id      uint64
	name    string
	authed  bool
	authBy  time.Time     // when to give up on a client that has not authenticated
	waiting *list.Element // in srv.unauthed, or nil; guarded by srv.mu
	timed   bool          // a read deadline is set
	quit    bool
	sub     *subscriber // nil until the first SUBSCRIBE
	subDone chan struct{}
	// The arguments of REPLICATE. After that the connection belongs to a replica.
	replicate []string
	released  bool

	buf    respBuf   // reply under construction
	op     engine.Op // of the command that is being run
	batch  *batch    // of commands that have not been run yet, or nil
	filled bool      // the last read got as much as it asked for
	now    time.Time // when the last command ended; zero if the client has been waited for since
	oldest time.Time // since when there are replies in w
}

func (s *Server) startConn(raw net.Conn) {
	s.mu.Lock()
	full := !s.closing && len(s.conns) >= s.cfg.MaxClients
	if oldest := s.unauthed.Front(); full && oldest != nil {
		// Anyone can open connections; only clients can authenticate. Those who
		// have not may not keep the others out.
		c := s.unauthed.Remove(oldest).(*conn)
		c.waiting = nil
		delete(s.conns, c)
		s.stats.reject(s.log, "TCP") // before the client can notice
		c.raw.Close()
		full = false
	}
	if s.closing || full {
		s.mu.Unlock()
		if full {
			s.stats.reject(s.log, "TCP")
		}
		// Closed without a message: the protocol is not known yet, and a line
		// client would take a RESP error for a value.
		raw.Close()
		return
	}
	c := &conn{
		srv: s, raw: raw, nc: raw, peer: raw.RemoteAddr().String(),
		id: s.stats.connections.Add(1), authed: s.cfg.AuthToken == "",
	}
	c.socket.init(raw)
	if !c.authed {
		c.authBy = time.Now().Add(s.authTimeout)
		c.waiting = s.unauthed.PushBack(c)
	}
	if s.cfg.TLS != nil {
		c.nc = tls.Server(raw, s.cfg.TLS)
	}
	c.r = bufio.NewReaderSize(connReader{c}, connBufferSize)
	c.out = &replyWriter{c: c}
	c.w = bufio.NewWriterSize(c.out, connBufferSize)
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
		c.release()
	}()
	defer c.finishWrites()
	defer s.recovered("connection", "")

	if t, ok := c.nc.(*tls.Conn); ok {
		ctx, cancel := context.WithTimeout(s.ctx, handshakeTimeout)
		err := t.HandshakeContext(ctx)
		cancel()
		if err != nil {
			s.log.Debug("TLS handshake failed", "addr", c.peer, "error", err)
			return
		}
	}
	for {
		first, err := c.r.Peek(1)
		if err != nil {
			return
		}
		switch first[0] {
		case '\r', '\n': // means nothing in either protocol
			c.r.Discard(1)
			continue
		case '*':
			if c.serveRESP(); c.replicate != nil {
				c.serveReplica()
			}
		case tlsHandshake:
			// Not only a mistake: a web server can put commands in the session
			// ticket that a browser repeats in its first message, in clear text.
			s.log.Warn("closed a connection that speaks TLS to a port without TLS", "addr", c.peer)
		default:
			c.serveLines()
		}
		return
	}
}

// release makes the connection no longer count as a client.
func (c *conn) release() {
	if c.released {
		return
	}
	c.released = true
	s := c.srv
	s.mu.Lock()
	delete(s.conns, c)
	c.leaveWaitingLocked()
	s.mu.Unlock()
	s.stats.clients.Add(-1)
	s.background.Done()
}

// authenticated lifts the restrictions on clients that have not authenticated.
func (c *conn) authenticated() {
	c.authed = true
	c.srv.mu.Lock()
	defer c.srv.mu.Unlock()
	c.leaveWaitingLocked()
}

func (c *conn) leaveWaitingLocked() {
	if c.waiting != nil {
		c.srv.unauthed.Remove(c.waiting)
		c.waiting = nil
	}
}

// finishWrites sends what is still queued.
func (c *conn) finishWrites() {
	if c.sub == nil {
		c.w.Flush()
		c.out.drain()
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

// connReader commits waiting writes and flushes replies before every read that may
// block. Both are therefore batched for a pipeline, yet never held back while
// waiting for input. send flushes replies too when a pipeline runs for longer than
// flushEvery.
type connReader struct{ c *conn }

func (r connReader) Read(p []byte) (int, error) {
	c := r.c
	if c.batch != nil {
		if n := c.readAhead(p); n > 0 {
			c.filled = n == len(p)
			return n, nil
		}
		if c.commit(); c.quit {
			return 0, errShuttingDown
		}
	}
	c.now = time.Time{}
	if c.sub == nil {
		if err := c.flush(); err != nil {
			return 0, err
		}
	}
	for {
		var deadline time.Time
		receiving := false
		if !c.authed {
			deadline = c.authBy
		} else if idle := c.srv.cfg.IdleTimeout; idle > 0 && (c.sub == nil || c.srv.subscriptionCount(c.sub) == 0) {
			deadline = time.Now().Add(idle)
			receiving = c.receiving()
		}
		if c.timed || !deadline.IsZero() {
			c.raw.SetReadDeadline(deadline)
			c.timed = !deadline.IsZero()
		}
		if c.srv.ctx.Err() != nil {
			return 0, errShuttingDown
		}
		n, err := c.nc.Read(p)
		c.filled = n == len(p)
		// A client that was still being sent replies has not been idle for long
		// enough. One that does not read them is cut off by the write timeout.
		if n == 0 && receiving && errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		return n, err
	}
}

// receiving reports whether replies are waiting for the client to read them.
func (c *conn) receiving() bool {
	queue := c.out.queue
	if c.sub != nil {
		queue = c.sub.out
	}
	return queue != nil && queue.pending()
}

// flush sends the replies so far. Commands that may take long do so first, for
// earlier replies in a pipeline not to wait for them.
func (c *conn) flush() error {
	if c.sub != nil {
		return nil // its queue is always being sent
	}
	return c.w.Flush()
}

func (s *Server) subscriptionCount(sub *subscriber) int {
	s.broker.mu.RLock()
	defer s.broker.mu.RUnlock()
	return len(sub.channels)
}

const (
	// How long a write may hold up the connection before a goroutine takes over.
	writePatience = 10 * time.Millisecond
	// Replies that may wait for a client that is not reading them. Until then its
	// commands are still run.
	maxQueuedReplies = 64 << 20
)

// replyWriter writes to the client. Many clients send a whole pipeline before
// they read the first reply. If the server stopped reading as soon as a write
// blocks, neither side would ever continue. So from the first write that does not
// go through at once, a goroutine writes and replies queue up.
type replyWriter struct {
	c      *conn
	queue  *outbox // nil while writes go through
	done   chan struct{}
	direct bool // never queue
}

func (w *replyWriter) Write(p []byte) (int, error) {
	if w.direct {
		return patientWriter{w.c}.Write(p)
	}
	if w.queue == nil {
		sent := 0
		// A TLS connection is unusable after a write that timed out.
		if w.c.nc == w.c.raw {
			if sent = w.c.socket.write(p); sent == len(p) {
				return sent, nil
			}
			w.c.raw.SetWriteDeadline(time.Now().Add(writePatience))
			n, err := w.c.raw.Write(p[sent:])
			if sent += n; !errors.Is(err, os.ErrDeadlineExceeded) {
				w.c.raw.SetWriteDeadline(time.Time{}) // for socket.write
				return sent, err
			}
		}
		w.queue = newOutbox(maxQueuedReplies, func() { w.c.raw.Close() })
		w.done = make(chan struct{})
		go func() {
			defer close(w.done)
			w.queue.run(bufio.NewWriterSize(patientWriter{w.c}, connBufferSize))
		}()
		w.queue.reply(bytes.Clone(p[sent:]))
		return len(p), nil
	}
	w.queue.reply(bytes.Clone(p))
	return len(p), nil
}

// waitForSpace waits until no more than limit bytes are queued. It returns false
// if the connection has been cut.
func (w *replyWriter) waitForSpace(limit int) bool {
	return w.queue == nil || w.queue.waitUntil(limit)
}

// drain waits until everything has been sent, or cannot be. Later writes wait for
// the client.
func (w *replyWriter) drain() {
	w.direct = true
	if w.queue != nil {
		w.queue.close()
		<-w.done
	}
}

// patientWriter waits for the client, but reports one that is stuck.
type patientWriter struct{ c *conn }

func (w patientWriter) Write(p []byte) (int, error) {
	s := w.c.srv
	n, err := (&deadlineWriter{w.c.nc, s.cfg.WriteTimeout}).Write(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		s.stats.stuckClients.Add(1)
		s.log.Warn("closing a connection whose client does not read its replies", "addr", w.c.peer)
	}
	return n, err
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

// waitForSpace holds up the next command while too many replies are queued. It
// returns false if the connection has been cut.
func (c *conn) waitForSpace() bool {
	if c.sub != nil {
		return c.sub.out.waitForSpace()
	}
	limit := maxQueuedReplies
	if !c.authed {
		limit = unauthLine
	}
	return c.out.waitForSpace(limit)
}

// send queues the reply to a command that ended at c.now. p may be reused
// afterwards.
func (c *conn) send(p []byte) {
	if c.sub != nil {
		c.sub.out.reply(bytes.Clone(p))
		return
	}
	if c.w.Buffered() == 0 {
		c.oldest = c.now
	}
	_, err := c.w.Write(p)
	if err == nil && c.now.Sub(c.oldest) > flushEvery {
		err = c.w.Flush()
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
		c.out.drain()
		c.sub = &subscriber{
			out:      newOutbox(c.srv.cfg.SubscriberQueueBytes, func() { c.raw.Close() }),
			resp:     resp,
			addr:     c.peer,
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
	session := &lineSession{addr: c.peer, authed: c.authed, conn: c}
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
		if !c.waitForSpace() {
			return
		}
		if reply, ok := s.execLine(session, line); ok {
			c.now = time.Now()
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
	commands := commandReader{r: c.r}
	defer commands.release()
	defer c.commit()
	for !c.quit {
		// Twice the value limit, so that a value slightly too large gets an
		// ordinary error from the engine instead of a closed connection.
		bulk := 2 * max(s.cfg.MaxValueBytes, s.cfg.MaxKeyBytes)
		limits := respLimits{maxRESPArgs, bulk, max(maxRequestBytes, 2*int64(bulk))}
		if !c.authed {
			limits = respLimits{unauthArgs, unauthBulk, unauthLine + unauthArgs*argOverhead}
		}
		if c.batch == nil {
			if commands.rewind(); c.r.Buffered() == 0 {
				commands.release() // an idle connection should not hold memory
			}
		}
		args, err := commands.read(limits)
		var malformed protocolError
		if errors.As(err, &malformed) {
			c.commit()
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
		if !c.waitForSpace() {
			return
		}
		c.execRESP(args)
	}
}

// recovered stops a panic from taking the process down. Use it with defer.
func (s *Server) recovered(where, what string) {
	if r := recover(); r != nil {
		s.stats.panics.Add(1)
		s.log.Error("panic", "in", strings.TrimSpace(where+" "+what), "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	}
}
