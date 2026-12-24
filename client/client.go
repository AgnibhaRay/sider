// Package client is the Go client for Sider. It speaks RESP2, so keys and
// values may hold any bytes.
//
// Sider is a cache, message bus and lease service. Callers must keep working
// when it is unreachable: give every call a context with a short timeout and
// fall back to the source of truth on any error other than ErrNil.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"time"
)

var (
	// ErrNil means the key does not exist.
	ErrNil = errors.New("sider: key not found")
	// ErrClosed means Close was called on the client.
	ErrClosed = errors.New("sider: client is closed")
)

const (
	maxIdleTime     = 5 * time.Minute
	retryBackoffMin = 10 * time.Millisecond
	retryBackoffMax = 200 * time.Millisecond
)

// Options configures New. Every field except Addr may be left zero.
type Options struct {
	Addr  string      // host:port
	Token string      // sent with AUTH on every connection
	TLS   *tls.Config // nil means plain TCP, which exposes the token to the network

	PoolSize     int           // most connections used by commands at once; default 10
	DialTimeout  time.Duration // connect, TLS and AUTH together; default 2s
	ReadTimeout  time.Duration // longest silence while waiting for a reply; default 5s
	WriteTimeout time.Duration // longest time without progress while sending; default 5s

	// MaxRetries is how often a command is repeated after a connection failure;
	// default 2, negative for none. A command that may have reached the server is
	// repeated only if running it twice has the same effect and the same reply.
	// Timeouts are never retried.
	MaxRetries int
}

// Client is a connection pool. It is safe for concurrent use.
type Client struct {
	opts   Options
	ctx    context.Context // done once Close is called
	cancel context.CancelFunc
	slots  chan struct{} // one element per connection in use by a command

	pingInterval time.Duration // subscriptions; shortened by tests
	backoffMin   time.Duration
	backoffMax   time.Duration

	mu   sync.Mutex
	idle []*conn // oldest first
	open map[*conn]struct{}
	subs map[*Subscription]struct{}
}

// New returns a client. It checks the options but does not connect, so it
// succeeds while the server is down. Use Ping to test the connection.
func New(opts Options) (*Client, error) {
	host, _, err := net.SplitHostPort(opts.Addr)
	if err != nil {
		return nil, fmt.Errorf("sider: invalid Addr: %w", err)
	}
	if opts.PoolSize < 0 || opts.DialTimeout < 0 || opts.ReadTimeout < 0 || opts.WriteTimeout < 0 {
		return nil, errors.New("sider: PoolSize and timeouts must not be negative")
	}
	if opts.PoolSize == 0 {
		opts.PoolSize = 10
	}
	if opts.DialTimeout == 0 {
		opts.DialTimeout = 2 * time.Second
	}
	if opts.ReadTimeout == 0 {
		opts.ReadTimeout = 5 * time.Second
	}
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = 5 * time.Second
	}
	if opts.MaxRetries == 0 {
		opts.MaxRetries = 2
	}
	if opts.TLS != nil {
		opts.TLS = opts.TLS.Clone()
		if opts.TLS.ServerName == "" {
			opts.TLS.ServerName = host
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		opts:         opts,
		ctx:          ctx,
		cancel:       cancel,
		slots:        make(chan struct{}, opts.PoolSize),
		pingInterval: 15 * time.Second,
		backoffMin:   100 * time.Millisecond,
		backoffMax:   5 * time.Second,
		open:         make(map[*conn]struct{}),
		subs:         make(map[*Subscription]struct{}),
	}, nil
}

// Close interrupts running commands, ends all subscriptions and closes every
// connection. Later calls return ErrClosed.
func (c *Client) Close() error {
	c.cancel()
	c.mu.Lock()
	conns, subs := c.open, make([]*Subscription, 0, len(c.subs))
	c.open, c.idle = make(map[*conn]struct{}), nil
	for s := range c.subs {
		subs = append(subs, s)
	}
	c.mu.Unlock()
	for cn := range conns {
		cn.raw.Close()
	}
	for _, s := range subs {
		s.Close()
	}
	return nil
}

func (c *Client) track(cn *conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		return false
	}
	c.open[cn] = struct{}{}
	return true
}

// discard closes the TCP connection directly: closing through TLS could block
// on a peer that has stopped reading.
func (c *Client) discard(cn *conn) {
	cn.raw.Close()
	c.mu.Lock()
	delete(c.open, cn)
	c.mu.Unlock()
}

func (c *Client) acquire(ctx context.Context) (*conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.ctx.Err() != nil {
		return nil, ErrClosed
	}
	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, ErrClosed
	}
	for {
		cn := c.popIdle()
		if cn == nil {
			break
		}
		if !cn.stale() {
			return cn, nil
		}
		c.discard(cn)
	}
	// The dial belongs to the client, not to the caller. A caller whose timeout is
	// too short for TCP, TLS and AUTH together gives up, but the next one finds the
	// connection. Until the dial ends it takes up a slot.
	type result struct {
		cn  *conn
		err error
	}
	dialled := make(chan result)
	go func() {
		cn, err := c.dial(c.ctx)
		select {
		case dialled <- result{cn, err}:
		case <-ctx.Done():
			if err != nil {
				<-c.slots
			} else {
				c.release(cn)
			}
		}
	}()
	select {
	case r := <-dialled:
		if r.err != nil {
			<-c.slots
			return nil, r.err
		}
		return r.cn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) popIdle() *conn {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.idle) == 0 {
		return nil
	}
	cn := c.idle[len(c.idle)-1]
	c.idle = c.idle[:len(c.idle)-1]
	return cn
}

func (c *Client) release(cn *conn) {
	defer func() { <-c.slots }()
	if cn.broken || cn.br.Buffered() > 0 {
		c.discard(cn)
		return
	}
	cn.lastUsed = time.Now()
	var expired *conn
	c.mu.Lock()
	if c.ctx.Err() == nil {
		c.idle = append(c.idle, cn)
		if time.Since(c.idle[0].lastUsed) > maxIdleTime {
			expired, c.idle = c.idle[0], c.idle[1:]
		}
	}
	c.mu.Unlock()
	if expired != nil {
		c.discard(expired)
	}
}

// exec runs n encoded commands on one connection, retrying when that is safe.
// quiet is the longest silence to accept while waiting for a reply.
func (c *Client) exec(ctx context.Context, buf []byte, n int, repeatable bool, quiet time.Duration, each func(int, reply) error) error {
	var last error
	for attempt := 0; ; attempt++ {
		sent, err := c.tryExec(ctx, buf, n, quiet, each)
		if err == nil {
			return nil
		}
		if contextErr(ctx) != nil || c.ctx.Err() != nil {
			return c.wrapError(ctx, err, last)
		}
		var refused ServerError
		if attempt >= c.opts.MaxRetries || (sent && !repeatable) || isTimeout(err) ||
			errors.Is(err, ErrProtocol) || errors.As(err, &refused) {
			return c.wrapError(ctx, err, nil)
		}
		last = err
		if !c.sleep(ctx, jitter(min(retryBackoffMin<<min(attempt, 10), retryBackoffMax))) {
			return c.wrapError(ctx, err, last)
		}
	}
}

func (c *Client) tryExec(ctx context.Context, buf []byte, n int, quiet time.Duration, each func(int, reply) error) (sent bool, err error) {
	cn, err := c.acquire(ctx)
	if err != nil {
		return false, err
	}
	defer c.release(cn)
	cn.readWait = quiet
	return cn.roundTrip(ctx, buf, n, each)
}

// wrapError makes the reason the caller can act on visible to errors.Is: its own
// context, or Close, rather than the I/O error they caused. last is the failure
// that was being retried, if any.
func (c *Client) wrapError(ctx context.Context, err, last error) error {
	var refused ServerError
	ctxErr := contextErr(ctx)
	switch {
	case ctxErr != nil && last != nil:
		return fmt.Errorf("sider: %w (last attempt: %v)", ctxErr, last)
	case ctxErr != nil:
		return fmt.Errorf("sider: %w", ctxErr)
	case c.ctx.Err() != nil:
		return ErrClosed
	case errors.Is(err, ErrProtocol), errors.As(err, &refused):
		return err
	}
	return fmt.Errorf("sider: %w", err)
}

// contextErr is ctx.Err, except that it also sees a deadline that has passed when
// the context's own timer has not fired yet. The net package watches the
// deadline separately and can fail first.
func contextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

// sleep reports whether the full time passed.
func (c *Client) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
	case <-c.ctx.Done():
	}
	return false
}

// jitter picks a time between half of d and d, so clients that failed together
// do not come back together.
func jitter(d time.Duration) time.Duration {
	return d/2 + rand.N(d/2+1)
}
