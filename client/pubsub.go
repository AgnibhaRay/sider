package client

import (
	"context"
	"errors"
	"time"
)

// MessageKind says what a Message is about.
type MessageKind int

const (
	// KindMessage carries a published payload.
	KindMessage MessageKind = iota
	// KindResync means the subscription is now live, for the first time or after
	// an interruption. Anything published before this point may have been missed,
	// so load the current state now.
	KindResync
	// KindDown means the subscription is not live and Err says why. Nothing will
	// arrive until the next KindResync, so fall back to polling. It is sent once
	// per interruption.
	KindDown
)

// Message is one event from a Subscription.
type Message struct {
	Kind    MessageKind
	Channel string // KindMessage only
	Payload []byte // KindMessage only
	Err     error  // KindDown only
}

// Subscription receives messages on its own connection.
type Subscription struct {
	c        *Client
	ctx      context.Context
	cancel   context.CancelFunc
	channels []string
	msgs     chan Message
	done     chan struct{}
	live     bool // owned by run
}

// Subscribe starts a subscription that lasts until ctx is done or Close is
// called. It returns at once and connects in the background, also when the
// server is down; the first message is KindResync or KindDown. It reconnects
// after every failure.
//
// Delivery is at most once. A consumer that must not act on old state has to
// refetch that state on KindResync. A consumer that falls far behind is
// disconnected by the server, which also ends in a KindResync.
func (c *Client) Subscribe(ctx context.Context, channels ...string) (*Subscription, error) {
	if len(channels) == 0 {
		return nil, errors.New("sider: Subscribe needs at least one channel")
	}
	ctx, cancel := context.WithCancel(ctx)
	s := &Subscription{
		c:        c,
		ctx:      ctx,
		cancel:   cancel,
		channels: append([]string{}, channels...),
		msgs:     make(chan Message, 64),
		done:     make(chan struct{}),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ctx.Err() != nil {
		cancel()
		return nil, ErrClosed
	}
	c.subs[s] = struct{}{}
	go s.run()
	return s, nil
}

// Messages returns the event channel. It is closed when the subscription ends.
func (s *Subscription) Messages() <-chan Message { return s.msgs }

// Close ends the subscription and waits for its goroutine. It may be called more
// than once and does not require Messages to be drained.
func (s *Subscription) Close() error {
	s.cancel()
	<-s.done
	return nil
}

func (s *Subscription) run() {
	defer func() {
		s.cancel()
		s.c.mu.Lock()
		delete(s.c.subs, s)
		s.c.mu.Unlock()
		close(s.msgs)
		close(s.done)
	}()
	backoff := s.c.backoffMin
	reported := false
	for {
		started := time.Now()
		s.live = false
		err := s.session()
		if s.ctx.Err() != nil {
			return
		}
		if s.live || !reported {
			if !s.send(Message{Kind: KindDown, Err: s.c.wrapError(s.ctx, err, nil)}) {
				return
			}
			reported = true
		}
		// A server that accepts and then drops us must not cause a storm of
		// reconnects, each followed by a refetch, so only a session that lasted
		// resets the backoff.
		if s.live && time.Since(started) >= s.c.backoffMax {
			backoff = s.c.backoffMin
		}
		if !s.c.sleep(s.ctx, jitter(backoff)) {
			return
		}
		backoff = min(2*backoff, s.c.backoffMax)
	}
}

func (s *Subscription) send(m Message) bool {
	select {
	case s.msgs <- m:
		return true
	case <-s.ctx.Done():
		return false
	}
}

// session runs one connection until it fails.
func (s *Subscription) session() error {
	cn, err := s.c.dial(s.ctx)
	if err != nil {
		return err
	}
	defer s.c.discard(cn)
	defer context.AfterFunc(s.ctx, func() { cn.raw.Close() })()

	cn.ctx = s.ctx
	if _, err := cn.write(appendCommand(nil, args("SUBSCRIBE", s.channels...))); err != nil {
		return err
	}
	confirmed := 0
	for {
		if s.live {
			if err := s.awaitData(cn); err != nil {
				return err
			}
		}
		r, err := readReply(cn.br, 0)
		if err != nil {
			return err
		}
		switch {
		case r.kind == '-':
			return ServerError(r.str)
		case r.kind == '+' && string(r.str) == "PONG":
			continue
		case r.kind != '*' || len(r.arr) == 0:
			return wrongType(r)
		}
		switch event := string(r.arr[0].str); {
		case event == "pong":
		case event == "subscribe" && !s.live:
			if confirmed++; confirmed == len(s.channels) {
				s.live = true
				if !s.send(Message{Kind: KindResync}) {
					return s.ctx.Err()
				}
			}
		case event == "message" && len(r.arr) == 3 && r.arr[1].kind == '$' && r.arr[2].kind == '$':
			if !s.send(Message{Channel: string(r.arr[1].str), Payload: r.arr[2].str}) {
				return s.ctx.Err()
			}
		default:
			return protocolError("unexpected pub/sub event %.64q", event)
		}
	}
}

// awaitData waits for the start of the next event. After a quiet period it sends
// a PING, because a server that vanished without closing the connection looks
// exactly like one with nothing to say. It peeks so that a timeout never splits
// an event.
func (s *Subscription) awaitData(cn *conn) error {
	cn.readWait = s.c.pingInterval
	_, err := cn.br.Peek(1)
	cn.readWait = s.c.opts.ReadTimeout
	if err == nil || !isTimeout(err) || s.ctx.Err() != nil {
		return err
	}
	if _, err := cn.write(appendCommand(nil, args("PING"))); err != nil {
		return err
	}
	_, err = cn.br.Peek(1)
	return err
}
