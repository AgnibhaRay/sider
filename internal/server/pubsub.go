package server

import (
	"bufio"
	"strings"
	"sync"
	"sync/atomic"
)

// outbox is the bounded outbound queue of a connection that subscribes or does
// not read its replies at once. One goroutine (run) writes it to the network, so
// a publisher never waits for a subscriber's socket.
type outbox struct {
	abort func() // closes the socket; must not block
	limit int

	mu     sync.Mutex
	change *sync.Cond
	queue  [][]byte
	size   int // bytes queued or being written
	closed bool
}

const frameOverhead = 64

func newOutbox(limit int, abort func()) *outbox {
	o := &outbox{limit: limit, abort: abort}
	o.change = sync.NewCond(&o.mu)
	return o
}

type pushResult int

const (
	pushed pushResult = iota
	pushClosed
	pushOverflow // reported once; the connection has been cut
)

// push queues a published message without blocking. A connection that is too far
// behind is cut. A frame larger than the limit is still accepted when nothing
// else is waiting, otherwise it could never be delivered.
func (o *outbox) push(frame []byte) pushResult {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return pushClosed
	}
	if o.size > 0 && o.size+len(frame)+frameOverhead > o.limit {
		o.closed = true
		o.queue = nil
		o.change.Broadcast()
		o.abort()
		return pushOverflow
	}
	o.add(frame)
	return pushed
}

// reply queues the connection's own command replies. It never drops; the
// connection's reader calls waitForSpace before each command instead.
func (o *outbox) reply(frame []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.closed {
		o.add(frame)
	}
}

func (o *outbox) add(frame []byte) {
	o.queue = append(o.queue, frame)
	o.size += len(frame) + frameOverhead
	o.change.Broadcast()
}

func (o *outbox) waitForSpace() bool { return o.waitUntil(o.limit / 2) }

// waitUntil waits until at most size bytes are waiting. It returns false if the
// outbox is closed.
func (o *outbox) waitUntil(size int) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for !o.closed && o.size > size {
		o.change.Wait()
	}
	return !o.closed
}

// pending reports whether anything is queued or being written.
func (o *outbox) pending() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return !o.closed && o.size > 0
}

// close lets run finish what is queued and return.
func (o *outbox) close() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closed = true
	o.change.Broadcast()
}

func (o *outbox) run(w *bufio.Writer) {
	for {
		o.mu.Lock()
		for len(o.queue) == 0 && !o.closed {
			o.change.Wait()
		}
		batch := o.queue
		o.queue = nil
		o.mu.Unlock()
		if len(batch) == 0 {
			return
		}

		written := 0
		var err error
		for _, frame := range batch {
			written += len(frame) + frameOverhead
			if _, err = w.Write(frame); err != nil {
				break
			}
		}
		if err == nil {
			err = w.Flush()
		}

		o.mu.Lock()
		o.size -= written
		if err != nil {
			o.closed = true
			o.queue = nil
			o.abort()
		}
		o.change.Broadcast()
		o.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// subscriber is a connection's membership in the broker.
type subscriber struct {
	out      *outbox
	resp     bool // RESP framing rather than the line protocol
	addr     string
	channels map[string]struct{} // guarded by broker.mu
}

// broker fans messages out to subscribers of both protocols. Delivery is at most
// once and in memory. Enqueueing happens under the read lock and never blocks,
// so messages from one publisher reach each subscriber in the order published.
//
// The line protocol cannot represent CR or LF inside a message. Such a message
// is not delivered to line subscribers (delivering it would let a publisher
// forge extra lines) and they are left out of the count the publisher receives.
// RESP subscribers get it intact.
type broker struct {
	mu       sync.RWMutex
	channels map[string]map[*subscriber]struct{}

	onSlow          func(*subscriber)
	published       atomic.Uint64
	delivered       atomic.Uint64
	slowDropped     atomic.Uint64
	unrepresentable atomic.Uint64
}

func newBroker(onSlow func(*subscriber)) *broker {
	return &broker{channels: make(map[string]map[*subscriber]struct{}), onSlow: onSlow}
}

// subscribe registers sub and queues the confirmation built by confirm, which is
// given the subscriber's channel count. Both happen under the lock so that no
// message can overtake the confirmation.
func (b *broker) subscribe(sub *subscriber, channel string, confirm func(count int) []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.channels[channel] == nil {
		b.channels[channel] = make(map[*subscriber]struct{})
	}
	b.channels[channel][sub] = struct{}{}
	sub.channels[channel] = struct{}{}
	sub.out.reply(confirm(len(sub.channels)))
}

func (b *broker) unsubscribe(sub *subscriber, channel string, confirm func(count int) []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.remove(sub, channel)
	sub.out.reply(confirm(len(sub.channels)))
}

func (b *broker) drop(sub *subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for channel := range sub.channels {
		b.remove(sub, channel)
	}
}

func (b *broker) remove(sub *subscriber, channel string) {
	delete(sub.channels, channel)
	if members, ok := b.channels[channel]; ok {
		delete(members, sub)
		if len(members) == 0 {
			delete(b.channels, channel)
		}
	}
}

// subscriptions returns the channels sub is in.
func (b *broker) subscriptions(sub *subscriber) []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(sub.channels))
	for channel := range sub.channels {
		names = append(names, channel)
	}
	return names
}

// publish returns how many subscribers the message was queued for.
func (b *broker) publish(channel, message string) int {
	b.published.Add(1)
	oneLine := !strings.ContainsAny(channel, "\r\n") && !strings.ContainsAny(message, "\r\n")
	var lineFrame, respFrame []byte
	count := 0

	b.mu.RLock()
	defer b.mu.RUnlock()
	for sub := range b.channels[channel] {
		var frame []byte
		if sub.resp {
			if respFrame == nil {
				respFrame = pushFrame("message", channel, message)
			}
			frame = respFrame
		} else {
			if !oneLine {
				b.unrepresentable.Add(1)
				continue
			}
			if lineFrame == nil {
				lineFrame = []byte("MESSAGE " + channel + " " + message + "\n")
			}
			frame = lineFrame
		}
		switch sub.out.push(frame) {
		case pushed:
			count++
		case pushOverflow:
			b.slowDropped.Add(1)
			b.onSlow(sub)
		}
	}
	b.delivered.Add(uint64(count))
	return count
}

func (b *broker) counts() (channels, subscriptions int) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, members := range b.channels {
		subscriptions += len(members)
	}
	return len(b.channels), subscriptions
}

func pushFrame(kind, channel, message string) []byte {
	b := make(respBuf, 0, len(kind)+len(channel)+len(message)+48)
	b.array(3)
	b.bulkString(kind)
	b.bulkString(channel)
	b.bulkString(message)
	return b
}
