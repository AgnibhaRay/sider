package server

import (
	"bytes"
	"sync"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const (
	// The writes of a pipeline are committed together up to this many operations
	// or bytes.
	maxBatchOps   = 4096
	maxBatchBytes = 4 << 20

	maxPooledBatch = 1024 // operations
)

// replyFunc builds the reply to a command from the results of its operation.
type replyFunc func(c *conn, op *engine.Op)

// step is a command that has a reply, or waits for one in a batch. That cannot be
// sent before those of the steps ahead of it.
type step struct {
	reply    replyFunc // nil if text is the reply
	text     []byte
	cmd, key string
	start    time.Time
}

// batch is a part of a pipeline that is run together. There is one operation per
// step.
type batch struct {
	steps []step
	ops   []engine.Op
	bytes int
}

var batchPool = sync.Pool{New: func() any { return new(batch) }}

// next returns the operation of the step to be added.
func (b *batch) next() *engine.Op {
	b.ops = append(b.ops[:len(b.steps)], engine.Op{})
	return &b.ops[len(b.steps)]
}

func (b *batch) add(s step, args [][]byte) {
	b.steps = append(b.steps, s)
	for _, arg := range args {
		b.bytes += len(arg)
	}
}

func (b *batch) full() bool { return len(b.steps) >= maxBatchOps || b.bytes >= maxBatchBytes }

func (b *batch) release() {
	clear(b.steps)
	clear(b.ops)
	if cap(b.steps) <= maxPooledBatch {
		*b = batch{steps: b.steps[:0], ops: b.ops[:0]}
		batchPool.Put(b)
	}
}

// batched reports whether cmd can wait for the rest of the pipeline. A write
// always does: it is committed with those that have arrived behind it, by one
// sync. A read does so only behind a write, whose effect it has to see. If so,
// there is a batch that it can be added to.
func (c *conn) batched(cmd *command) bool {
	if cmd == nil || cmd.plan == nil || cmd.flags != "write" && c.batch == nil {
		return false
	}
	if c.batch != nil && c.batch.full() {
		if c.commit(); c.quit {
			return false
		}
	}
	if c.batch == nil {
		c.batch = batchPool.Get().(*batch)
	}
	return true
}

// readAhead gets more commands for the current batch if the client has already
// sent them. It never waits.
func (c *conn) readAhead(p []byte) int {
	// A client that sends one command at a time has nothing more to come, and
	// should not have to pay for the question.
	if len(c.batch.steps) < 2 && !c.filled || c.batch.full() {
		return 0
	}
	if c.nc != c.raw {
		return 0 // TLS; what the socket has is not what the client sent
	}
	return c.socket.read(p)
}

// commit runs the batch, if there is one, and sends the replies.
func (c *conn) commit() {
	b := c.batch
	if b == nil {
		return
	}
	c.batch = nil
	defer b.release()
	for done := 0; done < len(b.steps); {
		if done > 0 {
			// The next round may take long.
			if c.flush(); !c.waitForSpace() {
				c.quit = true
				return
			}
		}
		ops := b.ops[done:len(b.steps)]
		n, completed := len(ops), false
		func() {
			defer c.srv.recovered("pipeline", "")
			n = c.srv.store.Run(ops)
			completed = true
		}()
		c.now = time.Now()
		for i := range ops[:n] {
			s := &b.steps[done+i]
			c.buf = c.buf[:0]
			switch {
			case s.reply == nil:
				c.buf = append(c.buf, s.text...)
			case completed:
				s.reply(c, &ops[i])
			default:
				c.buf.fail("ERR internal error")
				c.quit = true
			}
			c.finish(s)
		}
		done += n
	}
}

// finish records the step whose reply is in c.buf, and sends that.
func (c *conn) finish(s *step) {
	status := "OK"
	if len(c.buf) > 0 && c.buf[0] == '-' {
		status = "ERR"
		if code, _, _ := bytes.Cut(c.buf[1:], []byte(" ")); string(code) != "ERR" {
			status = "ERR " + string(code)
		}
	}
	c.srv.observe(s.cmd, c.peer, s.key, status, "", c.now.Sub(s.start))
	if len(c.buf) > 0 {
		c.send(c.buf)
	}
	if cap(c.buf) > 64<<10 {
		c.buf = nil
	}
}

// Replies.

func replyEntry(c *conn, op *engine.Op) {
	if absent(op.Err) {
		c.buf.null()
	} else if c.check(op.Err) {
		c.buf.bulk(op.Entry.Value)
	}
}

func replyWritten(c *conn, op *engine.Op) {
	switch {
	case !c.check(op.Err):
	case op.OK:
		c.buf.simple("OK")
	default:
		c.buf.null()
	}
}

func replyOldValue(c *conn, op *engine.Op) {
	if c.check(op.Err) {
		c.bulkOrNull(op.Entry.Value, op.Entry.Key != "")
	}
}

func replyDone(c *conn, op *engine.Op) {
	if c.check(op.Err) {
		c.buf.simple("OK")
	}
}

func replyBool(c *conn, op *engine.Op) {
	if absent(op.Err) || c.check(op.Err) {
		c.buf.boolean(op.OK)
	}
}

func replyWasSet(c *conn, op *engine.Op) {
	if c.check(op.Err) {
		c.buf.boolean(op.OK)
	}
}

func replyNumber(c *conn, op *engine.Op) {
	if c.check(op.Err) {
		c.buf.integer(op.N)
	}
}

// found is lookup for a planned read.
func (c *conn) found(op *engine.Op) (found, ok bool) {
	if absent(op.Err) {
		return false, true
	}
	ok = c.check(op.Err)
	return ok, ok
}

func replyStrlen(c *conn, op *engine.Op) {
	if _, ok := c.found(op); ok {
		c.buf.integer(int64(len(op.Entry.Value)))
	}
}

func replyType(c *conn, op *engine.Op) {
	if found, ok := c.found(op); !ok {
		return
	} else if found {
		c.buf.simple("string")
	} else {
		c.buf.simple("none")
	}
}

func replyTTL(unit time.Duration) replyFunc {
	return func(c *conn, op *engine.Op) {
		found, ok := c.found(op)
		switch {
		case !ok:
		case !found:
			c.buf.integer(-2)
		case op.Entry.ExpiresAt.IsZero():
			c.buf.integer(-1)
		default:
			left := max(0, time.Until(op.Entry.ExpiresAt).Milliseconds())
			if unit == time.Second {
				left = (left + 500) / 1000 // rounded like Redis
			}
			c.buf.integer(left)
		}
	}
}
