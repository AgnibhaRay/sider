package client

import (
	"context"
	"errors"
	"time"
)

var errNotExecuted = errors.New("sider: pipeline has not been executed")

// Result is filled in when its pipeline runs.
type Result[T any] struct {
	val T
	err error
}

// Result returns what the matching Client method would have returned.
func (r *Result[T]) Result() (T, error) { return r.val, r.err }

// Pipeline collects commands and sends them together, saving round trips. The
// commands run in order but not as a transaction: others may run in between,
// and after a connection error some may have run. The writes share disk syncs, so
// that thousands take little longer than one. A server before 2.3 syncs each
// before the next, which can exceed ReadTimeout. It is not safe for concurrent
// use.
type Pipeline struct {
	c          *Client
	buf        []byte
	repeatable bool
	set        []func(reply) error
	fail       []func(error)
	err        error
}

// Pipeline returns an empty pipeline.
func (c *Client) Pipeline() *Pipeline { return &Pipeline{c: c, repeatable: true} }

func enqueue[T any](p *Pipeline, cmd command[T]) *Result[T] {
	res := &Result[T]{err: errNotExecuted}
	if cmd.err != nil && p.err == nil {
		p.err = cmd.err
	}
	p.buf = appendCommand(p.buf, cmd.args)
	p.repeatable = p.repeatable && cmd.repeatable
	p.set = append(p.set, func(r reply) error {
		res.val, res.err = cmd.read(r)
		return res.err
	})
	p.fail = append(p.fail, func(err error) {
		var zero T
		res.val, res.err = zero, err
	})
	return res
}

// The methods below queue the command of the same name on Client.

func (p *Pipeline) Get(key string) *Result[[]byte] { return enqueue(p, getCmd(key)) }

func (p *Pipeline) Set(key string, value []byte, opts SetOptions) *Result[bool] {
	return enqueue(p, setCmd(key, value, opts))
}

func (p *Pipeline) Del(keys ...string) *Result[int64] { return enqueue(p, delCmd(keys)) }

func (p *Pipeline) Exists(keys ...string) *Result[int64] { return enqueue(p, existsCmd(keys)) }

func (p *Pipeline) Incr(key string) *Result[int64] { return p.IncrBy(key, 1) }

func (p *Pipeline) IncrBy(key string, delta int64) *Result[int64] {
	return enqueue(p, incrByCmd(key, delta))
}

func (p *Pipeline) Expire(key string, ttl time.Duration) *Result[bool] {
	return enqueue(p, expireCmd(key, ttl))
}

func (p *Pipeline) Persist(key string) *Result[bool] { return enqueue(p, persistCmd(key)) }

func (p *Pipeline) TTL(key string) *Result[time.Duration] { return enqueue(p, ttlCmd(key)) }

func (p *Pipeline) Publish(channel string, payload []byte) *Result[int64] {
	return enqueue(p, publishCmd(channel, payload))
}

// Exec sends the queued commands and empties the pipeline. It returns the
// connection error, if any, or else the first command error other than ErrNil;
// each Result holds its own. If any command had invalid arguments nothing is
// sent.
func (p *Pipeline) Exec(ctx context.Context) error {
	q := *p
	*p = Pipeline{c: p.c, repeatable: true}
	if len(q.set) == 0 {
		return nil
	}
	received := 0
	err := q.err
	var first error
	if err == nil {
		err = q.c.exec(ctx, q.buf, len(q.set), q.repeatable, q.c.opts.ReadTimeout, func(i int, r reply) error {
			if i == 0 {
				first = nil // this may be a retry
			}
			err := q.set[i](r)
			if err != nil && !errors.Is(err, ErrNil) && first == nil {
				first = err
			}
			if fatal(err) != nil {
				return err
			}
			received = i + 1
			return nil
		})
	}
	if err != nil {
		for _, fail := range q.fail[received:] {
			fail(err)
		}
		return err
	}
	return first
}
