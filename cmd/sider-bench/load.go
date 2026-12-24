package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// load describes the work every workload does.
type load struct {
	clients   int
	pipeline  int
	valueSize int
	keyspace  int
	seed      uint64
	duration  time.Duration
	warmup    time.Duration
}

func key(i int) string { return fmt.Sprintf("sider-bench:%012d", i) }

// missingKey sorts between existing keys, so a server cannot rule it out by
// key range alone.
func missingKey(i int) string { return key(i) + "-" }

const readsPerTen = 8 // in the mixed workload

type measurement struct {
	latencies  histogram
	elapsed    time.Duration
	errors     uint64 // including those during warmup
	firstError error
}

func (m *measurement) fail(n int, err error) {
	m.errors += uint64(n)
	if m.firstError == nil {
		m.firstError = err
	}
}

// measure runs one workload. An operation counts if it was sent after the
// warmup and before the end; the elapsed time runs until the last of them
// completes. Latency is from sending a batch to receiving that reply.
func (l load) measure(ctx context.Context, t target, workload string) measurement {
	conns := make([]*conn, l.clients)
	defer func() {
		for _, c := range conns {
			if c != nil {
				c.close()
			}
		}
	}()
	var total measurement
	for i := range conns {
		c, err := dial(ctx, t)
		if err != nil {
			total.fail(1, fmt.Errorf("connect: %w", err))
			return total
		}
		conns[i] = c
	}

	from := time.Now().Add(l.warmup)
	until := from.Add(l.duration)
	parts := make([]measurement, l.clients)
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.client(ctx, c, workload, uint64(i), from, until, &parts[i])
		}()
	}
	wg.Wait()
	for i := range parts {
		p := &parts[i]
		total.latencies.merge(&p.latencies)
		total.elapsed = max(total.elapsed, p.elapsed)
		if p.errors > 0 {
			total.fail(int(p.errors), p.firstError)
		}
	}
	if total.latencies.n == 0 && total.errors == 0 {
		total.fail(1, errors.New("no operation completed; use a longer --duration"))
	}
	return total
}

// client works until the deadline or until its connection fails.
func (l load) client(ctx context.Context, c *conn, workload string, id uint64, from, until time.Time, m *measurement) {
	rng := rand.New(rand.NewPCG(l.seed, id))
	value := randomValue(rng, l.valueSize)
	ops := make([]string, l.pipeline)
	for ctx.Err() == nil {
		for i := range ops {
			ops[i] = workload
			if workload == "mixed" {
				ops[i] = "set"
				if rng.IntN(10) < readsPerTen {
					ops[i] = "get-hit"
				}
			}
			k := rng.IntN(l.keyspace)
			switch ops[i] {
			case "set":
				c.send("SET", key(k), value)
			case "get-hit":
				c.send("GET", key(k))
			case "get-miss":
				c.send("GET", missingKey(k))
			}
		}
		sent := time.Now()
		if !sent.Before(until) {
			return
		}
		if err := c.flush(); err != nil {
			m.fail(len(ops), err)
			return
		}
		for i, op := range ops {
			rep, err := c.read()
			if err != nil {
				m.fail(len(ops)-i, err)
				return
			}
			now := time.Now()
			if err := l.check(op, rep); err != nil {
				m.fail(1, err)
				continue
			}
			if !sent.Before(from) {
				m.latencies.record(now.Sub(sent))
				m.elapsed = now.Sub(from)
			}
		}
	}
}

// check rejects replies that are not what a working server would send, so that
// fast wrong answers do not count as throughput.
func (l load) check(op string, rep reply) error {
	switch {
	case rep.kind == '-':
		return fmt.Errorf("%s: %s", op, rep.data)
	case op == "set" && rep.kind == '+' && string(rep.data) == "OK",
		op == "get-hit" && rep.kind == '$' && !rep.null && len(rep.data) == l.valueSize,
		op == "get-miss" && rep.kind == '$' && rep.null:
		return nil
	case op == "get-hit" && rep.null:
		return errors.New("get-hit: the key is missing")
	}
	return fmt.Errorf("%s: unexpected reply of type %q and %d bytes", op, rep.kind, len(rep.data))
}

// randomValue is printable, and does not compress to nothing on servers that
// compress.
func randomValue(rng *rand.Rand, size int) string {
	const letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	b := make([]byte, size)
	for i := range b {
		b[i] = letters[rng.IntN(len(letters))]
	}
	return string(b)
}

const fillConns = 16

// fill writes every key once.
func (l load) fill(ctx context.Context, t target) error {
	value := randomValue(rand.New(rand.NewPCG(l.seed, 0)), l.valueSize)
	return l.forAllKeys(ctx, t, func(c *conn, k string) { c.send("SET", k, value) })
}

func (l load) clean(ctx context.Context, t target) error {
	return l.forAllKeys(ctx, t, func(c *conn, k string) { c.send("DEL", k) })
}

// forAllKeys sends one command per key over a few connections in batches small
// enough not to fill the socket buffers of both sides.
func (l load) forAllKeys(ctx context.Context, t target, send func(*conn, string)) error {
	batch := max(1, min(100, (64<<10)/(l.valueSize+64)))
	errs := make([]error, fillConns)
	var wg sync.WaitGroup
	for w := range fillConns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[w] = func() error {
				c, err := dial(ctx, t)
				if err != nil {
					return err
				}
				defer c.close()
				end := l.keyspace * (w + 1) / fillConns
				for k := l.keyspace * w / fillConns; k < end; {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					n := min(batch, end-k)
					for range n {
						send(c, key(k))
						k++
					}
					if err := c.flush(); err != nil {
						return err
					}
					for range n {
						rep, err := c.read()
						if err != nil {
							return err
						}
						if rep.kind == '-' {
							return errors.New(string(rep.data))
						}
					}
				}
				return nil
			}()
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}
