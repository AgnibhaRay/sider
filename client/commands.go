package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"strconv"
	"strings"
	"time"
)

// NoExpiry is what TTL returns for a key that never expires.
const NoExpiry time.Duration = -1

const (
	scanCount = "256"
	// slowReply stands in for ReadTimeout when only the context limits a call. A
	// dead server is still noticed, by TCP keep-alive.
	slowReply = 7 * 24 * time.Hour
)

// command is a request and the way to read its reply. The Client and Pipeline
// methods share these definitions.
type command[T any] struct {
	args [][]byte
	// repeatable means running the command twice leaves the same state and gives
	// the same reply as running it once.
	repeatable bool
	slow       bool // the server may be silent for longer than ReadTimeout
	decode     func(reply) (T, error)
	err        error // the arguments are invalid; nothing may be sent
}

func (cmd command[T]) read(r reply) (T, error) {
	if r.kind == '-' {
		var zero T
		return zero, ServerError(r.str)
	}
	return cmd.decode(r)
}

func run[T any](ctx context.Context, c *Client, cmd command[T]) (T, error) {
	var zero, out T
	if cmd.err != nil {
		return zero, cmd.err
	}
	quiet := c.opts.ReadTimeout
	if cmd.slow {
		quiet = slowReply
	}
	var result error
	err := c.exec(ctx, appendCommand(nil, cmd.args), 1, cmd.repeatable, quiet, func(_ int, r reply) error {
		out, result = cmd.read(r)
		return fatal(result)
	})
	if err != nil {
		return zero, err
	}
	return out, result
}

// fatal returns err only if it means the connection cannot be trusted. A reply
// of the wrong type may belong to a different command.
func fatal(err error) error {
	if errors.Is(err, ErrProtocol) {
		return err
	}
	return nil
}

func args(name string, rest ...string) [][]byte {
	out := make([][]byte, 0, len(rest)+1)
	out = append(out, []byte(name))
	for _, a := range rest {
		out = append(out, []byte(a))
	}
	return out
}

func wrongType(r reply) error { return protocolError("unexpected reply of type %q", r.kind) }

func expectOK(r reply) error {
	if r.kind != '+' || string(r.str) != "OK" {
		return wrongType(r)
	}
	return nil
}

func decodeInt(r reply) (int64, error) {
	if r.kind != ':' {
		return 0, wrongType(r)
	}
	return r.num, nil
}

func decodeBool(r reply) (bool, error) {
	if r.kind != ':' || (r.num != 0 && r.num != 1) {
		return false, wrongType(r)
	}
	return r.num == 1, nil
}

func decodeBulk(r reply) ([]byte, error) {
	if r.kind != '$' {
		return nil, wrongType(r)
	}
	if r.null {
		return nil, ErrNil
	}
	return r.str, nil
}

func getCmd(key string) command[[]byte] {
	return command[[]byte]{args: args("GET", key), repeatable: true, decode: decodeBulk}
}

// SetOptions controls Set. The zero value stores the value without expiry. At
// most one of NX, XX and IfEqual may be used.
type SetOptions struct {
	TTL     time.Duration // 0 = no expiry (clears an existing one unless KeepTTL)
	KeepTTL bool          // keep the current expiry; not together with TTL
	NX      bool          // only if the key does not exist
	XX      bool          // only if the key exists
	IfEqual *[]byte       // only if the key exists with exactly this value
}

func setCmd(key string, value []byte, o SetOptions) command[bool] {
	a := append(args("SET", key), value)
	conditions := 0
	if o.NX {
		a, conditions = append(a, []byte("NX")), conditions+1
	}
	if o.XX {
		a, conditions = append(a, []byte("XX")), conditions+1
	}
	if o.IfEqual != nil {
		a, conditions = append(a, []byte("IFEQ"), *o.IfEqual), conditions+1
	}
	if o.TTL > 0 {
		a = append(a, []byte("PX"), []byte(millis(o.TTL)))
	}
	if o.KeepTTL {
		a = append(a, []byte("KEEPTTL"))
	}
	cmd := command[bool]{args: a, repeatable: conditions == 0}
	switch {
	case conditions > 1:
		cmd.err = errors.New("sider: SetOptions allows only one of NX, XX and IfEqual")
	case o.TTL < 0:
		cmd.err = errors.New("sider: SetOptions.TTL is negative")
	case o.TTL > 0 && o.KeepTTL:
		cmd.err = errors.New("sider: SetOptions allows only one of TTL and KeepTTL")
	}
	cmd.decode = func(r reply) (bool, error) {
		if conditions > 0 && r.null {
			return false, nil
		}
		err := expectOK(r)
		return err == nil, err
	}
	return cmd
}

// millis rounds up, so a positive duration never becomes "expire now".
func millis(d time.Duration) string {
	ms := d.Milliseconds()
	if d%time.Millisecond > 0 {
		ms++
	}
	return strconv.FormatInt(ms, 10)
}

func keysCmd(name string, repeatable bool, keys []string) command[int64] {
	cmd := command[int64]{args: args(name, keys...), repeatable: repeatable, decode: decodeInt}
	if len(keys) == 0 {
		cmd.err = fmt.Errorf("sider: %s needs at least one key", name)
	}
	return cmd
}

func delCmd(keys []string) command[int64]    { return keysCmd("DEL", false, keys) }
func existsCmd(keys []string) command[int64] { return keysCmd("EXISTS", true, keys) }

func incrByCmd(key string, delta int64) command[int64] {
	return command[int64]{args: args("INCRBY", key, strconv.FormatInt(delta, 10)), decode: decodeInt}
}

func expireCmd(key string, ttl time.Duration) command[bool] {
	cmd := command[bool]{args: args("PEXPIRE", key, millis(ttl)), repeatable: true, decode: decodeBool}
	if ttl <= 0 {
		cmd.err = errors.New("sider: Expire needs a positive ttl; use Del to remove a key")
	}
	return cmd
}

func persistCmd(key string) command[bool] {
	return command[bool]{args: args("PERSIST", key), decode: decodeBool}
}

func ttlCmd(key string) command[time.Duration] {
	return command[time.Duration]{args: args("PTTL", key), repeatable: true, decode: func(r reply) (time.Duration, error) {
		ms, err := decodeInt(r)
		switch {
		case err != nil:
			return 0, err
		case ms == -2:
			return 0, ErrNil
		case ms == -1:
			return NoExpiry, nil
		case ms < 0:
			return 0, protocolError("PTTL returned %d", ms)
		case ms > math.MaxInt64/int64(time.Millisecond):
			return math.MaxInt64, nil
		}
		return time.Duration(ms) * time.Millisecond, nil
	}}
}

func mgetCmd(keys []string) command[[][]byte] {
	cmd := command[[][]byte]{args: args("MGET", keys...), repeatable: true}
	if len(keys) == 0 {
		cmd.err = errors.New("sider: MGET needs at least one key")
	}
	cmd.decode = func(r reply) ([][]byte, error) {
		if r.kind != '*' || len(r.arr) != len(keys) {
			return nil, protocolError("MGET of %d keys returned %d values", len(keys), len(r.arr))
		}
		out := make([][]byte, len(keys))
		for i, e := range r.arr {
			v, err := decodeBulk(e)
			if err != nil && !errors.Is(err, ErrNil) {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	}
	return cmd
}

func msetCmd(values map[string][]byte) command[bool] {
	a := args("MSET")
	for k, v := range values {
		a = append(a, []byte(k), v)
	}
	cmd := command[bool]{args: a, repeatable: true, decode: func(r reply) (bool, error) {
		err := expectOK(r)
		return err == nil, err
	}}
	if len(values) == 0 {
		cmd.err = errors.New("sider: MSET needs at least one key")
	}
	return cmd
}

func publishCmd(channel string, payload []byte) command[int64] {
	return command[int64]{args: append(args("PUBLISH", channel), payload), decode: decodeInt}
}

// Get returns the value of key, or ErrNil if it does not exist.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	return run(ctx, c, getCmd(key))
}

// Set stores value and reports whether it was written. It is always written
// unless NX, XX or IfEqual is set.
func (c *Client) Set(ctx context.Context, key string, value []byte, opts SetOptions) (bool, error) {
	return run(ctx, c, setCmd(key, value, opts))
}

// Del removes keys and returns how many existed.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	return run(ctx, c, delCmd(keys))
}

// Exists returns how many of keys exist. A key named twice counts twice.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	return run(ctx, c, existsCmd(keys))
}

// Incr adds one to the integer at key, starting from 0, and returns the result.
func (c *Client) Incr(ctx context.Context, key string) (int64, error) { return c.IncrBy(ctx, key, 1) }

// IncrBy adds delta to the integer at key, starting from 0, and returns the
// result. It keeps the key's expiry. After a connection error the increment may
// or may not have happened.
func (c *Client) IncrBy(ctx context.Context, key string, delta int64) (int64, error) {
	return run(ctx, c, incrByCmd(key, delta))
}

// Expire makes key expire after ttl and reports whether the key exists.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return run(ctx, c, expireCmd(key, ttl))
}

// Persist removes the expiry of key and reports whether it had one.
func (c *Client) Persist(ctx context.Context, key string) (bool, error) {
	return run(ctx, c, persistCmd(key))
}

// TTL returns the time key has left, NoExpiry if it never expires, or ErrNil if
// it does not exist.
func (c *Client) TTL(ctx context.Context, key string) (time.Duration, error) {
	return run(ctx, c, ttlCmd(key))
}

// MGet returns one value per key, in order. A missing key gives nil; an empty
// value gives a non-nil empty slice.
func (c *Client) MGet(ctx context.Context, keys ...string) ([][]byte, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	return run(ctx, c, mgetCmd(keys))
}

// MSet stores all values without expiry, atomically: all of them are stored or
// none. After a network error it is unknown which, as for any write. The server
// refuses more than 64 MiB or 524,287 pairs in one call.
func (c *Client) MSet(ctx context.Context, values map[string][]byte) error {
	if len(values) == 0 {
		return nil
	}
	_, err := run(ctx, c, msetCmd(values))
	return err
}

var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`)

type scanPage struct {
	next string
	keys []string
}

func scanCmd(cursor, prefix string) command[scanPage] {
	a := args("SCAN", cursor, "MATCH", globEscaper.Replace(prefix)+"*", "COUNT", scanCount)
	return command[scanPage]{args: a, repeatable: true, decode: func(r reply) (scanPage, error) {
		if r.kind != '*' || len(r.arr) != 2 || r.arr[0].kind != '$' || r.arr[0].null || r.arr[1].kind != '*' {
			return scanPage{}, protocolError("malformed SCAN reply")
		}
		p := scanPage{next: string(r.arr[0].str)}
		if p.next == cursor && cursor != "0" {
			return scanPage{}, protocolError("SCAN cursor did not advance")
		}
		for _, e := range r.arr[1].arr {
			if e.kind != '$' || e.null {
				return scanPage{}, wrongType(e)
			}
			p.keys = append(p.keys, string(e.str))
		}
		return p, nil
	}}
}

// Scan iterates over the keys that start with prefix; "" means every key. It
// fetches pages as needed and holds no connection between them. Keys written or
// deleted during the scan may or may not appear. An error ends the iteration.
func (c *Client) Scan(ctx context.Context, prefix string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for cursor := "0"; ; {
			page, err := run(ctx, c, scanCmd(cursor, prefix))
			if err != nil {
				yield("", err)
				return
			}
			for _, k := range page.keys {
				if !yield(k, nil) {
					return
				}
			}
			if cursor = page.next; cursor == "0" {
				return
			}
		}
	}
}

// ClearPrefix deletes every key that starts with prefix and returns how many
// there were. An empty prefix, which would delete everything, is refused. After
// an error some of the keys may be gone; calling it again is safe. The server
// answers when it has finished, so only the context limits the call, not
// ReadTimeout.
func (c *Client) ClearPrefix(ctx context.Context, prefix string) (int64, error) {
	if prefix == "" {
		return 0, errors.New("sider: ClearPrefix needs a prefix")
	}
	return run(ctx, c, command[int64]{args: args("CLEAR", prefix), slow: true, decode: decodeInt})
}

// Publish sends payload to the current subscribers of channel and returns how
// many there were. Delivery is at most once.
func (c *Client) Publish(ctx context.Context, channel string, payload []byte) (int64, error) {
	return run(ctx, c, publishCmd(channel, payload))
}

// Backup makes a backup in the server's --backup-dir and returns its name once
// it is complete and on disk. An empty name lets the server choose one. ReadTimeout
// does not apply, because copying to another disk can take minutes; only the
// context limits the call. If that ends first, the server carries on: give a name
// to be able to tell which backup it was. Backup is never repeated once sent.
func (c *Client) Backup(ctx context.Context, name string) (string, error) {
	a := args("BACKUP")
	if name != "" {
		a = append(a, []byte(name))
	}
	got, err := run(ctx, c, command[[]byte]{args: a, slow: true, decode: decodeBulk})
	return string(got), err
}

// Ping checks that the server answers and accepts the token, or needs none.
func (c *Client) Ping(ctx context.Context) error {
	// The server answers PING without a token too, so that would not show that one
	// is missing.
	_, err := run(ctx, c, command[bool]{args: args("ECHO", "PING"), repeatable: true, decode: func(r reply) (bool, error) {
		if r.kind != '$' || string(r.str) != "PING" {
			return false, wrongType(r)
		}
		return true, nil
	}})
	return err
}

// GetJSON decodes the value of key into dst. It returns ErrNil if the key does
// not exist. After any other error dst may be partly filled.
func (c *Client) GetJSON(ctx context.Context, key string, dst any) error {
	b, err := c.Get(ctx, key)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, dst); err != nil {
		return fmt.Errorf("sider: decode %q: %w", key, err)
	}
	return nil
}

// SetJSON is Set with v encoded as JSON.
func (c *Client) SetJSON(ctx context.Context, key string, v any, opts SetOptions) (bool, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return false, fmt.Errorf("sider: encode %q: %w", key, err)
	}
	return c.Set(ctx, key, b, opts)
}
