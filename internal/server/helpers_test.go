package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// fakeStore is an in-memory Store. before, if set, runs at the start of every
// call and may fail or panic.
type fakeStore struct {
	mu     sync.Mutex
	data   map[string]engine.Entry
	before func(op string) error
	health error
}

var _ Store = (*engine.DB)(nil)

func newFakeStore() *fakeStore { return &fakeStore{data: make(map[string]engine.Entry)} }

func (f *fakeStore) begin(op string) error {
	f.mu.Lock()
	hook := f.before
	f.mu.Unlock()
	if hook != nil {
		return hook(op)
	}
	return nil
}

func (f *fakeStore) hook(before func(op string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.before = before
}

func (f *fakeStore) live(key string) (engine.Entry, bool) {
	e, ok := f.data[key]
	if ok && !e.ExpiresAt.IsZero() && !time.Now().Before(e.ExpiresAt) {
		delete(f.data, key)
		return engine.Entry{}, false
	}
	return e, ok
}

func (f *fakeStore) Get(key string) (engine.Entry, error) {
	if err := f.begin("get"); err != nil {
		return engine.Entry{}, err
	}
	if key == "" {
		return engine.Entry{}, engine.ErrEmptyKey
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.live(key)
	if !ok {
		return engine.Entry{}, engine.ErrNotFound
	}
	e.Value = bytes.Clone(e.Value)
	return e, nil
}

func (f *fakeStore) View(key string) (engine.Entry, error) { return f.Get(key) }

func (f *fakeStore) Put(key string, value []byte, ttl time.Duration) error {
	_, err := f.Set(key, value, engine.SetOptions{TTL: ttl})
	return err
}

func (f *fakeStore) PutAll(pairs []engine.KeyValue) error {
	for _, p := range pairs {
		if err := f.Put(p.Key, p.Value, 0); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeStore) Set(key string, value []byte, o engine.SetOptions) (bool, error) {
	_, ok, err := f.swap(key, value, o)
	return ok, err
}

// swap is Set that also returns the entry there was.
func (f *fakeStore) swap(key string, value []byte, o engine.SetOptions) (old engine.Entry, ok bool, err error) {
	if err := f.begin("set"); err != nil {
		return old, false, err
	}
	switch {
	case key == "":
		return old, false, engine.ErrEmptyKey
	case len(key) > 64<<10:
		return old, false, engine.ErrKeyTooLarge
	case len(value) > 16<<20:
		return old, false, engine.ErrValueTooLarge
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	old, exists := f.live(key)
	if o.NX && exists || o.XX && !exists || o.IfEqual != nil && (!exists || !bytes.Equal(old.Value, *o.IfEqual)) {
		return old, false, nil
	}
	e := engine.Entry{Key: key, Value: bytes.Clone(value), Tier: "memtable"}
	if o.TTL > 0 {
		e.ExpiresAt = time.Now().Add(o.TTL)
	} else if o.KeepTTL {
		e.ExpiresAt = old.ExpiresAt
	}
	f.data[key] = e
	return old, true, nil
}

func (f *fakeStore) Delete(keys ...string) (int, error) {
	if err := f.begin("delete"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, key := range keys {
		if key == "" {
			return 0, engine.ErrEmptyKey
		}
		if _, ok := f.live(key); ok {
			delete(f.data, key)
			n++
		}
	}
	return n, nil
}

func (f *fakeStore) DeleteIfEqual(key string, expected []byte) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.live(key)
	if !ok || !bytes.Equal(e.Value, expected) {
		return false, nil
	}
	delete(f.data, key)
	return true, nil
}

func (f *fakeStore) Expire(key string, at time.Time) (bool, error) {
	if err := f.begin("expire"); err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.live(key)
	if ok {
		e.ExpiresAt = at
		f.data[key] = e
	}
	return ok, nil
}

func (f *fakeStore) Persist(key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.live(key)
	if !ok || e.ExpiresAt.IsZero() {
		return false, nil
	}
	e.ExpiresAt = time.Time{}
	f.data[key] = e
	return true, nil
}

func (f *fakeStore) IncrBy(key string, delta int64) (int64, error) {
	if err := f.begin("incr"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.live(key)
	n := int64(0)
	if ok {
		var valid bool
		if n, valid = parseInt(string(e.Value)); !valid {
			return 0, engine.ErrNotInteger
		}
	}
	sum := n + delta
	if (sum > n) != (delta > 0) && delta != 0 {
		return 0, engine.ErrOverflow
	}
	e.Key, e.Value, e.Tier = key, strconv.AppendInt(nil, sum, 10), "memtable"
	f.data[key] = e
	return sum, nil
}

func (f *fakeStore) ClearPrefix(prefix string) (int, error) {
	if err := f.begin("clear"); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for key := range f.data {
		if _, ok := f.live(key); ok && strings.HasPrefix(key, prefix) {
			delete(f.data, key)
			n++
		}
	}
	return n, nil
}

// Run does one operation per call. The engine rarely stops early, but it may.
func (f *fakeStore) Run(ops []engine.Op) int {
	for i := range ops[:1] {
		o := &ops[i]
		o.Entry, o.OK, o.N, o.Err = engine.Entry{}, false, 0, nil
		switch o.Kind {
		case engine.OpGet:
			o.Entry, o.Err = f.Get(o.Key)
		case engine.OpSet:
			var old engine.Entry
			if old, o.OK, o.Err = f.swap(o.Key, o.Value, o.Set); o.ReturnOld {
				o.Entry = old
			}
		case engine.OpPutAll:
			o.Err = f.PutAll(o.Pairs)
		case engine.OpDelete:
			n, err := f.Delete(o.Keys...)
			o.N, o.Err = int64(n), err
		case engine.OpDeleteIfEqual:
			o.OK, o.Err = f.DeleteIfEqual(o.Key, o.Value)
		case engine.OpExpire:
			o.OK, o.Err = f.Expire(o.Key, o.At)
		case engine.OpPersist:
			o.OK, o.Err = f.Persist(o.Key)
		case engine.OpIncr:
			o.N, o.Err = f.IncrBy(o.Key, o.Delta)
		default:
			o.Err = errors.New("unknown kind of operation")
		}
	}
	return 1
}

func (f *fakeStore) Scan(o engine.ScanOptions) ([]engine.Entry, string, error) {
	if err := f.begin("scan"); err != nil {
		return nil, "", err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var keys []string
	for key := range f.data {
		if _, ok := f.live(key); ok && strings.HasPrefix(key, o.Prefix) && key > o.After {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	next := ""
	if o.Limit > 0 && len(keys) > o.Limit {
		keys = keys[:o.Limit]
		next = keys[len(keys)-1]
	}
	var out []engine.Entry
	for _, key := range keys {
		e := f.data[key]
		if o.KeysOnly {
			e.Value = nil
		}
		out = append(out, e)
	}
	return out, next, nil
}

func (f *fakeStore) Count(prefix string) (int, error) {
	entries, _, err := f.Scan(engine.ScanOptions{Prefix: prefix})
	return len(entries), err
}

func (f *fakeStore) Compact(ctx context.Context) error { return f.begin("compact") }

// Checkpoint has written part of the copy by the time the hook runs.
func (f *fakeStore) Checkpoint(ctx context.Context, dir string) error {
	if err := errors.Join(os.Mkdir(dir, 0o700), os.WriteFile(filepath.Join(dir, "1.sst"), nil, 0o600)); err != nil {
		return err
	}
	return errors.Join(f.begin("checkpoint"), ctx.Err())
}

func (f *fakeStore) Health() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.health
}

func (f *fakeStore) Stats() engine.Stats {
	f.mu.Lock()
	defer f.mu.Unlock()
	return engine.Stats{
		MemtableEntries: len(f.data), MemtableBytes: 11, Tables: 2, TableBytes: 22, WALBytes: 33,
		WALSyncs: 44, FlushFailures: 55, BloomSkips: 66,
	}
}

// Server and client helpers.

const testTimeout = 10 * time.Second

type testServer struct {
	*Server
	tcp, web string
	served   chan error
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func startServer(t testing.TB, store Store, cfg Config, tune ...func(*Server)) *testServer {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = quietLogger()
	}
	if cfg.Name == "" {
		cfg.Name = "test-db"
	}
	cfg.Version = "2.2.0"
	srv := New(store, cfg)
	for _, f := range tune {
		f(srv)
	}
	tcp, web := listen(t), listen(t)
	ts := &testServer{srv, tcp.Addr().String(), web.Addr().String(), make(chan error, 1)}
	go func() { ts.served <- srv.Serve(tcp, web) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	})
	return ts
}

func listen(t testing.TB) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// client is a raw TCP client for both protocols.
type client struct {
	t *testing.T
	net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	nc.SetDeadline(time.Now().Add(testTimeout))
	return &client{t, nc, bufio.NewReader(nc)}
}

func (c *client) write(s string) {
	c.t.Helper()
	if _, err := io.WriteString(c.Conn, s); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

func (c *client) line() string {
	c.t.Helper()
	line, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatalf("read: %v (got %q)", err, line)
	}
	return line
}

// ask sends one line command and returns the raw reply line.
func (c *client) ask(cmd string) string {
	c.t.Helper()
	c.write(cmd + "\n")
	return c.line()
}

func (c *client) expectClosed() {
	c.t.Helper()
	if rest, err := io.ReadAll(c.r); err != nil && !errors.Is(err, net.ErrClosed) && !strings.Contains(err.Error(), "reset") {
		c.t.Fatalf("connection not closed: %v (got %q)", err, rest)
	} else if len(rest) > 0 {
		c.t.Fatalf("unexpected data before close: %q", rest)
	}
}

func encode(args ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	return b.String()
}

// do sends one RESP command and returns the reply in a readable form: strings
// quoted, errors as -..., integers as :n, null as nil, arrays as [a b].
func (c *client) do(args ...string) string {
	c.t.Helper()
	c.write(encode(args...))
	return c.reply()
}

func (c *client) reply() string {
	c.t.Helper()
	line := c.line()
	if !strings.HasSuffix(line, "\r\n") {
		c.t.Fatalf("reply line without CRLF: %q", line)
	}
	line = line[:len(line)-2]
	switch line[0] {
	case '+', '-', ':':
		return line
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			c.t.Fatalf("bad bulk header %q", line)
		}
		if n < 0 {
			return "nil"
		}
		buf := make([]byte, n+2)
		if got, err := io.ReadFull(c.r, buf); err != nil {
			c.t.Fatalf("read: %v after %d of %d bytes of a bulk string", err, got, len(buf))
		} else if string(buf[n:]) != "\r\n" {
			c.t.Fatalf("bulk string of %d bytes %.50q... ends with %q", n, buf, buf[n:])
		}
		return strconv.Quote(string(buf[:n]))
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			c.t.Fatalf("bad array header %q", line)
		}
		if n < 0 {
			return "nil"
		}
		parts := make([]string, n)
		for i := range parts {
			parts[i] = c.reply()
		}
		return "[" + strings.Join(parts, " ") + "]"
	}
	c.t.Fatalf("unexpected reply %q", line)
	return ""
}

func (ts *testServer) request(t *testing.T, method, path, body string, header ...string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, "http://"+ts.web+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(header); i += 2 {
		if header[i] == "Host" {
			req.Host = header[i+1]
		} else {
			req.Header.Set(header[i], header[i+1])
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(data), resp.Header
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}
