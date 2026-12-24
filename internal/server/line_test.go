package server

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// The replies are those of v2.1, which existing clients parse.
func TestLineProtocolReplies(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		c := dial(t, startServer(t, store, Config{}).tcp)
		for _, step := range []struct{ send, want string }{
			{"PING", "PONG\n"},
			{"ping", "PONG\n"},
			{"PING hello there", "hello\n"},
			{"  PING  ", "PONG\n"},
			{"AUTH anything", "OK\n"},
			{"AUTH", "ERR Usage: AUTH <password>\n"},
			{"PUT k1 v1", "OK\n"},
			{"GET k1", "v1\n"},
			{"get k1", "v1\n"},
			{"GET K1", "(nil)\n"},
			{"GET k1 ignored", "v1\n"},
			{"PUT k1 a value  with   spaces\r", "OK\n"},
			{"GET k1", "a value  with   spaces\n"},
			{"PUT k1  leading", "OK\n"},
			{"GET k1", " leading\n"},
			{"PUT k1 \"quoted\" ünï", "OK\n"},
			{"GET k1", "\"quoted\" ünï\n"},
			{"PUT k1", "ERR Usage: PUT <key> <val>\n"},
			{"PUT", "ERR Usage: PUT <key> <val>\n"},
			{"GET", "ERR Usage: GET <key>\n"},
			{"GET missing", "(nil)\n"},
			{"GET  k1", "(nil)\n"}, // an empty key, then an ignored argument
			{"TTL k1", "-1\n"},
			{"TTL missing", "-2\n"},
			{"TTL", "ERR Usage: TTL <key>\n"},
			{"PUTEX k2 100 some value", "OK\n"},
			{"GET k2", "some value\n"},
			{"TTL k2", "99\n"},
			{"PUTEX k2 0 v", "ERR TTL must be a positive integer\n"},
			{"PUTEX k2 -5 v", "ERR TTL must be a positive integer\n"},
			{"PUTEX k2 ten v", "ERR TTL must be a positive integer\n"},
			{"PUTEX k2 99999999999999 v", "ERR TTL is too large\n"},
			{"PUTEX k2 10", "ERR Usage: PUTEX <key> <ttl-seconds> <val>\n"},
			{"GET k2", "some value\n"},
			{"EXPIRE k1 50", "1\n"},
			{"TTL k1", "49\n"},
			{"EXPIRE missing 50", "0\n"},
			{"EXPIRE k1 0", "ERR TTL must be a positive integer\n"},
			{"EXPIRE k1", "ERR Usage: EXPIRE <key> <ttl-seconds>\n"},
			{"DEL k1", "OK\n"},
			{"DEL k1", "OK\n"},
			{"GET k1", "(nil)\n"},
			{"DEL", "ERR Usage: DEL <key>\n"},
			{"PUT p:1 a", "OK\n"},
			{"PUT p:2 b", "OK\n"},
			{"PUT q:1 c", "OK\n"},
			{"CLEAR p:", "CLEARED 2\n"},
			{"CLEAR p:", "CLEARED 0\n"},
			{"CLEAR", "ERR Usage: CLEAR <key-prefix>\n"},
			{"CLEAR  q:", "ERR Usage: CLEAR <key-prefix>\n"},
			{"GET q:1", "c\n"},
			{"PUBLISH ch hello", "PUBLISHED 0\n"},
			{"PUBLISH ch", "ERR Usage: PUBLISH <channel> <message>\n"},
			{"SUBSCRIBE", "ERR Usage: SUBSCRIBE <channel>\n"},
			{"UNSUBSCRIBE", "ERR Usage: UNSUBSCRIBE <channel>\n"},
			{"UNSUBSCRIBE never", "UNSUBSCRIBED never\n"},
			{"COMPACT", "OK Compact Started\n"},
			{"FROB x", "ERR Unknown Command\n"},
			{"QUIT", "ERR Unknown Command\n"},
		} {
			if got := c.ask(step.send); got != step.want {
				t.Errorf("%q: got %q, want %q", step.send, got, step.want)
			}
		}
	})
}

func TestLineProtocolFraming(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	c := dial(t, ts.tcp)
	// Blank lines get no reply, a batch is answered in order, and a command cut
	// off by the end of the stream is not executed.
	c.write("\n\r\n   \nPUT a 1\r\nGET a\n\nPING\nPUT b cut-off")
	if err := c.Conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"OK\n", "1\n", "PONG\n"} {
		if got := c.line(); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	c.expectClosed()
	if got := dial(t, ts.tcp).ask("GET b"); got != "(nil)\n" {
		t.Fatalf("an unterminated command was executed: %q", got)
	}
}

func TestReplyIsNotHeldBackByPartialInput(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	c := dial(t, ts.tcp)
	c.write("PING\nPI")
	if got := c.line(); got != "PONG\n" {
		t.Fatalf("got %q", got)
	}
	c = dial(t, ts.tcp)
	c.write(encode("PING") + "*2\r\n$4\r\nEC")
	if got := c.reply(); got != "+PONG" {
		t.Fatalf("got %q", got)
	}
	c.write("HO\r\n$2\r\nhi\r\n")
	if got := c.reply(); got != `"hi"` {
		t.Fatalf("got %q", got)
	}
}

func TestLineInfo(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{Name: "my-db", MemtableLimit: 7, SyncMode: "always"})
	c := dial(t, ts.tcp)
	c.ask("PUT a 1")
	if got := c.ask("INFO"); got != "# Sider Server\r\n" {
		t.Fatalf("header: %q", got)
	}
	fields := map[string]string{}
	var names []string
	for {
		line := c.line()
		if line == "\n" { // the reply's own terminator, as in v2.1
			break
		}
		name, value, ok := strings.Cut(strings.TrimSuffix(line, "\r\n"), ":")
		if !ok || !strings.HasSuffix(line, "\r\n") {
			t.Fatalf("malformed line %q", line)
		}
		fields[name] = value
		names = append(names, name)
	}
	slices.Sort(names)
	want := []string{ // v2.1's, plus sync_mode
		"auth_required", "connected_clients", "http_port", "memtable_bytes", "memtable_entries", "memtable_limit",
		"name", "ops_per_sec", "port", "sstables_bytes", "sstables_count", "status", "sync_mode", "total_ops", "uptime_seconds",
		"version", "wal_bytes",
	}
	if !slices.Equal(names, want) {
		t.Errorf("fields %v, want %v", names, want)
	}
	for name, want := range map[string]string{
		"status": "online", "name": "my-db", "version": "2.2.0", "memtable_limit": "7", "memtable_entries": "1",
		"sstables_count": "2", "total_ops": "1", "connected_clients": "1", "auth_required": "false",
		"port": ts.tcp[strings.LastIndex(ts.tcp, ":"):],
	} {
		if fields[name] != want {
			t.Errorf("%s = %q, want %q", name, fields[name], want)
		}
	}
}

func TestLineAuth(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "s3cret"})
	c := dial(t, ts.tcp)
	for _, step := range []struct{ send, want string }{
		{"PUT k v", "ERR NOAUTH Authentication required\n"},
		{"SUBSCRIBE ch", "ERR NOAUTH Authentication required\n"},
		{"FROB", "ERR NOAUTH Authentication required\n"},
		{"PING", "PONG\n"},
		{"AUTH wrong", "ERR invalid password\n"},
		{"AUTH s3cre", "ERR invalid password\n"},
		{"GET k", "ERR NOAUTH Authentication required\n"},
		{"auth s3cret", "OK\n"},
		{"PUT k v", "OK\n"},
		{"GET k", "v\n"},
	} {
		if got := c.ask(step.send); got != step.want {
			t.Errorf("%q: got %q, want %q", step.send, got, step.want)
		}
	}
	if got := dial(t, ts.tcp).ask("GET k"); got != "ERR NOAUTH Authentication required\n" {
		t.Errorf("authentication leaked to another connection: %q", got)
	}
}

func TestLineLengthIsBounded(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{MaxKeyBytes: 100, MaxValueBytes: 100_000, AuthToken: "tok"})
	value := strings.Repeat("x", 100_000)

	c := dial(t, ts.tcp)
	c.ask("AUTH tok")
	if got := c.ask("PUT k " + value); got != "OK\n" {
		t.Fatalf("largest value: %q", got)
	}
	if got := c.ask("GET k"); got != value+"\n" {
		t.Fatalf("largest value read back with %d bytes", len(got))
	}
	// No newline ever arrives; the server must not keep buffering.
	c.write("PUT k " + value + value)
	if got := c.line(); got != "ERR line too long\n" {
		t.Fatalf("got %q", got)
	}
	c.expectClosed()

	c = dial(t, ts.tcp)
	c.write(strings.Repeat("y", unauthLine+connBufferSize))
	if got := c.line(); got != "ERR NOAUTH Authentication required\n" {
		t.Fatalf("got %q", got)
	}
	c.expectClosed()
}

func TestFailedWritesAreReported(t *testing.T) {
	store := newFakeStore()
	ts := startServer(t, store, Config{})
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	line.ask("PUT k v")
	for _, test := range []struct {
		err  error
		text string
	}{
		{engine.ErrReadOnly, "database is read-only after a storage failure"},
		{errors.Join(engine.ErrStorage, errors.New("/var/secret/path: no space")), "storage write failed"},
		{errors.New("/var/secret/path: surprise"), "internal error"},
	} {
		store.hook(func(op string) error {
			if op == "get" {
				return nil
			}
			return test.err
		})
		for _, cmd := range []string{"PUT k new", "PUTEX k 10 new", "DEL k", "EXPIRE k 10", "CLEAR k"} {
			if got, want := line.ask(cmd), "ERR "+test.text+"\n"; got != want {
				t.Errorf("%s: got %q, want %q", cmd, got, want)
			}
		}
		for _, cmd := range []string{"SET k new", "SET k new GET", "SETEX k 10 new", "MSET k new", "DEL k", "EXPIRE k 10", "INCR k", "CLEAR k", "KEYS *", "SCAN 0"} {
			if got, want := resp.do(strings.Fields(cmd)...), "-ERR "+test.text; got != want {
				t.Errorf("%s: got %q, want %q", cmd, got, want)
			}
		}
	}
	store.hook(nil)
	if got := line.ask("GET k"); got != "v\n" {
		t.Errorf("value changed by failed writes: %q", got)
	}
}

// A corrupt value must not look like a missing key.
func TestReadErrorsAreNotMissingKeys(t *testing.T) {
	store := newFakeStore()
	store.hook(func(string) error { return engine.ErrCorrupt })
	ts := startServer(t, store, Config{})
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	for _, cmd := range []string{"GET k", "TTL k"} {
		if got := line.ask(cmd); got != "ERR data corruption detected\n" {
			t.Errorf("line %s: %q", cmd, got)
		}
	}
	for _, cmd := range []string{"GET k", "MGET a b", "EXISTS k", "TTL k", "PTTL k", "STRLEN k", "TYPE k", "DBSIZE", "SET k v GET"} {
		if got := resp.do(strings.Fields(cmd)...); got != "-ERR data corruption detected" {
			t.Errorf("RESP %s: %q", cmd, got)
		}
	}
}

func TestValuesTheLineProtocolCannotCarry(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	for _, value := range []string{"a\nb", "a\rb", "\r\n"} {
		resp.do("SET", "k", value)
		if got := line.ask("GET k"); got != "ERR value contains a newline; read it over RESP\n" {
			t.Errorf("%q: got %q", value, got)
		}
	}
	resp.do("SET", "k", "")
	if got := line.ask("GET k"); got != "\n" {
		t.Errorf("empty value: got %q", got)
	}
	// JSON has no such problem.
	resp.do("SET", "k", "a\nb")
	if _, body, _ := ts.request(t, "POST", "/api/exec", `{"command":"GET k"}`); !strings.Contains(body, `"response":"a\nb"`) {
		t.Errorf("HTTP: %s", body)
	}
}

// A page on the web can make a browser POST to the database port. The body must
// not be run as commands.
func TestHTTPRequestsToTheDatabasePortAreCutOff(t *testing.T) {
	store := newFakeStore()
	ts := startServer(t, store, Config{})
	c := dial(t, ts.tcp)
	c.write("POST / HTTP/1.1\r\nHost: localhost\r\n\r\nPUT pwned yes\r\n")
	if got := c.line(); got != "ERR Unknown Command\n" {
		t.Fatalf("got %q", got)
	}
	c.expectClosed()
	if _, err := store.Get("pwned"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("a command in an HTTP body was executed")
	}
}
