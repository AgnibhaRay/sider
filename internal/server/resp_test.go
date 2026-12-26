package server

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRESPCommands(t *testing.T) {
	past := strconv.FormatInt(time.Now().Add(-time.Hour).Unix(), 10)
	eachStore(t, func(t *testing.T, store Store) {
		c := dial(t, startServer(t, store, Config{}).tcp)
		for _, step := range []struct{ send, want string }{
			{"PING", "+PONG"},
			{"PING hi", `"hi"`},
			{"PING a b", "-ERR wrong number of arguments for 'ping' command"},
			{"ECHO hi", `"hi"`},
			{"SELECT 0", "+OK"},
			{"SELECT 1", "-ERR DB index is out of range"},
			{"SELECT x", "-ERR value is not an integer or out of range"},
			{"FROB a b", "-ERR unknown command 'FROB', with args beginning with: 'a' 'b' "},
			{"GET", "-ERR wrong number of arguments for 'get' command"},
			{"GET a b", "-ERR wrong number of arguments for 'get' command"},

			{"GET k", "nil"},
			{"SET k v", "+OK"},
			{"get k", `"v"`},
			{"SET k v2 NX", "nil"},
			{"SET k v2 XX", "+OK"},
			{"SET new v XX", "nil"},
			{"GET new", "nil"},
			{"SET new v nx", "+OK"},
			{"SET k v3 GET", `"v2"`},
			{"SET none v3 GET", "nil"},
			{"GET none", `"v3"`},
			{"SET k v4 NX GET", `"v3"`},
			{"SET k v4 XX GET", `"v3"`},
			{"SET gone v XX GET", "nil"},
			{"GET gone", "nil"},
			{"SET k v5 IFEQ nope", "nil"},
			{"SET k v5 IFEQ v4", "+OK"},
			{"SET k v6 IFEQ nope GET", `"v5"`},
			{"SET k v6 IFEQ v5 GET", `"v5"`},
			{"SET gone v IFEQ v", "nil"},
			{"GET k", `"v6"`},

			{"SET k v EX 100", "+OK"},
			{"TTL k", ":100"},
			{"SET k v KEEPTTL", "+OK"},
			{"TTL k", ":100"},
			{"SET k v KEEPTTL GET", `"v"`},
			{"TTL k", ":100"},
			{"SET k v", "+OK"},
			{"TTL k", ":-1"},
			{"PTTL k", ":-1"},
			{"TTL gone", ":-2"},
			{"PTTL gone", ":-2"},
			{"SET k v PX 100000", "+OK"},
			{"TTL k", ":100"},
			{"PERSIST k", ":1"},
			{"PERSIST k", ":0"},
			{"PERSIST gone", ":0"},
			{"SET k v PXAT 1", "+OK"}, // written, and already expired
			{"GET k", "nil"},
			{"SET k v EXAT " + past + " GET", "nil"},
			{"GET k", "nil"},

			{"SET k v NX XX", "-ERR syntax error"},
			{"SET k v XX NX", "-ERR syntax error"},
			{"SET k v NX IFEQ v", "-ERR syntax error"},
			{"SET k v IFEQ", "-ERR syntax error"},
			{"SET k v EX", "-ERR syntax error"},
			{"SET k v EX 1 PX 1", "-ERR syntax error"},
			{"SET k v EX 1 KEEPTTL", "-ERR syntax error"},
			{"SET k v KEEPTTL EX 1", "-ERR syntax error"},
			{"SET k v BOGUS", "-ERR syntax error"},
			{"SET k v EX 0 BOGUS", "-ERR syntax error"},
			{"SET k v EX 0", "-ERR invalid expire time in 'set' command"},
			{"SET k v PX -1", "-ERR invalid expire time in 'set' command"},
			{"SET k v EX 9223372036854775807", "-ERR invalid expire time in 'set' command"},
			{"SET k v EX ten", "-ERR value is not an integer or out of range"},
			{"SET k v EX 1.5", "-ERR value is not an integer or out of range"},
			{"SETEX k 0 v", "-ERR invalid expire time in 'setex' command"},
			{"PSETEX k 0 v", "-ERR invalid expire time in 'psetex' command"},
			{"GET k", "nil"},
			{"SETEX k 50 v", "+OK"},
			{"TTL k", ":50"},
			{"PSETEX k 60000 v", "+OK"},
			{"TTL k", ":60"},
			{"SETNX k v", ":0"},
			{"SETNX k2 v", ":1"},

			{"EXPIRE k 200", ":1"},
			{"TTL k", ":200"},
			{"PEXPIRE k 300000", ":1"},
			{"TTL k", ":300"},
			{"EXPIRE gone 10", ":0"},
			{"EXPIRE k x", "-ERR value is not an integer or out of range"},
			{"EXPIRE k 10 NX", "-ERR Unsupported option NX"},
			{"EXPIRE k 9223372036854775807", "-ERR invalid expire time in 'expire' command"},
			{"EXPIRE k -1", ":1"},
			{"EXISTS k", ":0"},
			{"SET k v", "+OK"},
			{"EXPIREAT k " + past, ":1"},
			{"EXISTS k", ":0"},
			{"SET k v", "+OK"},
			{"PEXPIREAT k 1", ":1"},
			{"GET k", "nil"},

			{"MSET a 1 b 2 a 3", "+OK"},
			{"MSET a 1 b", "-ERR wrong number of arguments for 'mset' command"},
			{"MGET a gone b a", `["3" nil "2" "3"]`},
			{"EXISTS a a b gone", ":3"},
			{"DEL a a gone", ":1"},
			{"UNLINK b", ":1"},
			{"DEL b", ":0"},
			{"SET lock me", "+OK"},
			{"DELIFEQ lock you", ":0"},
			{"DELIFEQ lock me", ":1"},
			{"DELIFEQ lock me", ":0"},

			{"INCR n", ":1"},
			{"INCRBY n 41", ":42"},
			{"DECR n", ":41"},
			{"DECRBY n 50", ":-9"},
			{"GET n", `"-9"`},
			{"INCRBY n x", "-ERR value is not an integer or out of range"},
			{"INCRBY n +1", "-ERR value is not an integer or out of range"},
			{"DECRBY n -9223372036854775808", "-ERR decrement would overflow"},
			{"SET n abc", "+OK"},
			{"INCR n", "-ERR value is not an integer or out of range"},
			{"SET n 01", "+OK"},
			{"INCR n", "-ERR value is not an integer or out of range"},
			{"SET n 9223372036854775807", "+OK"},
			{"INCR n", "-ERR increment or decrement would overflow"},
			{"GET n", `"9223372036854775807"`},

			{"SET s hello", "+OK"},
			{"STRLEN s", ":5"},
			{"STRLEN gone", ":0"},
			{"TYPE s", "+string"},
			{"TYPE gone", "+none"},

			{"CLEAR k2", ":1"},
			{"CLEAR n", ":3"}, // new, none, n
			{"DBSIZE", ":1"},
			{"KEYS *", `["s"]`},
			{"CLEAR s", ":1"},
			{"SET p:1 x", "+OK"},
			{"SET p:2 x", "+OK"},
			{"CLEAR p:", ":2"},
			{"DBSIZE", ":0"},
			{"KEYS *", "[]"},
			{"COMPACT", "+OK"},
			{"PUBLISH ch m", ":0"},

			{"AUTH x", "-ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?"},
			{"AUTH default x", "+OK"},
			{"HELLO 3", "-NOPROTO unsupported protocol version"},
			{"HELLO x", "-ERR Protocol version is not an integer or out of range"},
			{"HELLO 2 FROB", "-ERR Syntax error in HELLO option 'FROB'"},
			{"CLIENT GETNAME", "nil"},
			{"HELLO 2 SETNAME bob", `["server" "sider" "version" "2.2.0" "proto" :2 "id" :1 "mode" "standalone" "role" "master" "modules" []]`},
			{"CLIENT GETNAME", `"bob"`},
			{"CLIENT SETNAME alice", "+OK"},
			{"CLIENT GETNAME", `"alice"`},
			{"CLIENT ID", ":1"},
			{"CLIENT SETINFO LIB-NAME x", "+OK"},
			{"CLIENT FROB", "-ERR unknown subcommand 'FROB'. Try CLIENT HELP."},
			{"COMMAND DOCS", "[]"},
			{"COMMAND INFO get frob", `[["get" :2 [+readonly] :1 :1 :1] nil]`},
			{"UNSUBSCRIBE", `["unsubscribe" nil :0]`},
			{"QUIT", "+OK"},
		} {
			if got := c.do(strings.Split(step.send, " ")...); got != step.want {
				t.Errorf("%q: got %s, want %s", step.send, got, step.want)
			}
		}
		c.expectClosed()
	})
}

func TestRESPBinarySafety(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		c := dial(t, startServer(t, store, Config{}).tcp)
		key, value := "k\r\n\x00 \xff", "\x00\r\n$5\r\n*1\r\n\xfe"
		c.do("SET", key, value)
		if got := c.do("GET", key); got != strconv.Quote(value) {
			t.Errorf("got %s", got)
		}
		if got := c.do("KEYS", "*"); got != "["+strconv.Quote(key)+"]" {
			t.Errorf("KEYS: %s", got)
		}
		c.do("SET", "empty", "")
		if got := c.do("GET", "empty"); got != `""` {
			t.Errorf("empty value: %s", got)
		}
		// Client input echoed in an error must not break the reply framing.
		if got := c.do("x\r\n+OK", "y\r\n"); got != "-ERR unknown command 'x  +OK', with args beginning with: 'y  ' " {
			t.Errorf("got %q", got)
		}
		if got := c.do("SET", "", "v"); got != "-ERR key is empty" {
			t.Errorf("empty key: %s", got)
		}
		if got := c.do("DEL", "", "empty"); got != ":1" {
			t.Errorf("DEL with an empty key among others: %s", got)
		}
		if got := c.do("SET", strings.Repeat("k", 64<<10+1), "v"); got != "-ERR key too large" {
			t.Errorf("large key: %s", got)
		}
		if got := c.do("SET", "k", strings.Repeat("v", 16<<20+1)); got != "-ERR value too large" {
			t.Errorf("large value: %.100s", got)
		}
		if got := c.do("PING"); got != "+PONG" {
			t.Errorf("connection unusable after a refused value: %s", got)
		}
	})
}

func TestRESPPipeline(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	c := dial(t, ts.tcp)
	const n = 5000
	var in strings.Builder
	in.WriteString("*0\r\n*-1\r\n") // ignored, no reply
	for i := range n {
		in.WriteString(encode("SET", fmt.Sprint("k", i), fmt.Sprint(i)))
		in.WriteString(encode("GET", fmt.Sprint("k", i)))
	}
	go io.WriteString(c.Conn, in.String())
	for i := range n {
		if a, b := c.reply(), c.reply(); a != "+OK" || b != strconv.Quote(fmt.Sprint(i)) {
			t.Fatalf("command %d: %s %s", i, a, b)
		}
	}
}

func TestRESPAuth(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "s3cret"})
	c := dial(t, ts.tcp)
	helloNoAuth := "-" + errHelloAuth
	for _, step := range []struct{ send, want string }{
		{"GET k", "-NOAUTH Authentication required."},
		{"SUBSCRIBE ch", "-NOAUTH Authentication required."},
		{"INFO", "-NOAUTH Authentication required."},
		{"CLIENT ID", "-NOAUTH Authentication required."},
		{"PING", "+PONG"},
		{"HELLO", helloNoAuth},
		{"HELLO 2", helloNoAuth},
		{"HELLO 3 AUTH default s3cret", "-NOPROTO unsupported protocol version"},
		{"AUTH wrong", "-WRONGPASS invalid username-password pair or user is disabled."},
		{"AUTH bob s3cret", "-WRONGPASS invalid username-password pair or user is disabled."},
		{"AUTH a b c", "-ERR syntax error"},
		{"HELLO 2 AUTH default wrong", "-WRONGPASS invalid username-password pair or user is disabled."},
		{"GET k", "-NOAUTH Authentication required."},
		{"AUTH default s3cret", "+OK"},
		{"GET k", "nil"},
	} {
		if got := c.do(strings.Fields(step.send)...); got != step.want {
			t.Errorf("%q: got %s, want %s", step.send, got, step.want)
		}
	}
	c = dial(t, ts.tcp)
	if got := c.do("HELLO", "2", "AUTH", "default", "s3cret"); !strings.HasPrefix(got, `["server" "sider"`) {
		t.Errorf("HELLO with AUTH: %s", got)
	}
	if got := c.do("GET", "k"); got != "nil" {
		t.Errorf("after HELLO: %s", got)
	}
	c = dial(t, ts.tcp)
	if got := c.do("QUIT"); got != "+OK" {
		t.Errorf("QUIT before AUTH: %s", got)
	}
}

func TestRESPProtocolErrors(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	locked := startServer(t, newFakeStore(), Config{AuthToken: "tok"})
	for _, test := range []struct {
		addr, send, want string
	}{
		{ts.tcp, "*1048577\r\n", "invalid multibulk length"},
		{ts.tcp, "*99999999999999999999999\r\n", "invalid multibulk length"},
		{ts.tcp, "*x\r\n", "invalid multibulk length"},
		{ts.tcp, "*1\n", "invalid multibulk length"},
		{ts.tcp, "*1\r\n:1\r\n", "expected '$', got ':'"},
		{ts.tcp, "*1\r\n$-1\r\n", "invalid bulk length"},
		{ts.tcp, "*1\r\n$33554433\r\n", "invalid bulk length"},
		{ts.tcp, "*1\r\n$+4\r\nPING\r\n", "invalid bulk length"},
		{ts.tcp, "*1\r\n$4\r\nPINGXX", "expected CRLF after bulk string"},
		{ts.tcp, encode("PING") + "PING\r\n", "expected '*', got 'P'"},
		{locked.tcp, "*11\r\n", "unauthenticated multibulk length"},
		{locked.tcp, "*2\r\n$4\r\nAUTH\r\n$16385\r\n", "unauthenticated bulk length"},
	} {
		c := dial(t, test.addr)
		c.write(test.send)
		got := c.reply()
		if got == "+PONG" {
			got = c.reply()
		}
		if want := "-ERR Protocol error: " + test.want; got != want {
			t.Errorf("%q: got %q, want %q", test.send, got, want)
		}
		c.expectClosed()
	}
}

func readCommand(r *bufio.Reader, lim respLimits) ([][]byte, error) {
	return (&commandReader{r: r}).read(lim)
}

func parse(input string) ([][]byte, error) {
	return readCommand(bufio.NewReader(strings.NewReader(input)), respLimits{maxRESPArgs, 32 << 20, maxRequestBytes})
}

func TestAnnouncedSizesAreNotAllocated(t *testing.T) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 20 {
		for _, input := range []string{"*1\r\n$33554432\r\nabc", "*1048576\r\n$1\r\na\r\n"} {
			if _, err := parse(input); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("%q: %v", input, err)
			}
		}
	}
	runtime.ReadMemStats(&after)
	if used := after.TotalAlloc - before.TotalAlloc; used > 8<<20 {
		t.Errorf("allocated %d MiB for requests of a few bytes", used>>20)
	}
}

func TestRequestTotalIsBounded(t *testing.T) {
	r := io.MultiReader(strings.NewReader("*1000\r\n"), &repeat{unit: []byte("$1048576\r\n" + strings.Repeat("x", 1<<20) + "\r\n")})
	_, err := readCommand(bufio.NewReader(r), respLimits{maxRESPArgs, 32 << 20, 8 << 20})
	if err != errRequestTooLarge {
		t.Fatalf("got %v", err)
	}
}

type repeat struct {
	unit []byte
	pos  int
}

func (r *repeat) Read(p []byte) (int, error) {
	n := copy(p, r.unit[r.pos:])
	r.pos = (r.pos + n) % len(r.unit)
	return n, nil
}

func FuzzReadCommand(f *testing.F) {
	for _, seed := range []string{
		encode("SET", "k", "v"), encode("GET", "a\r\nb"), encode("PING") + encode("PING"), "*0\r\n", "*-1\r\n",
		"*1\r\n$0\r\n\r\n", "*2\r\n$1\r\na\r\n", "*1\r\n$5\r\nab\r\n", "*1\r\n$-1\r\n", "*01\r\n", "PING\r\n", "*1\r\n$1000\r\n",
	} {
		f.Add([]byte(seed))
	}
	lim := respLimits{args: 64, bulk: 4096, total: 16 << 10}
	f.Fuzz(func(t *testing.T, input []byte) {
		r := bufio.NewReader(bytes.NewReader(input))
		var canonical []byte // what the accepted commands look like re-encoded
		for {
			args, err := readCommand(r, lim)
			if err != nil {
				var malformed protocolError
				if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.As(err, &malformed) {
					t.Fatalf("unexpected error type %T: %v", err, err)
				}
				break
			}
			if len(args) > lim.args {
				t.Fatalf("%d args exceed the limit", len(args))
			}
			if len(args) == 0 {
				continue
			}
			parts := make([]string, len(args))
			for i, a := range args {
				if len(a) > lim.bulk {
					t.Fatalf("bulk of %d bytes exceeds the limit", len(a))
				}
				parts[i] = string(a)
			}
			one := encode(parts...)
			canonical = append(canonical, one...)
			again, err := readCommand(bufio.NewReader(strings.NewReader(one)), lim)
			if err != nil || len(again) != len(args) {
				t.Fatalf("re-encoded command does not parse: %v", err)
			}
			for i := range args {
				if !bytes.Equal(again[i], args[i]) {
					t.Fatalf("argument %d changed: %q, %q", i, args[i], again[i])
				}
			}
		}
		// Only empty arrays may be skipped, so everything accepted is in the input.
		if len(canonical) > len(input) {
			t.Fatalf("parsed %d bytes out of %d", len(canonical), len(input))
		}
	})
}

// SET ... GET must be one atomic step: every written value is returned exactly
// once, either to the next writer or by the final GET.
func TestSetGetIsAtomic(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		ts := startServer(t, store, Config{})
		const workers, rounds = 8, 50
		seen := make(chan string, workers*rounds)
		var wg sync.WaitGroup
		for w := range workers {
			c := dial(t, ts.tcp)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range rounds {
					io.WriteString(c.Conn, encode("SET", "slot", fmt.Sprintf("%d-%d", w, i), "GET"))
					seen <- c.reply()
				}
			}()
		}
		wg.Wait()
		close(seen)
		counts := map[string]int{dial(t, ts.tcp).do("GET", "slot"): 1}
		for v := range seen {
			counts[v]++
		}
		if len(counts) != workers*rounds+1 || counts["nil"] != 1 {
			t.Fatalf("%d distinct values seen, want %d; nil seen %d times", len(counts), workers*rounds+1, counts["nil"])
		}
	})
}

func TestScan(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		for i := range 57 {
			if err := store.Put(fmt.Sprintf("a:%03d", i), []byte("v"), 0); err != nil {
				t.Fatal(err)
			}
		}
		store.Put("b", []byte("v"), 0)
		c := dial(t, startServer(t, store, Config{}).tcp)
		scan := func(extra ...string) map[string]int {
			t.Helper()
			seen := map[string]int{}
			for cursor, pages := "0", 0; ; pages++ {
				c.write(encode(append([]string{"SCAN", cursor}, extra...)...))
				reply := c.reply()
				cursorText, keys, ok := strings.Cut(strings.TrimPrefix(reply, "["), " [")
				if !ok || pages > 100 {
					t.Fatalf("page %d: %s", pages, reply)
				}
				for _, key := range strings.Fields(strings.TrimRight(keys, "]")) {
					seen[key]++
				}
				cursor, _ = strconv.Unquote(cursorText)
				if n, err := strconv.ParseUint(cursor, 10, 64); err != nil || n >= 1<<53 {
					t.Fatalf("cursor %q would not survive a client's number type", cursor)
				}
				if cursor == "0" {
					return seen
				}
			}
		}
		for _, test := range []struct {
			extra []string
			want  int
		}{
			{nil, 58},
			{[]string{"COUNT", "7"}, 58},
			{[]string{"COUNT", "57"}, 58},
			{[]string{"COUNT", "1000000"}, 58},
			{[]string{"MATCH", "a:*", "COUNT", "3"}, 57},
			{[]string{"MATCH", "*5"}, 6},
			{[]string{"MATCH", "a:01?", "TYPE", "string"}, 10},
			{[]string{"TYPE", "hash"}, 0},
			{[]string{"MATCH", "zzz*"}, 0},
		} {
			seen := scan(test.extra...)
			if len(seen) != test.want {
				t.Errorf("SCAN %v returned %d keys, want %d", test.extra, len(seen), test.want)
			}
			for key, n := range seen {
				if n != 1 {
					t.Errorf("SCAN %v returned %s %d times", test.extra, key, n)
				}
			}
		}
		for send, want := range map[string]string{
			"SCAN x":           "-ERR invalid cursor",
			"SCAN -1":          "-ERR invalid cursor",
			"SCAN 12345":       "-ERR invalid cursor: it has expired, restart the scan from 0",
			"SCAN 0 COUNT 0":   "-ERR syntax error",
			"SCAN 0 COUNT x":   "-ERR value is not an integer or out of range",
			"SCAN 0 COUNT":     "-ERR syntax error",
			"SCAN 0 FROB x":    "-ERR syntax error",
			"KEYS a:00[0-3]":   `["a:000" "a:001" "a:002" "a:003"]`,
			"KEYS b":           `["b"]`,
			"KEYS nothing*x":   "[]",
			"SCAN 0 MATCH b":   `["0" ["b"]]`,
			"SCAN 0 MATCH b? ": "-ERR syntax error",
		} {
			if got := c.do(strings.Split(send, " ")...); got != want {
				t.Errorf("%q: got %s, want %s", send, got, want)
			}
		}
	})
}

// A cursor stays usable for a retry, and one that is gone is an error rather
// than an early end of the scan.
func TestScanCursors(t *testing.T) {
	table := newCursorTable(3, 1000)
	first := table.create(0, "k1")
	second := table.create(first, "k2")
	retry := table.create(first, "k2") // the reply with second was lost
	if after, ok := table.resolve(first); !ok || after != "k1" {
		t.Fatalf("first cursor: %q %v", after, ok)
	}
	if after, ok := table.resolve(retry); !ok || after != "k2" {
		t.Fatalf("retried cursor: %q %v", after, ok)
	}
	if _, ok := table.resolve(first); ok {
		t.Error("a cursor whose successor was used still takes up space")
	}
	table.resolve(retry)
	table.create(0, "x")
	table.create(0, "y") // pushes out second, the least recently used
	if _, ok := table.resolve(second); ok {
		t.Error("the least recently used cursor was not evicted")
	}
	if _, ok := table.resolve(retry); !ok {
		t.Error("a recently used cursor was evicted")
	}

	// A long scan replaces its own cursors, not those of other scans.
	table = newCursorTable(3, 1000)
	paused := table.create(0, "paused")
	running := uint64(0)
	for i := range 100 {
		running = table.create(running, fmt.Sprint(i))
		if _, ok := table.resolve(running); !ok {
			t.Fatal("cursor lost during a scan")
		}
	}
	if _, ok := table.resolve(paused); !ok {
		t.Error("a long scan evicted another scan's cursor")
	}

	big := strings.Repeat("k", 600)
	a, b := table.create(0, big), table.create(0, big)
	if _, ok := table.resolve(a); ok {
		t.Error("cursor memory is not bounded")
	}
	if _, ok := table.resolve(b); !ok || table.bytes > 1000 {
		t.Errorf("newest cursor missing, or %d bytes held", table.bytes)
	}
}

func TestGlobMatch(t *testing.T) {
	for _, test := range []struct {
		pattern, s string
		want       bool
	}{
		{"", "", true}, {"", "a", false}, {"*", "", true}, {"*", "abc", true}, {"abc", "abc", true}, {"abc", "ab", false},
		{"a?c", "abc", true}, {"a?c", "ac", false}, {"a*c", "abbbc", true}, {"a*c", "abbbd", false}, {"*b*", "abc", true},
		{"*ab", "aab", true}, {"a**c", "ac", true}, {"[ab]x", "bx", true}, {"[ab]x", "cx", false}, {"[^ab]x", "cx", true},
		{"[^ab]x", "ax", false}, {"[a-c]", "b", true}, {"[c-a]", "b", true}, {"[a-c]", "d", false}, {`[\]]`, "]", true},
		{`\*`, "*", true}, {`\*`, "a", false}, {`a\`, `a\`, true}, {"[", "a", false}, {"[a", "a", true}, {"[]", "a", false},
		{"user:*:name", "user:1:2:name", true}, {"*[0-9]", "abc5", true}, {"?", "\n", true},
	} {
		if got := globMatch(test.pattern, test.s); got != test.want {
			t.Errorf("globMatch(%q, %q) = %v", test.pattern, test.s, got)
		}
	}
	for pattern, want := range map[string]string{"a:*": "a:", "abc": "abc", "*": "", `a\*b?`: "a*b", `x\`: `x\`, "a[bc]": "a"} {
		if got := literalPrefix(pattern); got != want {
			t.Errorf("literalPrefix(%q) = %q, want %q", pattern, got, want)
		}
	}
	start := time.Now()
	if globMatch(strings.Repeat("*a", 30)+"b", strings.Repeat("a", 5000)) {
		t.Error("pathological pattern matched")
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("pathological pattern took %v", took)
	}
}

// Fuzz against the obvious recursive definition.
func FuzzGlobMatch(f *testing.F) {
	f.Add("a*b?[a-c]", "axxbyc")
	f.Add(`\*[^x]*`, "*yz")
	f.Fuzz(func(t *testing.T, pattern, s string) {
		if len(pattern) > 12 || len(s) > 12 {
			return
		}
		want := slowGlob(pattern, s)
		if got := globMatch(pattern, s); got != want {
			t.Fatalf("globMatch(%q, %q) = %v, want %v", pattern, s, got, want)
		}
		if want && !strings.HasPrefix(s, literalPrefix(pattern)) {
			t.Fatalf("%q matches %q but does not start with %q", s, pattern, literalPrefix(pattern))
		}
	})
}

func slowGlob(pattern, s string) bool {
	if pattern == "" {
		return s == ""
	}
	if pattern[0] == '*' {
		return slowGlob(pattern[1:], s) || s != "" && slowGlob(pattern, s[1:])
	}
	if s == "" {
		return false
	}
	width, ok := globMatchOne(pattern, s[0])
	return ok && slowGlob(pattern[width:], s[1:])
}

// A client that has sent a long pipeline of slow writes must see replies arrive
// while the rest is still running.
func TestSlowPipelineRepliesArriveEarly(t *testing.T) {
	store := newFakeStore()
	release := make(chan struct{})
	defer close(release)
	n := 0 // one connection, so one goroutine
	store.hook(func(op string) error {
		if op == "set" {
			if n++; n <= 2 {
				time.Sleep(flushEvery)
			} else {
				<-release
			}
		}
		return nil
	})
	c := dial(t, startServer(t, store, Config{}).tcp)
	c.write(strings.Repeat(encode("SET", "k", "v"), 5))
	if got := c.reply(); got != "+OK" {
		t.Fatalf("got %s", got)
	}
}

func TestSlowCommandsDoNotHoldUpEarlierReplies(t *testing.T) {
	for _, tc := range []struct{ op, command string }{
		{"checkpoint", encode("BACKUP", "b")},
		{"clear", encode("CLEAR", "k")},
		{"scan", encode("DBSIZE")},
		{"scan", encode("KEYS", "*")},
	} {
		t.Run(strings.Fields(tc.command)[2], func(t *testing.T) {
			store := newFakeStore()
			release := make(chan struct{})
			defer close(release)
			store.hook(func(op string) error {
				if op == tc.op {
					<-release
				}
				return nil
			})
			c := dial(t, startServer(t, store, Config{Backups: openBackups(t)}).tcp)
			c.write(encode("SET", "k", "v") + tc.command)
			if got := c.reply(); got != "+OK" {
				t.Fatalf("got %s", got)
			}
		})
	}
}
