package server

import (
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// randomCommand uses few keys, for commands to depend on each other.
func randomCommand(rng *rand.Rand) []string {
	key := fmt.Sprint("k", rng.Intn(6))
	value := fmt.Sprint(rng.Intn(5))
	switch rng.Intn(12) {
	case 0:
		value = strings.Repeat("x", rng.Intn(3000))
	case 1:
		value = strings.Repeat("large", 1<<rng.Intn(16))
	}
	commands := [][]string{
		{"SET", key, value}, {"SET", key, value}, {"SET", key, value, "NX"}, {"SET", key, value, "GET"},
		{"SET", key, value, "IFEQ", "1"}, {"SET", key, value, "IFEQ", "1", "GET"}, {"SET", key, value, "EX", "1000"},
		{"SET", key, value, "EX", "0"}, {"SET", key, value, "KEEPTTL"}, {"SET", key, value, "NONSENSE"}, {"SET", key},
		{"SETNX", key, value}, {"SETEX", key, "1000", value}, {"SETEX", key, "x", value}, {"PSETEX", key, "1000000", value},
		{"GET", key}, {"GET", key}, {"GET", key}, {"GET", ""}, {"STRLEN", key}, {"TYPE", key}, {"TTL", key},
		{"MGET", key, "k1", "k2"}, {"MSET", key, value, "k1", "1"}, {"MSET", key}, {"EXISTS", key, "k1", "k1"},
		{"DEL", key}, {"DEL", key, "k1", "k1"}, {"UNLINK", key}, {"DELIFEQ", key, value}, {"DELIFEQ", key, "1"},
		{"INCR", key}, {"INCR", key}, {"DECR", key}, {"INCRBY", key, "5"}, {"INCRBY", key, "x"}, {"DECRBY", key, "-9223372036854775808"},
		{"EXPIRE", key, "1000"}, {"EXPIRE", key, "-1"}, {"EXPIRE", key, "x"}, {"PERSIST", key}, {"DBSIZE"}, {"PING"}, {"ECHO", value},
		{"FROB", key}, {"SCAN", "0", "COUNT", "100"}, {"KEYS", "k*"}, {"CLEAR", "k1"}, {"", ""},
	}
	return commands[rng.Intn(len(commands))]
}

// A pipeline must get the replies that the same commands get one at a time,
// however it is cut into packets.
func TestPipelinesChangeNothing(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		c := dial(t, startServer(t, store, Config{}).tcp)
		for seed := range int64(40) {
			rng := rand.New(rand.NewSource(seed))
			if got := c.do("CLEAR", ""); got[0] != ':' {
				t.Fatal(got)
			}
			commands := make([][]string, 1+rng.Intn(400))
			want := make([]string, len(commands))
			var all strings.Builder
			for i := range commands {
				commands[i] = randomCommand(rng)
				want[i] = c.do(commands[i]...)
				all.WriteString(encode(commands[i]...))
			}
			if got := c.do("CLEAR", ""); got[0] != ':' {
				t.Fatal(got)
			}
			go func() {
				for rest := all.String(); rest != ""; {
					n := len(rest)
					if rng.Intn(3) > 0 {
						n = 1 + rng.Intn(min(n, 1<<rng.Intn(18)))
					}
					if _, err := c.Write([]byte(rest[:n])); err != nil {
						t.Error(err)
						return
					}
					rest = rest[n:]
				}
			}()
			for i := range commands {
				if got := c.reply(); got != want[i] {
					t.Fatalf("seed %d, command %d %.80q: got %.200s, want %.200s", seed, i, commands[i], got, want[i])
				}
			}
		}
	})
}

func durableStore(t *testing.T) *engine.DB {
	t.Helper()
	db, err := engine.Open(engine.Options{Dir: t.TempDir(), Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestPipelineSharesSyncs(t *testing.T) {
	db := durableStore(t)
	c := dial(t, startServer(t, db, Config{}).tcp)
	const n = 2000
	var all strings.Builder
	for i := range n {
		all.WriteString(encode("SET", fmt.Sprint("k", i), strings.Repeat("v", 100)))
	}
	before := db.Stats().WALSyncs
	go c.Write([]byte(all.String()))
	for range n {
		if got := c.reply(); got != "+OK" {
			t.Fatal(got)
		}
	}
	if syncs := db.Stats().WALSyncs - before; syncs > n/20 {
		t.Errorf("%d writes took %d syncs", n, syncs)
	}
	if got := c.do("DBSIZE"); got != fmt.Sprint(":", n) {
		t.Error(got)
	}
}

func TestPipelineOverTLS(t *testing.T) {
	serverConfig, clientConfig := testCertificate(t)
	c := dial(t, startServer(t, durableStore(t), Config{TLS: serverConfig}).tcp)
	secure := tls.Client(c.Conn, clientConfig)
	c.Conn = secure
	c.r.Reset(secure)
	c.write(strings.Repeat(encode("INCR", "n"), 1000))
	for i := range 1000 {
		if got := c.reply(); got != fmt.Sprint(":", i+1) {
			t.Fatal(got)
		}
	}
}

// Whatever ends the pipeline, the commands before it are run and answered.
func TestEndOfPipeline(t *testing.T) {
	set := encode("SET", "k", "v") + encode("INCR", "n")
	for _, test := range []struct{ name, last, want string }{
		{"quit", encode("QUIT") + encode("SET", "k", "not reached"), "+OK"},
		{"protocol error", "*1\r\nGET\r\n", "-ERR Protocol error: expected '$', got 'G'"},
		{"end of input", "", ""},
		{"cut off", "*2\r\n$3\r\nGE", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := newFakeStore()
			c := dial(t, startServer(t, store, Config{}).tcp)
			c.write(set + test.last)
			c.Conn.(*net.TCPConn).CloseWrite()
			want := []string{"+OK", ":1"}
			if test.want != "" {
				want = append(want, test.want)
			}
			for _, w := range want {
				if got := c.reply(); got != w {
					t.Fatalf("got %s, want %s", got, w)
				}
			}
			c.expectClosed()
			if e, err := store.Get("k"); err != nil || string(e.Value) != "v" {
				t.Errorf("got %q, %v", e.Value, err)
			}
		})
	}
	t.Run("subscribe", func(t *testing.T) {
		c := dial(t, startServer(t, newFakeStore(), Config{}).tcp)
		c.write(set + encode("SUBSCRIBE", "ch") + encode("SET", "k", "v") + encode("UNSUBSCRIBE") + encode("GET", "n") + set)
		for _, want := range []string{
			"+OK", ":1", `["subscribe" "ch" :1]`, "-ERR Can't execute 'set': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
			`["unsubscribe" "ch" :0]`, `"1"`, "+OK", ":2",
		} {
			if got := c.reply(); got != want {
				t.Fatalf("got %s, want %s", got, want)
			}
		}
	})
	t.Run("disconnect", func(t *testing.T) {
		store := newFakeStore()
		c := dial(t, startServer(t, store, Config{}).tcp)
		c.write(set)
		c.Close()
		eventually(t, "the commands have run", func() bool { _, err := store.Get("n"); return err == nil })
	})
}

func TestPanicInAPipeline(t *testing.T) {
	store := newFakeStore()
	n := 0
	store.hook(func(op string) error {
		if op == "set" {
			if n++; n == 2 {
				panic("test")
			}
		}
		return nil
	})
	c := dial(t, startServer(t, store, Config{}).tcp)
	c.write(strings.Repeat(encode("SET", "k", "v"), 3))
	if got := c.reply(); got != "+OK" {
		t.Fatal(got)
	}
	if got := c.reply(); got != "-ERR internal error" {
		t.Fatal(got)
	}
}

func TestPipelineWithAFailingDisk(t *testing.T) {
	store := newFakeStore()
	store.hook(func(op string) error {
		if op == "set" {
			return fmt.Errorf("%w: disk full", engine.ErrStorage)
		}
		return nil
	})
	c := dial(t, startServer(t, store, Config{}).tcp)
	c.write(encode("INCR", "n") + encode("SET", "n", "v") + encode("GET", "n"))
	for _, want := range []string{":1", "-ERR", `"1"`} {
		if got := c.reply(); !strings.HasPrefix(got, want) {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

// Replies that arrive after a pause go out together too.
func TestPipelineAfterAPause(t *testing.T) {
	c := dial(t, startServer(t, newFakeStore(), Config{}).tcp)
	if got := c.do("PING"); got != "+PONG" {
		t.Fatal(got)
	}
	time.Sleep(flushEvery + 50*time.Millisecond)
	c.write(strings.Repeat(encode("PING"), 20))
	buf := make([]byte, 1000)
	n, err := c.Read(buf)
	if want := strings.Repeat("+PONG\r\n", 20); err != nil || string(buf[:n]) != want {
		t.Errorf("the first packet has %q, %v", buf[:n], err)
	}
}

func TestSmallCommandsDoNotAllocate(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	db := realStore(t)
	if err := db.Put("key", []byte("value"), 0); err != nil {
		t.Fatal(err)
	}
	c := dial(t, startServer(t, db, Config{}).tcp)
	one := encode("GET", "key")
	block, replies := []byte(strings.Repeat(one, 100)), make([]byte, 100*len("$5\r\nvalue\r\n"))
	perCommand := testing.AllocsPerRun(200, func() {
		if _, err := c.Write(block); err != nil {
			t.Fatal(err)
		}
		for n := 0; n < len(replies); {
			m, err := c.Read(replies[n:])
			if err != nil && !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			n += m
		}
	}) / 100
	if perCommand > 3 {
		t.Errorf("%.1f allocations per GET", perCommand)
	}
}
