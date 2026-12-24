package server

import (
	"io"
	"math/rand/v2"
	"net"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/testport"
)

// These tests send the same commands to this server and to a real redis-server
// and compare the replies byte for byte. They are skipped if none is installed,
// or if it is older than 8.4, which is when SET gained IFEQ.

func startRedis(t *testing.T, args ...string) string {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed")
	}
	port := strconv.Itoa(testport.Free(t))
	addr := net.JoinHostPort("127.0.0.1", port)
	cmd := exec.Command(bin, append([]string{"--port", port, "--bind", "127.0.0.1", "--dir", t.TempDir(),
		"--save", "", "--appendonly", "no", "--logfile", "", "--daemonize", "no"}, args...)...)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	eventually(t, "redis-server accepts connections", func() bool {
		nc, err := net.Dial("tcp", addr)
		if err != nil {
			return false
		}
		nc.Close()
		return true
	})
	return addr
}

func requireIFEQ(t *testing.T, addr string) {
	t.Helper()
	if got := dial(t, addr).do("SET", "probe", "v", "IFEQ", "x"); got != "nil" {
		t.Skipf("this redis-server is too old for the comparison: SET IFEQ gives %s", got)
	}
	dial(t, addr).do("DEL", "probe")
}

// words splits a command, with "quoted" arguments in Go syntax.
func words(s string) []string {
	var out []string
	for s = strings.TrimSpace(s); s != ""; s = strings.TrimSpace(s) {
		if s[0] == '"' {
			q, err := strconv.QuotedPrefix(s)
			if err != nil {
				panic(s)
			}
			w, _ := strconv.Unquote(q)
			out, s = append(out, w), s[len(q):]
			continue
		}
		w, rest, _ := strings.Cut(s, " ")
		out, s = append(out, w), rest
	}
	return out
}

func TestRepliesMatchRedis(t *testing.T) {
	addr := startRedis(t)
	requireIFEQ(t, addr)
	past := strconv.FormatInt(time.Now().Unix()-100, 10)
	soon := strconv.FormatInt(time.Now().Unix()+1000, 10)
	const big = "9223372036854775807"
	corpus := []string{
		`PING`, `PING hello`, `PING a b`, `ping`, `ECHO hi`, `ECHO`, `ECHO "\x00\r\n\xff"`, `SELECT 0`, `SELECT x`,
		`NOSUCH`, `NOSUCH a "b c"`, `"a\r\nb" c`, `GET`, `GET a b`, `SET a`, `DEL`, `MGET`, `MSET a`, `EXISTS`, `INCR`, `TTL`,
		`CLIENT`, `CLIENT GETNAME`, `CLIENT SETNAME me`, `CLIENT GETNAME`, `CLIENT SETNAME "a b"`, `CLIENT NOSUCH`, `CLIENT ID x`,
		`CLIENT SETINFO LIB-NAME x`, `CLIENT SETINFO LIB-VER 1`,
		`AUTH x`, `AUTH default x`, `AUTH`, `AUTH a b c`, `HELLO x`, `HELLO 1`, `HELLO 2 NOSUCH`, `HELLO 2 AUTH a`,

		`GET a`, `SET a 1`, `GET a`, `SET a ""`, `GET a`, `SET a "\x00\r\n\xff"`, `GET a`, `STRLEN a`, `STRLEN gone`,
		`SET a 2 NX`, `SET b 2 NX`, `SET gone 2 XX`, `SET b 3 XX`, `SET b 3 NX XX`, `SET b 3 NX NX`, `SET b 3 nx`, `SET b 3 BOGUS`,
		`SET b 4 GET`, `SET gone 4 XX GET`, `SET new 4 GET`, `SET new 5 NX GET`, `GET new`, `DEL new`,
		`SET b 5 IFEQ 4`, `SET b 6 IFEQ 4`, `GET b`, `SET gone 6 IFEQ 4`, `SET b 6 IFEQ`, `SET b 6 IFEQ 5 NX`, `SET b 6 IFEQ 5 GET`,
		`SET b 7 EX 100`, `TTL b`, `SET b 8 KEEPTTL`, `TTL b`, `SET b 9`, `TTL b`, `SET b 9 PX 100000`, `PTTL b`,
		`SET b 9 EXAT ` + soon, `TTL b`, `SET b 9 PXAT ` + soon + `000`, `TTL b`, `SET b 9 EXAT ` + past, `GET b`,
		`SET b 9 EX 0`, `SET b 9 EX -1`, `SET b 9 EX x`, `SET b 9 EX`, `SET b 9 EX 1.5`, `SET b 9 EX ` + big, `SET b 9 PX ` + big,
		`SET b 9 EX 10 PX 10`, `SET b 9 EX 10 KEEPTTL`, `SET b 9 KEEPTTL EX 10`, `SET b 9 KEEPTTL KEEPTTL`, `SET b 9 EX 0 BOGUS`, `SET b 9 EXAT 0`,
		`SETNX c 1`, `SETNX c 2`, `GET c`, `SETEX c 100 x`, `TTL c`, `SETEX c 0 x`, `SETEX c x x`, `SETEX c -1 x`, `PSETEX c 100000 x`, `PSETEX c 0 x`, `SETEX c 1`,

		`MSET x 1 y 2 x 3`, `MGET x y gone x`, `MSET x 1 y`, `EXISTS x x y gone`, `DEL x x gone`, `UNLINK y gone`, `UNLINK`, `DEL gone`,
		`TYPE c`, `TYPE gone`, `PERSIST c`, `PERSIST c`, `PERSIST gone`, `TTL c`, `PTTL c`, `TTL gone`, `PTTL gone`,
		`EXPIRE c 100`, `TTL c`, `EXPIRE gone 100`, `EXPIRE c x`, `EXPIRE c`, `EXPIRE c 1.5`, `EXPIRE c ` + big, `PEXPIRE c 200000`, `TTL c`, `PEXPIRE c ` + big,
		`EXPIREAT c ` + soon, `TTL c`, `PEXPIREAT c ` + soon + `000`, `TTL c`, `EXPIREAT c ` + big, `PEXPIREAT c x`, `PEXPIRE c x`,
		`EXPIRE c -1`, `EXISTS c`, `SET c 1`, `EXPIREAT c ` + past, `EXISTS c`, `SET c 1`, `EXPIRE c 0`, `EXISTS c`,

		`INCR n`, `INCR n`, `DECR n`, `INCRBY n 10`, `DECRBY n 3`, `GET n`, `INCRBY n -20`, `DECRBY n -20`, `INCRBY n x`, `INCRBY n 1.0`, `INCRBY n " 1"`, `INCRBY n +1`, `INCRBY n 01`, `INCRBY n`,
		`SET n abc`, `INCR n`, `SET n " 1"`, `INCR n`, `SET n 01`, `INCR n`, `SET n -0`, `INCR n`, `SET n ""`, `INCR n`, `SET n 1.0`, `INCR n`,
		`SET n ` + big, `INCR n`, `INCRBY n 1`, `DECR n`, `DECRBY n -9223372036854775808`, `SET n -9223372036854775808`, `DECR n`, `INCR n`,
		`SET n 5 EX 100`, `INCR n`, `TTL n`,

		`DEL a b c n x y`, `DBSIZE`, `MSET user:1 a user:2 b other c "a*b" d`, `DBSIZE`, `KEYS *`, `KEYS user:*`, `KEYS user:?`, `KEYS [ou]*`, `KEYS a\*b`, `KEYS nothing`, `KEYS`,
		`SCAN x`, `SCAN 0 COUNT 0`, `SCAN 0 COUNT x`, `SCAN 0 BOGUS 1`, `SCAN 0 MATCH`, `SCAN`, `SCAN 0 COUNT 100`, `SCAN 0 MATCH user:* COUNT 100`, `SCAN 0 TYPE string COUNT 100`, `SCAN 0 TYPE list COUNT 100`,
		`PUBLISH ch msg`, `PUBLISH ch`, `UNSUBSCRIBE`, `UNSUBSCRIBE ch`, `SUBSCRIBE`,
		`SUBSCRIBE ch1 ch2 ch1`, `PING`, `PING x`, `GET a`, `SET a b`, `NOSUCH`, `UNSUBSCRIBE ch1`, `UNSUBSCRIBE`, `PING`,
		`COMMAND COUNT x`, `COMMAND NOSUCH`, `COMMAND INFO nosuch`, `QUIT`,
	}
	redis, sider := dial(t, addr), dial(t, startServer(t, realStore(t), Config{}).tcp)
	for _, line := range corpus {
		diffCommand(t, redis, sider, line)
	}
	redis, sider = dial(t, addr), dial(t, sider.RemoteAddr().String())
	for line := range intended {
		redis.do("SET", "k", "v")
		sider.do("SET", "k", "v")
		diffCommand(t, redis, sider, line)
	}
}

// Random commands on a few keys, so that they meet each other's results.
func TestRandomRepliesMatchRedis(t *testing.T) {
	addr := startRedis(t)
	requireIFEQ(t, addr)
	redis, sider := dial(t, addr), dial(t, startServer(t, realStore(t), Config{}).tcp)
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewPCG(seed, 0))
	pick := func(from ...string) string { return from[rng.IntN(len(from))] }
	key := func() string { return pick("a", "b", "c", "d") }
	value := func() string { return pick("0", "1", "-7", "10", "x", `""`, "9223372036854775807") }
	ttl := func() string { return pick("0", "-1", "500", "7000", "x") }
	for range 4000 {
		line := ""
		switch rng.IntN(16) {
		case 0, 1, 2, 3:
			line = "SET " + key() + " " + value()
			options := []string{"NX", "XX", "GET", "KEEPTTL", "EX " + ttl(), "IFEQ " + value()}
			for _, i := range rng.Perm(len(options))[:rng.IntN(3)] {
				line += " " + options[i]
			}
		case 4, 5:
			line = "GET " + key()
		case 6:
			line = pick("DEL ", "UNLINK ", "EXISTS ", "MGET ") + key() + " " + key()
		case 7:
			line = "MSET " + key() + " " + value() + " " + key() + " " + value()
		case 8, 9:
			line = pick("INCR ", "DECR ") + key()
		case 10:
			line = pick("INCRBY ", "DECRBY ") + key() + " " + value()
		case 11:
			line = "EXPIRE " + key() + " " + ttl()
		case 12:
			line = pick("TTL ", "PERSIST ", "STRLEN ", "TYPE ") + key()
		case 13:
			line = pick("SETNX ", "GET ") + key() + pick("", " "+value())
		case 14:
			line = "SETEX " + key() + " " + ttl() + " " + value()
		case 15:
			line = pick("KEYS *", "KEYS [ab]", "DBSIZE", "SCAN 0 COUNT 100")
		}
		if diffCommand(t, redis, sider, line); t.Failed() {
			return
		}
	}
}

func TestAuthAndProtocolErrorsMatchRedis(t *testing.T) {
	addr := startRedis(t, "--requirepass", "tok")
	sider := startServer(t, realStore(t), Config{AuthToken: "tok"}).tcp
	for _, session := range [][]string{
		{"GET a", "NOSUCH", "GET", "HELLO 2", "AUTH bad", "AUTH default bad", "AUTH nobody tok", "GET a", "AUTH tok", "GET a", "AUTH bad", "GET a"},
		{"AUTH default tok", "SET a 1"},
		{"HELLO 2 AUTH default bad", "GET a"},
		{"QUIT"},
	} {
		a, b := dial(t, addr), dial(t, sider)
		for _, line := range session {
			diffCommand(t, a, b, line)
		}
	}
	auth := encode("AUTH", "tok")
	for _, raw := range []string{
		"*x\r\n", "*1\r\nfoo\r\n", "*1\r\n$x\r\n", "*1\r\n$-1\r\n", "*99999999999\r\n",
		"*100\r\n", "*1\r\n$20000\r\n",
		auth + "*0\r\n*-1\r\n" + encode("PING") + "*x\r\n", auth + "*1\r\n$99999999999\r\n", auth + "*1\r\n$x\r\n", auth + "*99999999999\r\n", auth + encode("PING") + "*2\r\n$4\r\nPING\r\n:1\r\n",
	} {
		answer := func(addr string) string {
			c := dial(t, addr)
			c.write(raw)
			all, err := io.ReadAll(c.r)
			if err != nil {
				t.Errorf("%q: %s did not close the connection: %v", raw, addr, err)
			}
			return string(all)
		}
		if want, got := answer(addr), answer(sider); got != want {
			t.Errorf("%q:\n  sider %q\n  redis %q", raw, got, want)
		}
	}
}

// intended lists the commands whose replies differ on purpose, with the reply
// expected from this server.
var intended = map[string]string{
	// One database, strings only.
	"SELECT 1":        "-ERR DB index is out of range",
	"LPUSH l x":       "-ERR unknown command 'LPUSH', with args beginning with: 'l' 'x' ",
	"FLUSHALL":        "-ERR unknown command 'FLUSHALL'", // use CLEAR ""
	"CONFIG GET save": "-ERR unknown command 'CONFIG', with args beginning with: 'GET' 'save' ",
	// The engine reserves the empty key.
	`SET "" v`: "-ERR key is empty",
	// Refused rather than ignored.
	"EXPIRE k 10 NX": "-ERR Unsupported option NX",
	// Taken as a time in the past, like any other negative number.
	"EXPIRE k -9223372036854775808": ":1",
}

func diffCommand(t *testing.T, redis, sider *client, line string) {
	t.Helper()
	args := words(line)
	ask := func(c *client) string {
		c.write(encode(args...))
		replies := []string{c.reply()}
		if name := strings.ToUpper(args[0]); strings.HasSuffix(name, "SUBSCRIBE") {
			for range len(args) - 2 { // one per channel
				replies = append(replies, c.reply())
			}
		}
		return strings.Join(replies, " ")
	}
	want, got := ask(redis), ask(sider)
	if reply, ok := intended[line]; ok {
		if got != reply || got == want {
			t.Errorf("%s: got %s, listed as intended %s, Redis says %s", line, got, reply, want)
		}
		return
	}
	if got != want && !sameButForTiming(args[0], got, want) && !sameKeys(args[0], got, want) {
		t.Errorf("%s:\n  sider %s\n  redis %s", line, got, want)
	}
}

// sameButForTiming allows for a second passing between two TTL replies.
func sameButForTiming(cmd, got, want string) bool {
	limit := map[string]int{"TTL": 1, "PTTL": 1000}[strings.ToUpper(cmd)]
	a, err1 := strconv.Atoi(strings.TrimPrefix(got, ":"))
	b, err2 := strconv.Atoi(strings.TrimPrefix(want, ":"))
	return limit > 0 && err1 == nil && err2 == nil && a > 0 && b > 0 && max(a-b, b-a) <= limit
}

// sameKeys ignores the order of KEYS and SCAN, which Redis leaves undefined.
func sameKeys(cmd, got, want string) bool {
	if cmd := strings.ToUpper(cmd); cmd != "KEYS" && cmd != "SCAN" {
		return false
	}
	sorted := func(s string) []string {
		keys := strings.Fields(strings.NewReplacer("[", " ", "]", " ").Replace(s))
		slices.Sort(keys)
		return keys
	}
	return slices.Equal(sorted(got), sorted(want))
}
