package client

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestClient(t *testing.T, opts Options) *Client {
	t.Helper()
	c, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting until %s", what)
}

func TestCommands(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr})
	ctx := testContext(t)

	if _, err := c.Get(ctx, "missing"); !errors.Is(err, ErrNil) {
		t.Fatalf("Get missing: %v", err)
	}
	for _, v := range [][]byte{{}, []byte("a\r\nDEL x\r\n\x00\xff"), bytes.Repeat([]byte("0123456789abcdef"), 60_000)} {
		if !must[bool](t)(c.Set(ctx, "k\r\n\x00", v, SetOptions{})) {
			t.Fatal("plain Set not written")
		}
		if got := must[[]byte](t)(c.Get(ctx, "k\r\n\x00")); !bytes.Equal(got, v) || got == nil {
			t.Fatalf("round trip of %d bytes gave %d bytes", len(v), len(got))
		}
	}

	set := func(key, val string, o SetOptions) bool {
		t.Helper()
		return must[bool](t)(c.Set(ctx, key, []byte(val), o))
	}
	one, wrong := []byte("1"), []byte(nil)
	if set("cond", "1", SetOptions{XX: true}) || !set("cond", "1", SetOptions{NX: true}) || set("cond", "2", SetOptions{NX: true}) {
		t.Fatal("NX/XX wrong")
	}
	if set("cond", "2", SetOptions{IfEqual: &wrong}) || !set("cond", "2", SetOptions{IfEqual: &one, TTL: time.Minute}) {
		t.Fatal("IfEqual wrong")
	}
	if d := must[time.Duration](t)(c.TTL(ctx, "cond")); d <= 55*time.Second || d > time.Minute {
		t.Fatalf("TTL = %v", d)
	}
	set("cond", "3", SetOptions{KeepTTL: true})
	if !must[bool](t)(c.Persist(ctx, "cond")) || must[bool](t)(c.Persist(ctx, "cond")) {
		t.Fatal("Persist wrong")
	}
	if d := must[time.Duration](t)(c.TTL(ctx, "cond")); d != NoExpiry {
		t.Fatalf("TTL of persistent key = %v", d)
	}
	if _, err := c.TTL(ctx, "missing"); !errors.Is(err, ErrNil) {
		t.Fatalf("TTL missing: %v", err)
	}
	if !must[bool](t)(c.Expire(ctx, "cond", time.Hour)) || must[bool](t)(c.Expire(ctx, "missing", time.Hour)) {
		t.Fatal("Expire wrong")
	}

	if must[int64](t)(c.Incr(ctx, "n")) != 1 || must[int64](t)(c.IncrBy(ctx, "n", -11)) != -10 {
		t.Fatal("Incr wrong")
	}
	set("text", "x", SetOptions{})
	var refused ServerError
	if _, err := c.Incr(ctx, "text"); !errors.As(err, &refused) || !strings.Contains(err.Error(), "not an integer") {
		t.Fatalf("Incr of text: %v", err)
	}

	if err := c.MSet(ctx, map[string][]byte{"m1": []byte("v1"), "m2": {}}); err != nil {
		t.Fatal(err)
	}
	vals := must[[][]byte](t)(c.MGet(ctx, "m1", "missing", "m2"))
	if string(vals[0]) != "v1" || vals[1] != nil || vals[2] == nil || len(vals[2]) != 0 {
		t.Fatalf("MGet = %q", vals)
	}
	if must[int64](t)(c.Exists(ctx, "m1", "m2", "missing")) != 2 || must[int64](t)(c.Del(ctx, "m1", "missing")) != 1 {
		t.Fatal("Exists/Del wrong")
	}
	if must[int64](t)(c.Del(ctx)) != 0 {
		t.Fatal("Del of nothing")
	}

	var want []string
	for i := range 7 {
		k := fmt.Sprintf(`p*[a]\?%d`, i)
		want = append(want, k)
		set(k, "", SetOptions{})
	}
	set(`pX[a]\?0`, "", SetOptions{})
	var got []string
	for k, err := range c.Scan(ctx, `p*[a]\?`) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, k)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Scan = %q", got)
	}
	for range c.Scan(ctx, "p") {
		break
	}
	if n := must[int64](t)(c.ClearPrefix(ctx, "p*")); n != 7 {
		t.Fatalf("ClearPrefix = %d", n)
	}

	type doc struct{ A string }
	must[bool](t)(c.SetJSON(ctx, "json", doc{"x\ny"}, SetOptions{}))
	var d doc
	if err := c.GetJSON(ctx, "json", &d); err != nil || d.A != "x\ny" {
		t.Fatalf("GetJSON = %+v, %v", d, err)
	}
	if err := c.GetJSON(ctx, "missing", &d); !errors.Is(err, ErrNil) {
		t.Fatalf("GetJSON missing: %v", err)
	}
	if err := c.GetJSON(ctx, "text", &d); err == nil || errors.Is(err, ErrNil) {
		t.Fatalf("GetJSON of bad JSON: %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if n := f.acceptedConns(); n != 1 {
		t.Fatalf("sequential commands used %d connections", n)
	}
}

func TestInvalidArgumentsAreNotSent(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr})
	ctx := testContext(t)
	v := []byte("v")
	for name, o := range map[string]SetOptions{
		"NX+XX": {NX: true, XX: true}, "NX+IfEqual": {NX: true, IfEqual: &v},
		"negative TTL": {TTL: -1}, "TTL+KeepTTL": {TTL: time.Second, KeepTTL: true},
	} {
		if _, err := c.Set(ctx, "k", v, o); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := c.Expire(ctx, "k", 0); err == nil {
		t.Error("Expire 0 accepted")
	}
	if _, err := c.ClearPrefix(ctx, ""); err == nil {
		t.Error("empty ClearPrefix accepted")
	}
	p := c.Pipeline()
	good := p.Incr("n")
	p.Expire("n", -time.Second)
	if err := p.Exec(ctx); err == nil {
		t.Error("pipeline with an invalid command accepted")
	}
	if _, err := good.Result(); err == nil {
		t.Error("command of a refused pipeline reports success")
	}
	if f.acceptedConns() != 0 {
		t.Error("something was sent")
	}
	for _, o := range []Options{{}, {Addr: "nohost"}, {Addr: "h:1", PoolSize: -1}, {Addr: "h:1", ReadTimeout: -1}} {
		if _, err := New(o); err == nil {
			t.Errorf("New(%+v) accepted", o)
		}
	}
}

func TestDurationsRoundUp(t *testing.T) {
	for d, want := range map[time.Duration]string{1: "1", time.Millisecond: "1", time.Millisecond + 1: "2", math.MaxInt64: "9223372036855"} {
		if got := millis(d); got != want {
			t.Errorf("millis(%d) = %s, want %s", d, got, want)
		}
	}
	if d, err := ttlCmd("k").decode(reply{kind: ':', num: math.MaxInt64}); err != nil || d != math.MaxInt64 {
		t.Errorf("huge TTL = %v, %v", d, err)
	}
}

func TestAuth(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) { f.token = "s3cret\r\n" })
	ctx := testContext(t)
	good := newTestClient(t, Options{Addr: f.Addr, Token: "s3cret\r\n"})
	if _, err := good.Set(ctx, "k", nil, SetOptions{}); err != nil {
		t.Fatal(err)
	}
	before := f.acceptedConns()
	bad := newTestClient(t, Options{Addr: f.Addr, Token: "nope"})
	var refused ServerError
	if err := bad.Ping(ctx); !errors.As(err, &refused) || !strings.Contains(string(refused), "WRONGPASS") {
		t.Fatalf("wrong token: %v", err)
	} else if strings.Contains(err.Error(), "nope") {
		t.Fatalf("error leaks the token: %v", err)
	}
	if n := f.acceptedConns() - before; n != 1 {
		t.Fatalf("a refused token was tried %d times", n)
	}
	none := newTestClient(t, Options{Addr: f.Addr})
	if _, err := none.Get(ctx, "k"); !errors.As(err, &refused) || !strings.Contains(string(refused), "NOAUTH") {
		t.Fatalf("no token: %v", err)
	}
	if err := none.Ping(ctx); !errors.As(err, &refused) || !strings.Contains(string(refused), "NOAUTH") {
		t.Fatalf("Ping without a token: %v", err)
	}
	if err := good.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

// Connecting takes several round trips. A timeout that is long enough for a
// command but not for that must not keep the pool empty for good.
func TestConnectingOutlivesTheCaller(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.token = "tok"
		f.intercept = func(_ *fakeConn, args []string) bool {
			if args[0] == "AUTH" {
				time.Sleep(200 * time.Millisecond)
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr, Token: "tok", PoolSize: 1})
	get := func() error {
		ctx, cancel := context.WithTimeout(testContext(t), 50*time.Millisecond)
		defer cancel()
		_, err := c.Get(ctx, "k")
		return err
	}
	start := time.Now()
	if err := get(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first call: %v", err)
	}
	if took := time.Since(start); took > 150*time.Millisecond {
		t.Fatalf("the caller waited %v", took)
	}
	eventually(t, "a later call finds the connection", func() bool { return errors.Is(get(), ErrNil) })
	if n := f.acceptedConns(); n != 1 {
		t.Fatalf("%d connections were made", n)
	}

	// Closing the client ends a dial nobody waits for.
	c = newTestClient(t, Options{Addr: f.Addr, Token: "tok"})
	get()
	c.Close()
}

func TestTLS(t *testing.T) {
	checkLeaks(t)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	f := startFake(t, func(f *Fake) {
		f.token = "tok"
		f.tls = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	})
	ctx := testContext(t)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	c := newTestClient(t, Options{Addr: f.Addr, Token: "tok", TLS: &tls.Config{RootCAs: roots}, MaxRetries: -1})
	big := bytes.Repeat([]byte("x"), 1<<20)
	must[bool](t)(c.Set(ctx, "k", big, SetOptions{}))
	if got := must[[]byte](t)(c.Get(ctx, "k")); !bytes.Equal(got, big) {
		t.Fatal("value changed")
	}
	if n := f.acceptedConns(); n != 1 {
		t.Fatalf("the liveness check rejected a healthy TLS connection: %d connections", n)
	}
	f.DropConnections()
	eventually(t, "the client can know that its connections are gone", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return f.openConns() == 0 && !slices.ContainsFunc(c.idle, func(cn *conn) bool { return !cn.stale() })
	})
	if _, err := c.Incr(ctx, "n"); err != nil {
		t.Fatalf("after a drop: %v", err)
	}

	untrusting := newTestClient(t, Options{Addr: f.Addr, Token: "tok", TLS: &tls.Config{}})
	if err := untrusting.Ping(ctx); err == nil {
		t.Fatal("an unknown certificate was accepted")
	}
}

// A late or broken reply must never be handed to the next command.
func TestBadExchangeNeverPoisonsPool(t *testing.T) {
	cases := map[string]struct {
		attack func(fc *fakeConn)
		check  func(error) bool
	}{
		"silence then late reply": {func(fc *fakeConn) {
			time.Sleep(120 * time.Millisecond)
			fc.send("$4\r\nEVIL\r\n")
		}, isTimeout},
		"partial then rest": {func(fc *fakeConn) {
			fc.send("$4\r\nEV")
			time.Sleep(120 * time.Millisecond)
			fc.send("IL\r\n")
		}, isTimeout},
		"partial then close": {func(fc *fakeConn) { fc.send("$4\r\nEV"); fc.Close() }, nil},
		"close":              {func(fc *fakeConn) { fc.Close() }, nil},
		"wrong type":         {func(fc *fakeConn) { fc.send("+EVIL\r\n") }, isProtocol},
		"array":              {func(fc *fakeConn) { fc.send("*1\r\n$4\r\nEVIL\r\n") }, isProtocol},
		"garbage":            {func(fc *fakeConn) { fc.send("HTTP/1.1 400 Bad Request\r\n\r\n") }, isProtocol},
		"huge length":        {func(fc *fakeConn) { fc.send("$99999999999\r\n") }, isProtocol},
		"negative length":    {func(fc *fakeConn) { fc.send("$-5\r\n") }, isProtocol},
		"bad trailer":        {func(fc *fakeConn) { fc.send("$4\r\nEVILxx$4\r\nEVIL\r\n") }, isProtocol},
		"nested arrays":      {func(fc *fakeConn) { fc.send(strings.Repeat("*1\r\n", 100)) }, isProtocol},
		"endless line":       {func(fc *fakeConn) { fc.send("+" + strings.Repeat("x", 1<<17)) }, isProtocol},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			checkLeaks(t)
			f := startFake(t, func(f *Fake) {
				f.intercept = func(fc *fakeConn, args []string) bool {
					if args[0] == "GET" && args[1] == "bait" {
						tc.attack(fc)
						return true
					}
					return false
				}
			})
			c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 1, ReadTimeout: 50 * time.Millisecond, MaxRetries: -1})
			ctx := testContext(t)
			must[bool](t)(c.Set(ctx, "good", []byte("value"), SetOptions{}))
			v, err := c.Get(ctx, "bait")
			if err == nil || errors.Is(err, ErrNil) || v != nil || (tc.check != nil && !tc.check(err)) {
				t.Fatalf("bait = %q, %v", v, err)
			}
			for range 3 {
				if got := must[[]byte](t)(c.Get(ctx, "good")); string(got) != "value" {
					t.Fatalf("next command read %q", got)
				}
			}
			if n := f.acceptedConns(); n != 2 {
				t.Fatalf("used %d connections, want the bad one replaced once", n)
			}
		})
	}
}

func isProtocol(err error) bool { return errors.Is(err, ErrProtocol) }

// Extra bytes after a valid reply make the next reply the wrong one, whether
// they arrive with it or while the connection is idle.
func TestUnsolicitedDataDiscardsConnection(t *testing.T) {
	for _, delay := range []time.Duration{0, 20 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			checkLeaks(t)
			f := startFake(t, func(f *Fake) {
				f.intercept = func(fc *fakeConn, args []string) bool {
					if args[0] != "GET" || args[1] != "bait" {
						return false
					}
					if delay == 0 {
						fc.send("$2\r\nok\r\n$4\r\nEVIL\r\n")
					} else {
						fc.send("$2\r\nok\r\n")
						time.Sleep(delay)
						fc.send("$4\r\nEVIL\r\n")
					}
					return true
				}
			})
			c := newTestClient(t, Options{Addr: f.Addr, MaxRetries: -1})
			ctx := testContext(t)
			must[[]byte](t)(c.Get(ctx, "bait"))
			time.Sleep(3 * delay)
			if v, err := c.Get(ctx, "missing"); !errors.Is(err, ErrNil) {
				t.Fatalf("delay %v: read a stray reply: %q, %v", delay, v, err)
			}
		})
	}
}

func TestCancelInterruptsAndDiscards(t *testing.T) {
	checkLeaks(t)
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "GET" && args[1] == "slow" {
				started <- struct{}{}
				<-release
				fc.send("$4\r\nEVIL\r\n")
				return true
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 1, ReadTimeout: time.Minute})
	ctx, cancel := context.WithCancel(testContext(t))
	go func() { <-started; cancel() }()
	begin := time.Now()
	if _, err := c.Get(ctx, "slow"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Get: %v", err)
	}
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("cancel took %v", d)
	}
	close(release)
	if _, err := c.Get(testContext(t), "missing"); !errors.Is(err, ErrNil) {
		t.Fatalf("after cancel: %v", err)
	}
	short, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	if _, err := c.Get(short, "missing"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired context: %v", err)
	}
	if len(c.slots) != 0 {
		t.Fatalf("%d pool slots leaked", len(c.slots))
	}
}

// A backup or a large CLEAR may keep the server silent for longer than
// ReadTimeout, which must still apply to whatever uses the connection next.
func TestSlowCommandsWaitLongerThanReadTimeout(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			switch {
			case args[0] == "BACKUP" && len(args) == 1:
				time.Sleep(300 * time.Millisecond)
				fc.send(bulk("chosen"))
			case args[0] == "CLEAR":
				time.Sleep(300 * time.Millisecond)
				fc.send(":7\r\n")
			case args[0] == "BACKUP" && args[1] == "mine":
				fc.send(bulk("mine"))
			case args[0] == "BACKUP":
				fc.send("-ERR another backup is running\r\n")
			case args[0] == "GET" && args[1] == "silent":
			default:
				return false
			}
			return true
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 1, ReadTimeout: 100 * time.Millisecond})
	ctx := testContext(t)
	if name, err := c.Backup(ctx, ""); name != "chosen" || err != nil {
		t.Fatalf("Backup = %q, %v", name, err)
	}
	if name, err := c.Backup(ctx, "mine"); name != "mine" || err != nil {
		t.Fatalf("Backup = %q, %v", name, err)
	}
	if n, err := c.ClearPrefix(ctx, "p:"); n != 7 || err != nil {
		t.Fatalf("ClearPrefix = %d, %v", n, err)
	}
	var refused ServerError
	if _, err := c.Backup(ctx, "other"); !errors.As(err, &refused) {
		t.Fatalf("refused Backup: %v", err)
	}
	if _, err := c.Get(ctx, "silent"); !isTimeout(err) || ctx.Err() != nil {
		t.Fatalf("Get from a silent server: %v", err)
	}
	if n := f.acceptedConns(); n != 1 {
		t.Fatalf("%d connections, want 1", n)
	}
}

// Cancels at random moments and checks that every value read belongs to the key
// that was asked for.
func TestRandomCancellationNeverMixesReplies(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 3})
	ctx := testContext(t)
	for i := range 8 {
		must[bool](t)(c.Set(ctx, fmt.Sprint("k", i), []byte(fmt.Sprint("v", i)), SetOptions{}))
	}
	var wg sync.WaitGroup
	var ok, cancelled atomic.Int64
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				opCtx, cancel := context.WithTimeout(ctx, time.Duration((i*37+w*11)%400)*time.Microsecond)
				v, err := c.Get(opCtx, fmt.Sprint("k", w))
				cancel()
				switch {
				case err == nil && string(v) == fmt.Sprint("v", w):
					ok.Add(1)
				case errors.Is(err, context.DeadlineExceeded):
					cancelled.Add(1)
				default:
					t.Errorf("k%d = %q, %v", w, v, err)
				}
			}
		}()
	}
	wg.Wait()
	t.Logf("%d ok, %d cancelled", ok.Load(), cancelled.Load())
	// A dial goes on without the caller that gave up on it, and keeps its slot.
	eventually(t, "every pool slot is free", func() bool { return len(c.slots) == 0 })
	if got := must[[]byte](t)(c.Get(ctx, "k5")); string(got) != "v5" {
		t.Fatalf("k5 = %q", got)
	}
}

func TestPoolLimitAndWait(t *testing.T) {
	checkLeaks(t)
	release := make(chan struct{})
	// Also on failure, or the fake server waits forever when it is cleaned up.
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "GET" {
				<-release
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 2})
	ctx := testContext(t)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); c.Get(ctx, "x") }()
	}
	eventually(t, "both connections are busy", func() bool { return f.count("GET") == 2 })
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := c.Ping(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for a full pool: %v", err)
	}
	if f.count("ECHO") != 0 {
		t.Fatal("a command ran beyond PoolSize")
	}
	unblock()
	wg.Wait()
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if n := f.acceptedConns(); n != 2 {
		t.Fatalf("opened %d connections with PoolSize 2", n)
	}
}

// The first command after a server restart must work even when it cannot be
// retried, for every connection that was idle.
func TestStaleConnectionsAfterRestart(t *testing.T) {
	checkLeaks(t)
	hold := make(chan struct{})
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "ECHO" {
				<-hold
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 4, MaxRetries: -1})
	ctx := testContext(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() { defer wg.Done(); c.Ping(ctx) }()
	}
	eventually(t, "four connections are open", func() bool { return f.count("ECHO") == 4 })
	close(hold)
	wg.Wait()

	f.Stop()
	if err := c.Ping(ctx); err == nil {
		t.Fatal("Ping succeeded without a server")
	}
	f.Start(t)
	for i := range 4 {
		if n, err := c.Incr(ctx, "n"); err != nil || n != int64(i+1) {
			t.Fatalf("Incr %d after restart = %d, %v", i, n, err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.open) != 1 || len(c.idle) != 1 {
		t.Fatalf("%d open and %d idle connections, want 1 and 1", len(c.open), len(c.idle))
	}
}

func TestRetriesOnlyWhenSafe(t *testing.T) {
	two := []byte("2")
	cases := map[string]struct {
		run      func(context.Context, *Client) error
		attempts int
	}{
		"GET": {func(ctx context.Context, c *Client) error { _, err := c.Get(ctx, "k"); return err }, 3},
		"SET": {func(ctx context.Context, c *Client) error { _, err := c.Set(ctx, "k", two, SetOptions{}); return err }, 3},
		"SET NX": {func(ctx context.Context, c *Client) error {
			_, err := c.Set(ctx, "k", two, SetOptions{NX: true})
			return err
		}, 1},
		"SET IF": {func(ctx context.Context, c *Client) error {
			_, err := c.Set(ctx, "k", two, SetOptions{IfEqual: &two})
			return err
		}, 1},
		"INCRBY":  {func(ctx context.Context, c *Client) error { _, err := c.Incr(ctx, "k"); return err }, 1},
		"PUBLISH": {func(ctx context.Context, c *Client) error { _, err := c.Publish(ctx, "k", two); return err }, 1},
		"DEL":     {func(ctx context.Context, c *Client) error { _, err := c.Del(ctx, "k"); return err }, 1},
		"BACKUP":  {func(ctx context.Context, c *Client) error { _, err := c.Backup(ctx, "k"); return err }, 1},
		"reads pipeline": {func(ctx context.Context, c *Client) error {
			p := c.Pipeline()
			p.Get("a")
			p.TTL("b")
			return p.Exec(ctx)
		}, 3},
		"mixed pipeline": {func(ctx context.Context, c *Client) error {
			p := c.Pipeline()
			p.Get("a")
			p.Incr("b")
			return p.Exec(ctx)
		}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			checkLeaks(t)
			f := startFake(t, func(f *Fake) {
				f.intercept = func(fc *fakeConn, args []string) bool { fc.Close(); return true }
			})
			c := newTestClient(t, Options{Addr: f.Addr})
			if err := tc.run(testContext(t), c); err == nil {
				t.Fatal("no error")
			}
			if n := f.acceptedConns(); n != tc.attempts {
				t.Fatalf("%d attempts, want %d", n, tc.attempts)
			}
		})
	}
}

func TestRetryAfterDialFailure(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	f.Stop()
	c := newTestClient(t, Options{Addr: f.Addr, MaxRetries: 50})
	ctx := testContext(t)
	timer := time.AfterFunc(50*time.Millisecond, func() { f.Start(t) })
	defer timer.Stop()
	if n, err := c.Incr(ctx, "n"); err != nil || n != 1 {
		t.Fatalf("Incr = %d, %v; nothing was written, so it is safe to retry", n, err)
	}
}

func TestPipeline(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr})
	ctx := testContext(t)
	p := c.Pipeline()
	set := p.Set("a", []byte("x"), SetOptions{TTL: time.Minute})
	incr := p.Incr("a")
	missing := p.Get("missing")
	get := p.Get("a")
	if _, err := get.Result(); err == nil {
		t.Fatal("a result is available before Exec")
	}
	var refused ServerError
	if err := p.Exec(ctx); !errors.As(err, &refused) {
		t.Fatalf("Exec = %v, want the INCRBY error", err)
	}
	if ok, err := set.Result(); !ok || err != nil {
		t.Fatalf("Set = %v, %v", ok, err)
	}
	if _, err := incr.Result(); !errors.As(err, &refused) {
		t.Fatalf("Incr: %v", err)
	}
	if _, err := missing.Result(); !errors.Is(err, ErrNil) {
		t.Fatalf("missing: %v", err)
	}
	if v, err := get.Result(); string(v) != "x" || err != nil {
		t.Fatalf("Get after a failed command = %q, %v", v, err)
	}
	if err := p.Exec(ctx); err != nil {
		t.Fatalf("empty Exec: %v", err)
	}
	if f.count("GET") != 2 || f.acceptedConns() != 1 {
		t.Fatal("the pipeline was sent twice or its connection was dropped")
	}
}

// The server blocks writing replies while the client still has requests to
// send. A client that writes everything first deadlocks here.
func TestLargePipelineDoesNotDeadlock(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
	ctx := testContext(t)
	val := bytes.Repeat([]byte("v"), 32<<10)
	must[bool](t)(c.Set(ctx, "k", val, SetOptions{}))
	p := c.Pipeline()
	var gets []*Result[[]byte]
	for i := range 500 {
		p.Set(fmt.Sprint("w", i%4), val, SetOptions{})
		gets = append(gets, p.Get("k"))
	}
	if err := p.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for _, g := range gets {
		if v, err := g.Result(); err != nil || !bytes.Equal(v, val) {
			t.Fatalf("got %d bytes, %v", len(v), err)
		}
	}
}

func TestPipelineConnectionLoss(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "INCRBY" && args[1] == "bait" {
				fc.Close()
				return true
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr})
	p := c.Pipeline()
	before, bait, after := p.Incr("n"), p.Incr("bait"), p.Incr("n")
	if err := p.Exec(testContext(t)); err == nil {
		t.Fatal("no error")
	}
	if n, err := before.Result(); n != 1 || err != nil {
		t.Fatalf("answered command = %d, %v", n, err)
	}
	for _, r := range []*Result[int64]{bait, after} {
		if _, err := r.Result(); err == nil || errors.Is(err, errNotExecuted) {
			t.Fatalf("unanswered command: %v", err)
		}
	}
}

// A server that refuses an oversized value answers and hangs up mid-request.
// The caller should see its reason rather than a broken pipe.
func TestEarlyRefusalOfLargeValue(t *testing.T) {
	checkLeaks(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	served := make(chan struct{})
	go func() {
		defer close(served)
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		br := bufio.NewReader(nc)
		br.ReadString('\n')
		nc.Write([]byte("-ERR value too large\r\n"))
		nc.(*net.TCPConn).CloseWrite()
		for buf := make([]byte, 1<<16); err == nil; {
			_, err = br.Read(buf)
		}
	}()
	c := newTestClient(t, Options{Addr: ln.Addr().String()})
	_, err = c.Set(testContext(t), "k", make([]byte, 4<<20), SetOptions{})
	var refused ServerError
	if !errors.As(err, &refused) || refused != "ERR value too large" {
		t.Fatalf("err = %v", err)
	}
	c.Close()
	<-served
}

func TestCloseInterruptsEverything(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool { return args[0] == "GET" }
	})
	c := newTestClient(t, Options{Addr: f.Addr, PoolSize: 1, ReadTimeout: time.Minute})
	ctx := testContext(t)
	sub, err := c.Subscribe(ctx, "ch")
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 3)
	for range 3 { // one waits for a reply, two for the pool
		go func() { _, err := c.Get(ctx, "x"); errs <- err }()
	}
	eventually(t, "a command is running", func() bool { return f.count("GET") == 1 })
	c.Close()
	for range 3 {
		if err := <-errs; !errors.Is(err, ErrClosed) {
			t.Fatalf("interrupted command: %v", err)
		}
	}
	for range sub.Messages() {
	}
	if err := c.Ping(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping after Close: %v", err)
	}
	if _, err := c.Subscribe(ctx, "ch"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe after Close: %v", err)
	}
	c.Close()
	eventually(t, "the server sees every connection close", func() bool { return f.openConns() == 0 })
}

func TestScanStopsOnError(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "SCAN" {
				fc.send("*2\r\n$1\r\n7\r\n*1\r\n$1\r\na\r\n") // the cursor never moves on
				return true
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr})
	keys, errs := 0, 0
	for _, err := range c.Scan(testContext(t), "") {
		if err != nil {
			errs++
			if !errors.Is(err, ErrProtocol) {
				t.Fatal(err)
			}
		} else {
			keys++
		}
	}
	if keys != 1 || errs != 1 {
		t.Fatalf("%d keys, %d errors", keys, errs)
	}
}

func TestLock(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	c := newTestClient(t, Options{Addr: f.Addr})
	ctx := testContext(t)
	a, err := c.AcquireLock(ctx, "job", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.AcquireLock(ctx, "job", time.Minute); !errors.Is(err, ErrLockHeld) {
		t.Fatalf("second Acquire: %v", err)
	}
	if err := a.Extend(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if d := must[time.Duration](t)(c.TTL(ctx, "job")); d < 59*time.Minute {
		t.Fatalf("TTL after Extend = %v", d)
	}

	// a's lease ends and b takes over: a must not disturb b.
	must[int64](t)(c.Del(ctx, "job"))
	if err := a.Extend(ctx, time.Hour); !errors.Is(err, ErrLockLost) {
		t.Fatalf("Extend of an expired lock: %v", err)
	}
	b, err := c.AcquireLock(ctx, "job", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Extend(ctx, time.Hour); !errors.Is(err, ErrLockLost) {
		t.Fatalf("Extend of a lost lock: %v", err)
	}
	if err := a.Release(ctx); !errors.Is(err, ErrLockLost) {
		t.Fatalf("Release of a lost lock: %v", err)
	}
	if d := must[time.Duration](t)(c.TTL(ctx, "job")); d <= 0 || d > time.Minute {
		t.Fatalf("a changed b's lock: ttl %v", d)
	}
	if err := b.Release(ctx); err != nil {
		t.Fatal(err)
	}
	if must[int64](t)(c.Exists(ctx, "job")) != 0 {
		t.Fatal("lock still there after Release")
	}
	if _, err := c.AcquireLock(ctx, "job", 0); err == nil {
		t.Fatal("a lock without ttl was accepted")
	}
}
