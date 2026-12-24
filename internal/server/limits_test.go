package server

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// Whoever has no token must not make the server hold large requests, on any port.
func TestUnauthenticatedRequestsAreSmall(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok"})
	value := strings.Repeat("x", 1<<20)
	body := `{"token":"tok","command":"PUT k ` + value + `"}`

	for _, header := range []string{"", "Authorization: Bearer wrong\r\n"} {
		c := dial(t, ts.web)
		// Never completed; the answer must not depend on the rest.
		fmt.Fprintf(c, "POST /api/exec HTTP/1.1\r\nHost: x\r\n%sContent-Length: %d\r\n\r\n%s", header, len(body), body[:64<<10])
		if got := c.line(); !strings.HasPrefix(got, "HTTP/1.1 413 ") {
			t.Errorf("header %q: got %q", header, got)
		}
	}
	if status, reply, _ := ts.request(t, "POST", "/api/exec", body, "Authorization", "Bearer tok"); status != http.StatusOK || !strings.HasSuffix(reply, `"response":"OK"}`+"\n") {
		t.Errorf("with the token: %d %.100q", status, reply[max(0, len(reply)-100):])
	}
	if status, _, _ := ts.request(t, "POST", "/api/exec", `{"token":"tok","command":"PUT k `+value[:8<<10]+`"}`); status != http.StatusOK {
		t.Errorf("token in a small body: %d", status)
	}

	c := dial(t, ts.tcp)
	c.write(encode("SET", value[:16384], value[:16384]))
	if got := c.reply(); got != "-ERR Protocol error: request too large" {
		t.Errorf("RESP: %s", got)
	}
}

func TestClientsMustAuthenticateInTime(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok"}, func(s *Server) { s.authTimeout = 200 * time.Millisecond })
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	if got := line.ask("AUTH tok"); got != "OK\n" {
		t.Fatal(got)
	}
	if got := resp.do("AUTH", "tok"); got != "+OK" {
		t.Fatal(got)
	}
	silent, partial, busy := dial(t, ts.tcp), dial(t, ts.tcp), dial(t, ts.tcp)
	partial.write("*2\r\n$4\r\nAU")
	start := time.Now()
	for {
		if _, err := fmt.Fprint(busy, "PING\n"); err != nil {
			break
		}
		if _, err := busy.r.ReadString('\n'); err != nil {
			break
		}
		if time.Since(start) > testTimeout/2 {
			t.Fatal("PING kept a client without a token connected")
		}
		time.Sleep(10 * time.Millisecond)
	}
	silent.expectClosed()
	partial.expectClosed()
	if got := line.ask("PING"); got != "PONG\n" {
		t.Errorf("line client after the timeout: %q", got)
	}
	if got := resp.do("PING"); got != "+PONG" {
		t.Errorf("RESP client after the timeout: %s", got)
	}
}

func TestClientsWithoutTokenCannotKeepOthersOut(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok", MaxClients: 3})
	var silent []*client
	for range 3 {
		silent = append(silent, dial(t, ts.tcp))
	}
	eventually(t, "every slot is taken", func() bool { return ts.stats.clients.Load() == 3 })
	var clients []*client
	for i := range 3 {
		c := dial(t, ts.tcp)
		if got := c.ask("AUTH tok"); got != "OK\n" {
			t.Fatalf("client %d: %q", i, got)
		}
		silent[i].expectClosed() // the oldest
		clients = append(clients, c)
	}
	dial(t, ts.tcp).expectClosed() // now everyone has a token
	for i, c := range clients {
		if got := c.ask("PING"); got != "PONG\n" {
			t.Errorf("client %d: %q", i, got)
		}
	}
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.conns) != 3 || ts.unauthed.Len() != 0 {
		t.Errorf("%d connections, %d without a token", len(ts.conns), ts.unauthed.Len())
	}
}

// A web server can make a browser send commands inside a TLS session ticket.
func TestTLSToAPlainPortIsCutOff(t *testing.T) {
	store := newFakeStore()
	ts := startServer(t, store, Config{})
	c := dial(t, ts.tcp)
	c.write("\x16\x03\x01\x02\x00\x01\nPUT pwned yes\n")
	c.expectClosed()
	if _, err := store.Get("pwned"); !errors.Is(err, engine.ErrNotFound) {
		t.Fatal("a command inside a TLS handshake was executed")
	}
}

func testCertificate(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}},
		&tls.Config{RootCAs: roots, ServerName: "127.0.0.1"}
}

// Redis clients send a whole pipeline before they read a reply.
func TestClientsMaySendWholePipelinesBeforeReading(t *testing.T) {
	serverTLS, clientTLS := testCertificate(t)
	big := strings.Repeat("x", 12<<20)
	const small = 1000 // bytes
	for _, secure := range []bool{false, true} {
		cfg := Config{}
		if secure {
			cfg.TLS = serverTLS
		}
		ts := startServer(t, newFakeStore(), cfg)
		connect := func() *client {
			c := dial(t, ts.tcp)
			c.SetDeadline(time.Now().Add(time.Minute)) // this is a lot for a slow machine
			if secure {
				c.Conn = tls.Client(c.Conn, clientTLS)
				c.r.Reset(c.Conn)
			}
			return c
		}
		c := connect()
		c.do("SET", "big", big)
		c.do("SET", "small", big[:small])

		start := time.Now()
		c.write(encode("GET", "big") + encode("SET", "copy", big) + encode("PING"))
		for i, want := range []string{`"` + big + `"`, "+OK", "+PONG"} {
			if got := c.reply(); got != want {
				t.Fatalf("TLS %v: reply %d is %.50q", secure, i, got)
			}
		}
		const n = 30000
		c = connect()
		c.write(strings.Repeat(encode("GET", "small")+encode("SET", "k", big[:small]), n))
		for i := range n {
			if got := c.reply(); len(got) != small+2 {
				t.Fatalf("TLS %v: GET %d is %.50q", secure, i, got)
			}
			if got := c.reply(); got != "+OK" {
				t.Fatalf("TLS %v: SET %d is %.50q", secure, i, got)
			}
		}
		c = connect()
		c.write("GET big\nPUT copy " + big + "\n")
		if got := c.line(); got != big+"\n" {
			t.Fatalf("TLS %v: line protocol: %.50q", secure, got)
		}
		if got := c.line(); got != "OK\n" {
			t.Fatalf("TLS %v: line protocol: %.50q", secure, got)
		}
		// A subscription after such a pipeline still delivers in order.
		c = connect()
		c.write(encode("GET", "big") + encode("SUBSCRIBE", "ch") + encode("PING"))
		if got := c.reply(); len(got) != len(big)+2 {
			t.Fatalf("TLS %v: %.50q", secure, got)
		}
		if got := c.reply(); got != `["subscribe" "ch" :1]` {
			t.Fatalf("TLS %v: %.50q", secure, got)
		}
		t.Logf("TLS %v: %v", secure, time.Since(start))
	}
}

func TestClientThatNeverReadsIsBoundedAndCut(t *testing.T) {
	store := newFakeStore()
	var gets atomic.Int64
	store.hook(func(op string) error {
		if op == "get" {
			gets.Add(1)
		}
		return nil
	})
	var log bytes.Buffer
	ts := startServer(t, store, Config{WriteTimeout: 2 * time.Second, Logger: slog.New(slog.NewTextHandler(&log, nil))})
	value := strings.Repeat("x", 8<<20)
	c := dial(t, ts.tcp)
	c.do("SET", "k", value)
	c.write(strings.Repeat(encode("GET", "k"), 100))
	eventually(t, "the connection is cut", func() bool { return ts.stats.clients.Load() == 0 })
	if n := gets.Load(); n > maxQueuedReplies/int64(len(value))+3 {
		t.Errorf("%d replies of %d MiB were prepared for a client that reads none", n, len(value)>>20)
	}
	if n := ts.stats.stuckClients.Load(); n != 1 {
		t.Errorf("%d stuck clients counted", n)
	}
	if !strings.Contains(log.String(), "does not read its replies") {
		t.Errorf("not logged:\n%s", &log)
	}
}

func TestEmptyLinesBetweenCommands(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	c := dial(t, ts.tcp)
	c.write("\r\n" + encode("SET", "k", "v") + "\r\n\n" + encode("ECHO", "end"))
	if a, b := c.reply(), c.reply(); a != "+OK" || b != `"end"` {
		t.Errorf("got %s, %s", a, b)
	}

	cli, err := exec.LookPath("redis-cli")
	if err != nil {
		t.Skip("redis-cli is not installed")
	}
	_, port, _ := net.SplitHostPort(ts.tcp)
	for _, input := range []string{"", encode("SET", "a", "1") + encode("SET", "b", "2")} {
		cmd := exec.Command(cli, "-p", port, "--pipe")
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		if want := fmt.Sprintf("errors: 0, replies: %d", strings.Count(input, "SET")); err != nil || !strings.Contains(string(out), want) {
			t.Errorf("redis-cli --pipe: %v\n%s", err, out)
		}
	}
}

func TestExecReturnsBinaryValues(t *testing.T) {
	store := newFakeStore()
	store.Put("bin", []byte("\xff\xfe\x01abc"), 0)
	ts := startServer(t, store, Config{})
	_, got, _ := ts.request(t, "POST", "/api/exec", `{"command":"GET bin"}`)
	if want := `{"command":"GET bin","response":"//4BYWJj","response_encoding":"base64"}` + "\n"; got != want {
		t.Errorf("got %s want %s", got, want)
	}
}

func TestFitClients(t *testing.T) {
	for _, test := range []struct {
		want, listeners int
		limit           uint64
		fits            int
	}{
		{10000, 2, 1 << 20, 10000},
		{10000, 2, 1<<64 - 1, 10000},
		{10000, 2, 4096, 1920},
		{10000, 1, 4096, 3840},
		{100, 2, 4096, 100},
		{10000, 2, 200, 50},
		{10000, 2, 1, 1},
	} {
		if got := fitClients(test.want, test.listeners, test.limit); got != test.fits {
			t.Errorf("%+v: got %d", test, got)
		}
	}
}
