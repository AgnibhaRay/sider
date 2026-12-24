package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestShutdownFinishesRunningCommands(t *testing.T) {
	store := newFakeStore()
	entered, release := make(chan struct{}), make(chan struct{})
	store.hook(func(op string) error {
		if op == "set" {
			close(entered)
			<-release
		}
		return nil
	})
	ts := startServer(t, store, Config{})
	idle, subscriber, busy := dial(t, ts.tcp), dial(t, ts.tcp), dial(t, ts.tcp)
	idle.ask("PING")
	subscriber.ask("SUBSCRIBE ch")
	events, _ := ts.stream(t, "/api/events")
	ws := ts.websocket(t, "")
	ws.handshake()
	busy.write("PUT k v\n")
	<-entered

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		done <- ts.Shutdown(ctx)
	}()
	idle.expectClosed()
	subscriber.expectClosed()
	if op, _ := ws.frame(); op != 0x80|wsClose {
		t.Errorf("WebSocket frame %x", op)
	}
	if _, err := io.Copy(io.Discard, events); err != nil {
		t.Errorf("event stream: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("shutdown returned (%v) while a command was running", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if got := busy.line(); got != "OK\n" {
		t.Errorf("running command: %q", got)
	}
	busy.expectClosed()
	if err := <-done; err != nil {
		t.Errorf("shutdown: %v", err)
	}
	if err := <-ts.served; err != nil {
		t.Errorf("Serve returned %v after a clean shutdown", err)
	}
	if _, err := net.Dial("tcp", ts.tcp); err == nil {
		t.Error("still accepting connections")
	}
}

func TestShutdownDeadline(t *testing.T) {
	store := newFakeStore()
	entered, release := make(chan struct{}), make(chan struct{})
	store.hook(func(op string) error {
		if op == "set" {
			close(entered)
			<-release
		}
		return nil
	})
	ts := startServer(t, store, Config{})
	c := dial(t, ts.tcp)
	c.write("PUT k v\n")
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	time.AfterFunc(200*time.Millisecond, func() { close(release) })
	if err := ts.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
}

func TestListenerFailureIsReported(t *testing.T) {
	for _, which := range []string{"TCP", "HTTP"} {
		srv := New(newFakeStore(), Config{Logger: quietLogger()})
		tcp, web := listen(t), listen(t)
		served := make(chan error, 1)
		go func() { served <- srv.Serve(tcp, web) }()
		resp, err := http.Get("http://" + web.Addr().String() + "/health")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if which == "TCP" {
			tcp.Close()
		} else {
			web.Close()
		}
		select {
		case err := <-served:
			if err == nil || !strings.HasPrefix(err.Error(), which+" listener:") {
				t.Errorf("%s: got %v", which, err)
			}
		case <-time.After(testTimeout):
			t.Errorf("%s: Serve did not return", which)
		}
		srv.Shutdown(context.Background())
	}
}

func TestMaxClients(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{MaxClients: 2})
	a, b := dial(t, ts.tcp), dial(t, ts.tcp)
	a.ask("PING")
	b.ask("PING")
	dial(t, ts.tcp).expectClosed()
	if n := ts.stats.rejected.Load(); n != 1 {
		t.Errorf("counted %d refused connections", n)
	}
	a.Close()
	eventually(t, "a slot is free", func() bool { return ts.stats.clients.Load() == 1 })
	if got := dial(t, ts.tcp).ask("PING"); got != "PONG\n" {
		t.Errorf("got %q", got)
	}

	// The HTTP listener has its own limit.
	w1, w2 := dial(t, ts.web), dial(t, ts.web)
	for _, c := range []*client{w1, w2} {
		c.write("GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
		if got := c.line(); got != "HTTP/1.1 200 OK\r\n" {
			t.Fatalf("got %q", got)
		}
	}
	dial(t, ts.web).expectClosed()
}

// A client is not idle while replies are still on their way to it.
func TestIdleTimeoutSparesAReceivingClient(t *testing.T) {
	const size, count, idle = 1 << 20, 32, 200 * time.Millisecond
	store := newFakeStore()
	store.Put("big", make([]byte, size), 0)
	c := dial(t, startServer(t, store, Config{IdleTimeout: idle}).tcp)
	c.write(strings.Repeat(encode("GET", "big"), count))
	time.Sleep(3 * idle)
	want := int64(count * (len("$1048576\r\n") + size + len("\r\n")))
	if n, err := io.CopyN(io.Discard, c.r, want); err != nil {
		t.Fatalf("got %d of %d bytes: %v", n, want, err)
	}
	if got := c.do("PING"); got != "+PONG" {
		t.Fatalf("got %q", got)
	}
	c.expectClosed() // now it is idle
}

func TestIdleTimeout(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{IdleTimeout: 100 * time.Millisecond})
	subscriber, former, idle := dial(t, ts.tcp), dial(t, ts.tcp), dial(t, ts.tcp)
	subscriber.ask("SUBSCRIBE ch")
	former.ask("SUBSCRIBE ch")
	former.ask("UNSUBSCRIBE ch")
	idle.ask("PING")
	idle.expectClosed()
	former.expectClosed()
	if got := dial(t, ts.tcp).ask("PUBLISH ch m"); got != "PUBLISHED 1\n" {
		t.Fatalf("got %q", got)
	}
	if got := subscriber.line(); got != "MESSAGE ch m\n" {
		t.Fatalf("idle subscriber: %q", got)
	}
}

func TestCompactionRunsOnce(t *testing.T) {
	store := newFakeStore()
	started, release := make(chan struct{}, 10), make(chan struct{})
	store.hook(func(op string) error {
		if op == "compact" {
			started <- struct{}{}
			<-release
		}
		return nil
	})
	ts := startServer(t, store, Config{})
	c := dial(t, ts.tcp)
	for range 5 {
		if got := c.ask("COMPACT"); got != "OK Compact Started\n" {
			t.Fatalf("got %q", got)
		}
	}
	<-started
	close(release)
	eventually(t, "the compaction ends", func() bool { return !ts.compacting.Load() })
	if len(started) != 0 {
		t.Errorf("%d extra compactions ran", len(started))
	}
	c.ask("COMPACT")
	select {
	case <-started:
	case <-time.After(testTimeout):
		t.Error("a later compaction did not run")
	}
}

func TestTokensAreNotLogged(t *testing.T) {
	var log bytes.Buffer
	ts := startServer(t, newFakeStore(), Config{AuthToken: "hunter2", Logger: slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	c := dial(t, ts.tcp)
	c.ask("AUTH hunter3")
	c.ask("AUTH hunter2")
	c.ask("hunter2")
	ts.request(t, "GET", "/api/stats", "", "Authorization", "Bearer hunter2")
	ts.Shutdown(context.Background())
	if strings.Contains(log.String(), "hunter") {
		t.Errorf("log contains a token: %s", log.String())
	}
}

func TestTLS(t *testing.T) {
	serverConfig, clientConfig := testCertificate(t)
	ts := startServer(t, newFakeStore(), Config{SubscriberQueueBytes: 1 << 16, TLS: serverConfig})

	connect := func() *client {
		c := dial(t, ts.tcp)
		secure := tls.Client(c.Conn, clientConfig)
		c.Conn = secure
		c.r.Reset(secure)
		return c
	}
	c := connect()
	if got := c.ask("PUT k v"); got != "OK\n" {
		t.Errorf("line over TLS: %q", got)
	}
	if got := connect().do("GET", "k"); got != `"v"` {
		t.Errorf("RESP over TLS: %s", got)
	}
	web := &http.Client{Transport: &http.Transport{TLSClientConfig: clientConfig}}
	defer web.CloseIdleConnections()
	resp, err := web.Get("https://" + ts.web + "/ready")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("HTTPS: %d", resp.StatusCode)
	}

	// Cutting a stuck TLS subscriber must not block the publisher either.
	stuck, pub := connect(), connect()
	stuck.ask("SUBSCRIBE ch")
	payload := strings.Repeat("x", 60<<10)
	start := time.Now()
	for pub.ask("PUBLISH ch "+payload) == "PUBLISHED 1\n" {
		if time.Since(start) > testTimeout {
			t.Fatal("the stuck subscriber was never dropped")
		}
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("publishing past a stuck subscriber took %v", took)
	}

	plain := dial(t, ts.tcp)
	plain.write("PING\n")
	if got, _ := plain.r.ReadString('\n'); strings.Contains(got, "PONG") {
		t.Error("plaintext accepted on a TLS listener")
	}
}
