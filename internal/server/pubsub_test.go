package server

import (
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPubSubLine(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	sub, pub := dial(t, ts.tcp), dial(t, ts.tcp)
	if got := sub.ask("subscribe news"); got != "SUBSCRIBED news\n" {
		t.Fatalf("got %q", got)
	}
	sub.ask("SUBSCRIBE news") // again: still one delivery per message
	sub.ask("SUBSCRIBE other")
	if got := pub.ask("PUBLISH news hello  world"); got != "PUBLISHED 1\n" {
		t.Fatalf("got %q", got)
	}
	if got := sub.line(); got != "MESSAGE news hello  world\n" {
		t.Fatalf("got %q", got)
	}
	// A line subscriber may keep issuing commands, as in v2.1.
	for _, step := range []struct{ send, want string }{
		{"PUT k v", "OK\n"},
		{"GET k", "v\n"},
		{"PUBLISH other self", "MESSAGE other self\n"},
	} {
		if got := sub.ask(step.send); got != step.want {
			t.Fatalf("%q: got %q", step.send, got)
		}
	}
	if got := sub.line(); got != "PUBLISHED 1\n" {
		t.Fatalf("got %q", got)
	}
	if got := sub.ask("UNSUBSCRIBE news"); got != "UNSUBSCRIBED news\n" {
		t.Fatalf("got %q", got)
	}
	if got := pub.ask("PUBLISH news x"); got != "PUBLISHED 0\n" {
		t.Fatalf("after unsubscribe: %q", got)
	}
	sub.Close()
	eventually(t, "the closed subscriber is removed", func() bool { return pub.ask("PUBLISH other x") == "PUBLISHED 0\n" })
	if channels, subscriptions := ts.broker.counts(); channels != 0 || subscriptions != 0 {
		t.Errorf("%d channels and %d subscriptions leaked", channels, subscriptions)
	}
}

func TestPubSubRESP(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	sub, pub := dial(t, ts.tcp), dial(t, ts.tcp)
	sub.write(encode("SUBSCRIBE", "a", "b"))
	for _, want := range []string{`["subscribe" "a" :1]`, `["subscribe" "b" :2]`} {
		if got := sub.reply(); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	restricted := "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
	for _, step := range []struct{ send, want string }{
		{"GET k", "-ERR Can't execute 'get" + restricted},
		{"PUBLISH a x", "-ERR Can't execute 'publish" + restricted},
		{"PING", `["pong" ""]`},
		{"PING hi", `["pong" "hi"]`},
		{"UNSUBSCRIBE zzz", `["unsubscribe" "zzz" :2]`},
		{"UNSUBSCRIBE a", `["unsubscribe" "a" :1]`},
		{"UNSUBSCRIBE", `["unsubscribe" "b" :0]`},
		{"UNSUBSCRIBE", `["unsubscribe" nil :0]`},
		{"GET k", "nil"},
		{"PING", "+PONG"},
		{"SUBSCRIBE a", `["subscribe" "a" :1]`},
	} {
		if got := sub.do(strings.Fields(step.send)...); got != step.want {
			t.Fatalf("%q: got %s, want %s", step.send, got, step.want)
		}
	}
	if got := pub.do("PUBLISH", "a", "x\r\ny"); got != ":1" {
		t.Fatalf("got %s", got)
	}
	if got := sub.reply(); got != `["message" "a" "x\r\ny"]` {
		t.Fatalf("got %s", got)
	}
	if got := sub.do("QUIT"); got != "+OK" {
		t.Fatalf("got %s", got)
	}
	sub.expectClosed()
}

func TestPubSubAcrossProtocols(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	linePub, respPub := dial(t, ts.tcp), dial(t, ts.tcp)
	line.ask("SUBSCRIBE ch")
	resp.do("SUBSCRIBE", "ch")

	if got := linePub.ask("PUBLISH ch from line"); got != "PUBLISHED 2\n" {
		t.Fatalf("got %q", got)
	}
	if got := respPub.do("PUBLISH", "ch", "from resp"); got != ":2" {
		t.Fatalf("got %s", got)
	}
	// A line break would let the publisher forge a second line, so the line
	// subscriber does not get (and is not counted for) these.
	for _, forged := range []string{"x\nMESSAGE secret forged", "x\rMESSAGE secret forged", "\n"} {
		if got := respPub.do("PUBLISH", "ch", forged); got != ":1" {
			t.Fatalf("publishing %q: got %s", forged, got)
		}
	}
	_, body, _ := ts.request(t, "POST", "/api/exec", `{"command":"PUBLISH ch a\nb"}`)
	if !strings.Contains(body, `"PUBLISHED 1"`) {
		t.Fatalf("publishing over HTTP: %s", body)
	}
	linePub.ask("PUBLISH ch end")

	for _, want := range []string{"MESSAGE ch from line\n", "MESSAGE ch from resp\n", "MESSAGE ch end\n"} {
		if got := line.line(); got != want {
			t.Fatalf("line subscriber got %q, want %q", got, want)
		}
	}
	for _, want := range []string{"from line", "from resp", `x\nMESSAGE secret forged`, `x\rMESSAGE secret forged`, `\n`, `a\nb`, "end"} {
		if got := resp.reply(); got != `["message" "ch" "`+want+`"]` {
			t.Fatalf("RESP subscriber got %s, want %s", got, want)
		}
	}
	if n := ts.broker.unrepresentable.Load(); n != 4 {
		t.Errorf("counted %d withheld messages, want 4", n)
	}
}

func TestSlowSubscriberIsDropped(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{SubscriberQueueBytes: 1 << 20})
	stuck, healthy, pub := dial(t, ts.tcp), dial(t, ts.tcp), dial(t, ts.tcp)
	stuck.ask("SUBSCRIBE ch") // and never reads again
	healthy.ask("SUBSCRIBE ch")

	const messages = 400
	payload := strings.Repeat("x", 64<<10)
	received := make(chan string, 1)
	next := make(chan struct{}, messages)
	go func() {
		for i := range messages {
			line, err := healthy.r.ReadString('\n')
			if err != nil || !strings.HasPrefix(line, fmt.Sprintf("MESSAGE ch %d ", i)) || len(line) < len(payload) {
				received <- fmt.Sprintf("message %d: %.40q %v", i, line, err)
				return
			}
			next <- struct{}{}
		}
		received <- ""
	}()
	slowest := time.Duration(0)
	dropped := false
	for i := range messages {
		start := time.Now()
		reply := pub.ask(fmt.Sprintf("PUBLISH ch %d %s", i, payload))
		slowest = max(slowest, time.Since(start))
		switch reply {
		case "PUBLISHED 2\n":
			if dropped {
				t.Fatal("the dropped subscriber came back")
			}
		case "PUBLISHED 1\n":
			dropped = true
		default:
			t.Fatalf("message %d: %q", i, reply)
		}
		<-next // the healthy subscriber keeps up
	}
	if problem := <-received; problem != "" {
		t.Errorf("healthy subscriber: %s", problem)
	}
	if !dropped {
		t.Error("the stuck subscriber was never dropped")
	}
	if slowest > 2*time.Second {
		t.Errorf("a publish took %v because of the stuck subscriber", slowest)
	}
	if n := ts.broker.slowDropped.Load(); n != 1 {
		t.Errorf("counted %d dropped subscribers, want 1", n)
	}
	eventually(t, "the stuck connection is gone", func() bool { return ts.stats.clients.Load() == 2 })
	if _, err := io.Copy(io.Discard, stuck.r); err != nil && strings.Contains(err.Error(), "timeout") {
		t.Errorf("the stuck connection was not closed: %v", err)
	}
}

// A subscriber that sends commands without reading the replies is held back, not
// buffered without limit.
func TestRepliesToSubscriberAreBounded(t *testing.T) {
	store := newFakeStore()
	store.Put("big", make([]byte, 1<<20), 0)
	ts := startServer(t, store, Config{SubscriberQueueBytes: 1 << 20})
	c := dial(t, ts.tcp)
	c.ask("SUBSCRIBE ch")
	const n = 200
	go io.WriteString(c.Conn, strings.Repeat("GET big\n", n))
	time.Sleep(100 * time.Millisecond)
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	if m.HeapAlloc > 100<<20 {
		t.Errorf("%d MiB in use while the client is not reading", m.HeapAlloc>>20)
	}
	for i := range n {
		if got := c.line(); len(got) != 1<<20+1 {
			t.Fatalf("reply %d has %d bytes", i, len(got))
		}
	}
}

func TestOversizedMessageIsStillDelivered(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{SubscriberQueueBytes: 1000})
	sub, pub := dial(t, ts.tcp), dial(t, ts.tcp)
	sub.ask("SUBSCRIBE ch")
	big := strings.Repeat("x", 100_000)
	if got := pub.ask("PUBLISH ch " + big); got != "PUBLISHED 1\n" {
		t.Fatalf("got %q", got)
	}
	if got := sub.line(); got != "MESSAGE ch "+big+"\n" {
		t.Fatalf("got %d bytes", len(got))
	}
}
