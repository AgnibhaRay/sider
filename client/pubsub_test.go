package client

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func next(t *testing.T, s *Subscription) Message {
	t.Helper()
	select {
	case m, ok := <-s.Messages():
		if !ok {
			t.Fatal("subscription ended")
		}
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("no message")
	}
	panic("unreachable")
}

func wantKind(t *testing.T, s *Subscription, k MessageKind) Message {
	t.Helper()
	m := next(t, s)
	if m.Kind != k {
		t.Fatalf("got %+v, want kind %d", m, k)
	}
	return m
}

func fastReconnect(c *Client) *Client {
	c.backoffMin, c.backoffMax = 5*time.Millisecond, 20*time.Millisecond
	return c
}

func TestSubscribeAndResync(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) { f.token = "tok" })
	c := fastReconnect(newTestClient(t, Options{Addr: f.Addr, Token: "tok"}))
	ctx := testContext(t)
	s, err := c.Subscribe(ctx, "one", "two")
	if err != nil {
		t.Fatal(err)
	}
	wantKind(t, s, KindResync)
	if n := must[int64](t)(c.Publish(ctx, "two", []byte("a\r\nb"))); n != 1 {
		t.Fatalf("Publish reached %d subscribers", n)
	}
	if m := wantKind(t, s, KindMessage); m.Channel != "two" || string(m.Payload) != "a\r\nb" {
		t.Fatalf("message = %+v", m)
	}

	f.Stop()
	if m := wantKind(t, s, KindDown); m.Err == nil {
		t.Fatal("KindDown without a reason")
	}
	time.Sleep(60 * time.Millisecond) // several failed attempts must not add events
	f.Start(t)
	wantKind(t, s, KindResync)
	must[int64](t)(c.Publish(ctx, "one", []byte("after")))
	if m := wantKind(t, s, KindMessage); string(m.Payload) != "after" {
		t.Fatalf("message = %+v", m)
	}
	s.Close()
	s.Close()
	if _, ok := <-s.Messages(); ok {
		t.Fatal("message after Close")
	}
}

func TestSubscribeWhileServerIsDown(t *testing.T) {
	checkLeaks(t)
	f := StartFake(t)
	f.Stop()
	c := fastReconnect(newTestClient(t, Options{Addr: f.Addr}))
	s, err := c.Subscribe(testContext(t), "ch")
	if err != nil {
		t.Fatal(err)
	}
	wantKind(t, s, KindDown)
	f.Start(t)
	wantKind(t, s, KindResync)
}

func TestSubscribeReportsRefusal(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) { f.token = "tok" })
	c := fastReconnect(newTestClient(t, Options{Addr: f.Addr, Token: "bad"}))
	s, err := c.Subscribe(testContext(t), "ch")
	if err != nil {
		t.Fatal(err)
	}
	var refused ServerError
	if m := wantKind(t, s, KindDown); !errors.As(m.Err, &refused) {
		t.Fatalf("Err = %v", m.Err)
	}
	if _, err := c.Subscribe(testContext(t)); err == nil {
		t.Fatal("Subscribe without channels accepted")
	}
}

// Without the PING a server that stopped answering would never be noticed.
func TestSubscriptionDetectsSilentServer(t *testing.T) {
	checkLeaks(t)
	var hung atomic.Bool
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool { return args[0] == "PING" && hung.Load() }
	})
	c := fastReconnect(newTestClient(t, Options{Addr: f.Addr, ReadTimeout: 60 * time.Millisecond}))
	c.pingInterval = 10 * time.Millisecond
	s, err := c.Subscribe(testContext(t), "ch")
	if err != nil {
		t.Fatal(err)
	}
	wantKind(t, s, KindResync)
	eventually(t, "pings are answered", func() bool { return f.count("PING") >= 3 })
	select {
	case m := <-s.Messages():
		t.Fatalf("a quiet healthy subscription produced %+v", m)
	default:
	}
	if f.acceptedConns() != 1 {
		t.Fatal("a quiet healthy subscription reconnected")
	}
	hung.Store(true)
	if m := wantKind(t, s, KindDown); !isTimeout(m.Err) {
		t.Fatalf("Err = %v", m.Err)
	}
	hung.Store(false)
	wantKind(t, s, KindResync)
}

func TestSubscriptionSurvivesBadServer(t *testing.T) {
	for name, attack := range map[string]string{
		"wrong type":    ":1\r\n",
		"garbage":       "nonsense\r\n",
		"short message": "*2\r\n$7\r\nmessage\r\n$2\r\nch\r\n",
		"null payload?": "*3\r\n$7\r\nmessage\r\n$2\r\nch\r\n:1\r\n",
		"empty array":   "*0\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			checkLeaks(t)
			f := StartFake(t)
			c := fastReconnect(newTestClient(t, Options{Addr: f.Addr}))
			s, err := c.Subscribe(testContext(t), "ch")
			if err != nil {
				t.Fatal(err)
			}
			wantKind(t, s, KindResync)
			f.mu.Lock()
			for fc := range f.conns {
				fc.send(attack)
			}
			f.mu.Unlock()
			if m := wantKind(t, s, KindDown); !errors.Is(m.Err, ErrProtocol) {
				t.Fatalf("Err = %v", m.Err)
			}
			wantKind(t, s, KindResync)
		})
	}
}

// A server that accepts and immediately drops subscribers must not be hammered.
func TestReconnectBacksOffWhenSessionsAreShort(t *testing.T) {
	checkLeaks(t)
	f := startFake(t, func(f *Fake) {
		f.intercept = func(fc *fakeConn, args []string) bool {
			if args[0] == "SUBSCRIBE" {
				fc.send("*3\r\n" + bulk("subscribe") + bulk("ch") + ":1\r\n")
				fc.Close()
				return true
			}
			return false
		}
	})
	c := newTestClient(t, Options{Addr: f.Addr})
	c.backoffMin, c.backoffMax = 10*time.Millisecond, 10*time.Second
	s, err := c.Subscribe(testContext(t), "ch")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for range s.Messages() {
		}
	}()
	time.Sleep(400 * time.Millisecond)
	// Delays are at least 5, 10, 20, 40, 80, 160 and 320 ms.
	if n := f.acceptedConns(); n < 2 || n > 7 {
		t.Fatalf("%d connections in 400ms", n)
	}
}

// Nobody reads Messages, so the reader is blocked when the subscription ends.
func TestSubscriptionEndsWithUnreadMessages(t *testing.T) {
	for _, how := range []string{"Close", "context", "client"} {
		t.Run(how, func(t *testing.T) {
			checkLeaks(t)
			f := StartFake(t)
			c := newTestClient(t, Options{Addr: f.Addr})
			ctx, cancel := context.WithCancel(testContext(t))
			defer cancel()
			s, err := c.Subscribe(ctx, "ch")
			if err != nil {
				t.Fatal(err)
			}
			wantKind(t, s, KindResync)
			for i := range 3 * cap(s.msgs) {
				must[int64](t)(c.Publish(ctx, "ch", fmt.Append(nil, i)))
			}
			eventually(t, "the buffer is full", func() bool { return len(s.msgs) == cap(s.msgs) })
			switch how {
			case "Close":
				s.Close()
			case "context":
				cancel()
				<-s.done
			case "client":
				c.Close()
			}
			want := 0
			for m := range s.Messages() {
				if string(m.Payload) != fmt.Sprint(want) {
					t.Fatalf("message %d = %q", want, m.Payload)
				}
				want++
			}
			c.mu.Lock()
			defer c.mu.Unlock()
			if len(c.subs) != 0 {
				t.Fatal("subscription still registered")
			}
		})
	}
}
