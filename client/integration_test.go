package client_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
	"github.com/AgnibhaRay/sider/v2/internal/testport"
)

const integrationToken = "integration-token"

// realServer is the sider binary built from this repository.
type realServer struct {
	bin, dir, addr string
	cmd            *exec.Cmd
	log            bytes.Buffer
}

func newRealServer(t *testing.T) *realServer {
	t.Helper()
	if os.Getenv("SIDER_SKIP_INTEGRATION") != "" {
		t.Skip("SIDER_SKIP_INTEGRATION is set")
	}
	s := &realServer{dir: t.TempDir()}
	s.bin = filepath.Join(t.TempDir(), "sider")
	if runtime.GOOS == "windows" {
		s.bin += ".exe"
	}
	build := exec.Command("go", "build", "-o", s.bin, "main.go")
	build.Dir = ".."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	s.addr = fmt.Sprintf("127.0.0.1:%d", testport.Free(t))
	t.Cleanup(func() {
		s.kill()
		if t.Failed() {
			t.Logf("server log:\n%s", s.log.String())
		}
	})
	return s
}

func (s *realServer) start(t *testing.T) {
	t.Helper()
	s.cmd = exec.Command(s.bin, "-port", s.addr, "-http-port", "",
		"-data-dir", filepath.Join(s.dir, "data"), "-wal-file", filepath.Join(s.dir, "sider.wal"),
		"-auth-token", integrationToken,
		"-backup-dir", filepath.Join(s.dir, "backups"))
	s.cmd.Dir = s.dir
	s.cmd.Env = slices.DeleteFunc(os.Environ(), func(v string) bool { return strings.HasPrefix(v, "SIDER_") })
	s.cmd.Stdout, s.cmd.Stderr = &s.log, &s.log
	if err := s.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := s.client(t)
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.Ping(ctx)
		cancel()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("server not ready: %v", err)
		}
	}
}

// kill is a crash: the process gets no chance to flush anything.
func (s *realServer) kill() {
	if s.cmd != nil && s.cmd.Process != nil {
		s.cmd.Process.Kill()
		s.cmd.Wait()
		s.cmd = nil
	}
}

func (s *realServer) client(t *testing.T) *client.Client {
	t.Helper()
	c, err := client.New(client.Options{Addr: s.addr, Token: integrationToken})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func check[T comparable](t *testing.T, what string, want T) func(T, error) {
	return func(got T, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Fatalf("%s = %v, %v; want %v", what, got, err, want)
		}
	}
}

func receive(t *testing.T, s *client.Subscription, want client.MessageKind) client.Message {
	t.Helper()
	select {
	case m, ok := <-s.Messages():
		if !ok || m.Kind != want {
			t.Fatalf("got %+v (open %v), want kind %d", m, ok, want)
		}
		return m
	case <-time.After(15 * time.Second):
		t.Fatalf("nothing received, want kind %d", want)
	}
	panic("unreachable")
}

func TestIntegration(t *testing.T) {
	srv := newRealServer(t)
	srv.start(t)
	c := srv.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	set := func(key, val string, o client.SetOptions) (bool, error) { return c.Set(ctx, key, []byte(val), o) }

	t.Run("values", func(t *testing.T) {
		if _, err := c.Get(ctx, "missing"); !errors.Is(err, client.ErrNil) {
			t.Fatalf("missing key: %v", err)
		}
		all := make([]byte, 256)
		for i := range all {
			all[i] = byte(i)
		}
		for _, v := range [][]byte{{}, []byte("line\r\nDEL b\r\n"), all, bytes.Repeat(all, 8192)} {
			key := "bin:\r\n\x00\xff"
			check(t, "Set", true)(c.Set(ctx, key, v, client.SetOptions{}))
			if got, err := c.Get(ctx, key); err != nil || !bytes.Equal(got, v) {
				t.Fatalf("%d bytes came back as %d, %v", len(v), len(got), err)
			}
		}
		if err := c.MSet(ctx, map[string][]byte{"m:1": []byte("one"), "m:2": {}}); err != nil {
			t.Fatal(err)
		}
		got, err := c.MGet(ctx, "m:1", "m:none", "m:2")
		if err != nil || string(got[0]) != "one" || got[1] != nil || got[2] == nil || len(got[2]) != 0 {
			t.Fatalf("MGet = %q, %v", got, err)
		}
		check(t, "Exists", int64(2))(c.Exists(ctx, "m:1", "m:2", "m:none"))
		check(t, "Del", int64(2))(c.Del(ctx, "m:1", "m:2", "m:none"))

		type doc struct{ Name string }
		check(t, "SetJSON", true)(c.SetJSON(ctx, "json", doc{"a\nb"}, client.SetOptions{}))
		var d doc
		if err := c.GetJSON(ctx, "json", &d); err != nil || d.Name != "a\nb" {
			t.Fatalf("GetJSON = %+v, %v", d, err)
		}
	})

	t.Run("conditions and expiry", func(t *testing.T) {
		one, two := []byte("1"), []byte("2")
		check(t, "XX on a missing key", false)(set("c", "1", client.SetOptions{XX: true}))
		check(t, "NX", true)(set("c", "1", client.SetOptions{NX: true}))
		check(t, "second NX", false)(set("c", "2", client.SetOptions{NX: true}))
		check(t, "wrong IfEqual", false)(set("c", "3", client.SetOptions{IfEqual: &two}))
		check(t, "IfEqual on a missing key", false)(set("c2", "3", client.SetOptions{IfEqual: &one}))
		check(t, "IfEqual", true)(set("c", "2", client.SetOptions{IfEqual: &one, TTL: time.Minute}))
		check(t, "KeepTTL", true)(set("c", "4", client.SetOptions{KeepTTL: true}))
		if d, err := c.TTL(ctx, "c"); err != nil || d <= 50*time.Second || d > time.Minute {
			t.Fatalf("TTL = %v, %v", d, err)
		}
		check(t, "Persist", true)(c.Persist(ctx, "c"))
		check(t, "TTL", client.NoExpiry)(c.TTL(ctx, "c"))
		if _, err := c.TTL(ctx, "missing"); !errors.Is(err, client.ErrNil) {
			t.Fatalf("TTL of a missing key: %v", err)
		}
		check(t, "Expire", true)(c.Expire(ctx, "c", 30*time.Millisecond))
		time.Sleep(80 * time.Millisecond)
		if _, err := c.Get(ctx, "c"); !errors.Is(err, client.ErrNil) {
			t.Fatalf("expired key: %v", err)
		}
		check(t, "Expire of a missing key", false)(c.Expire(ctx, "c", time.Hour))
	})

	t.Run("concurrent increments", func(t *testing.T) {
		var wg sync.WaitGroup
		for range 20 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 10 {
					if _, err := c.Incr(ctx, "counter"); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		check(t, "IncrBy", int64(190))(c.IncrBy(ctx, "counter", -10))
		check(t, "Set", true)(set("text", "x", client.SetOptions{}))
		var refused client.ServerError
		if _, err := c.Incr(ctx, "text"); !errors.As(err, &refused) {
			t.Fatalf("Incr of text: %v", err)
		}
	})

	t.Run("scan and clear", func(t *testing.T) {
		const prefix = `s*[x]\?` + "\n"
		p := c.Pipeline()
		var want []string
		for i := range 1000 {
			k := fmt.Sprintf("%s%04d", prefix, i)
			want = append(want, k)
			p.Set(k, nil, client.SetOptions{})
		}
		p.Set("sA[x]\\?\nother", nil, client.SetOptions{})
		if err := p.Exec(ctx); err != nil {
			t.Fatal(err)
		}
		var got []string
		for k, err := range c.Scan(ctx, prefix) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("Scan returned %d keys, want %d", len(got), len(want))
		}
		check(t, "ClearPrefix", int64(1000))(c.ClearPrefix(ctx, prefix))
		check(t, "Exists", int64(1))(c.Exists(ctx, "sA[x]\\?\nother"))
	})

	t.Run("large pipeline", func(t *testing.T) {
		val := bytes.Repeat([]byte("v"), 32<<10)
		p := c.Pipeline()
		var gets []*client.Result[[]byte]
		for i := range 200 {
			p.Set(fmt.Sprint("pipe:", i%4), val, client.SetOptions{})
			gets = append(gets, p.Get(fmt.Sprint("pipe:", i%4)))
		}
		if err := p.Exec(ctx); err != nil {
			t.Fatal(err)
		}
		for _, g := range gets {
			if v, err := g.Result(); err != nil || !bytes.Equal(v, val) {
				t.Fatalf("%d bytes, %v", len(v), err)
			}
		}
	})

	t.Run("lock", func(t *testing.T) {
		a, err := c.AcquireLock(ctx, "lock", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.AcquireLock(ctx, "lock", time.Minute); !errors.Is(err, client.ErrLockHeld) {
			t.Fatalf("second Acquire: %v", err)
		}
		if err := a.Extend(ctx, 40*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		b, err := c.AcquireLock(ctx, "lock", time.Minute)
		if err != nil {
			t.Fatalf("Acquire after expiry: %v", err)
		}
		if err := a.Extend(ctx, time.Hour); !errors.Is(err, client.ErrLockLost) {
			t.Fatalf("Extend of a lost lock: %v", err)
		}
		if err := a.Release(ctx); !errors.Is(err, client.ErrLockLost) {
			t.Fatalf("Release of a lost lock: %v", err)
		}
		if err := b.Release(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("backup", func(t *testing.T) {
		check(t, "Backup", "mine")(c.Backup(ctx, "mine"))
		var refused client.ServerError
		if _, err := c.Backup(ctx, "mine"); !errors.As(err, &refused) {
			t.Fatalf("second Backup with the same name: %v", err)
		}
		name, err := c.Backup(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range []string{"mine", name} {
			if _, err := os.Stat(filepath.Join(srv.dir, "backups", n, "MANIFEST")); err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("wrong token", func(t *testing.T) {
		bad, err := client.New(client.Options{Addr: srv.addr, Token: "wrong"})
		if err != nil {
			t.Fatal(err)
		}
		defer bad.Close()
		var refused client.ServerError
		if _, err := bad.Get(ctx, "text"); !errors.As(err, &refused) || !strings.HasPrefix(string(refused), "WRONGPASS") {
			t.Fatalf("wrong token: %v", err)
		}
	})

	t.Run("pubsub, crash and restart", func(t *testing.T) {
		sub, err := c.Subscribe(ctx, "one", "two")
		if err != nil {
			t.Fatal(err)
		}
		defer sub.Close()
		receive(t, sub, client.KindResync)
		check(t, "Publish", int64(1))(c.Publish(ctx, "two", []byte("a\r\nb")))
		if m := receive(t, sub, client.KindMessage); m.Channel != "two" || string(m.Payload) != "a\r\nb" {
			t.Fatalf("message = %+v", m)
		}
		check(t, "Set", true)(set("durable", "yes", client.SetOptions{}))

		srv.kill()
		receive(t, sub, client.KindDown)
		if err := c.Ping(ctx); err == nil {
			t.Fatal("Ping succeeded without a server")
		}
		srv.start(t)
		check(t, "Incr after restart", int64(191))(c.Incr(ctx, "counter"))
		if v, err := c.Get(ctx, "durable"); err != nil || string(v) != "yes" {
			t.Fatalf("acknowledged write after a crash = %q, %v", v, err)
		}
		receive(t, sub, client.KindResync)
		check(t, "Publish", int64(1))(c.Publish(ctx, "one", nil))
		if m := receive(t, sub, client.KindMessage); m.Channel != "one" || len(m.Payload) != 0 {
			t.Fatalf("message = %+v", m)
		}
	})
}

// Writers and a subscriber keep going while the server is stopped politely and
// killed. No acknowledged write may be lost, no MSet may be half applied, the
// pool must recover by itself and the subscriber must hear about every gap.
func TestIntegrationRestartsUnderLoad(t *testing.T) {
	srv := newRealServer(t)
	srv.start(t)
	c := srv.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	sub, err := c.Subscribe(ctx, "events")
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	receive(t, sub, client.KindResync)

	const writers = 16
	type written struct {
		sets, pairs    []int
		attempts, incr int64 // of the counter; incr is the last acknowledged value
	}
	var results [writers]written
	var acked, failed atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := &results[w]
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				var err error
				value := []byte(fmt.Sprint("value-", w, "-", i))
				switch i % 3 {
				case 0:
					if _, err = c.Set(ctx, fmt.Sprintf("set:%d:%d", w, i), value, client.SetOptions{}); err == nil {
						r.sets = append(r.sets, i)
					}
				case 1:
					err = c.MSet(ctx, map[string][]byte{fmt.Sprintf("a:%d:%d", w, i): value, fmt.Sprintf("b:%d:%d", w, i): value})
					if err == nil {
						r.pairs = append(r.pairs, i)
					}
				case 2:
					var n int64
					r.attempts++
					if n, err = c.Incr(ctx, fmt.Sprint("counter:", w)); err == nil {
						r.incr = n
					}
				}
				if err != nil {
					failed.Add(1)
					time.Sleep(20 * time.Millisecond)
				} else {
					acked.Add(1)
				}
			}
		}()
	}

	const rounds = 6
	for round := range rounds {
		before := acked.Load()
		for deadline := time.Now().Add(20 * time.Second); acked.Load() < before+300; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: clients did not recover", round)
			}
		}
		if round%2 == 0 && runtime.GOOS != "windows" {
			srv.cmd.Process.Signal(syscall.SIGTERM)
			if err := srv.cmd.Wait(); err != nil {
				t.Fatalf("SIGTERM under load: %v", err)
			}
		} else {
			srv.kill()
		}
		receive(t, sub, client.KindDown)
		srv.start(t)
		receive(t, sub, client.KindResync)
		if n, err := c.Publish(ctx, "events", []byte{byte(round)}); n != 1 || err != nil {
			t.Fatalf("Publish = %d, %v", n, err)
		}
		if m := receive(t, sub, client.KindMessage); !bytes.Equal(m.Payload, []byte{byte(round)}) {
			t.Fatalf("message = %+v", m)
		}
	}
	close(stop)
	wg.Wait()
	srv.kill()
	srv.start(t)

	for w, r := range results {
		for _, i := range r.sets {
			key, want := fmt.Sprintf("set:%d:%d", w, i), fmt.Sprint("value-", w, "-", i)
			if v, err := c.Get(ctx, key); err != nil || string(v) != want {
				t.Fatalf("acknowledged %s = %q, %v", key, v, err)
			}
		}
		for _, i := range r.pairs {
			want := fmt.Sprint("value-", w, "-", i)
			v, err := c.MGet(ctx, fmt.Sprintf("a:%d:%d", w, i), fmt.Sprintf("b:%d:%d", w, i))
			if err != nil || string(v[0]) != want || string(v[1]) != want {
				t.Fatalf("acknowledged pair %d:%d = %q, %v", w, i, v, err)
			}
		}
		v, err := c.Get(ctx, fmt.Sprint("counter:", w))
		if n, _ := strconv.ParseInt(string(v), 10, 64); err != nil || n < r.incr || n > r.attempts {
			t.Errorf("counter %d = %q, %v after %d was acknowledged in %d attempts", w, v, err, r.incr, r.attempts)
		}
	}
	for key, err := range c.Scan(ctx, "a:") { // acknowledged or not
		if err != nil {
			t.Fatal(err)
		}
		if n, err := c.Exists(ctx, "b:"+key[2:]); n != 1 || err != nil {
			t.Fatalf("half of an MSet: %s without its pair (%v)", key, err)
		}
	}
	t.Logf("%d writes acknowledged, %d failed", acked.Load(), failed.Load())
}
