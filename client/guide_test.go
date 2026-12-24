package client_test

// The code in docs/GO_CLIENT.md, compiled and tested. TestGuideMatchesCode keeps
// the two in step.

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/client"
)

// connect is called once per process.
func connect(addr, token string, tlsConfig *tls.Config) (*client.Client, error) {
	return client.New(client.Options{
		Addr:  addr, // host:port
		Token: token,
		TLS:   tlsConfig, // nil only on loopback or a private network
	})
}

// title shows the pattern for every read: ErrNil is a miss, any other error means
// Sider is unavailable, and both lead to Postgres.
func title(ctx context.Context, kv *client.Client, id string, fromPostgres func(context.Context, string) (string, error)) (string, error) {
	kvCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	cached, err := kv.Get(kvCtx, "title:"+id)
	if err == nil {
		return string(cached), nil
	}
	v, dbErr := fromPostgres(ctx, id)
	if dbErr == nil && errors.Is(err, client.ErrNil) {
		// A new timeout, because the query may have used up the first one. Failing
		// to cache is not an error. The TTL limits how old a copy can get.
		setCtx, cancelSet := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancelSet()
		_, _ = kv.Set(setCtx, "title:"+id, []byte(v), client.SetOptions{TTL: time.Minute})
	}
	return v, dbErr
}

type Snapshot struct {
	Sessions   []string  `json:"sessions"`
	ServerTime time.Time `json:"server_time"`
}

// liveCache caches one tenant's snapshot for all viewers and all API processes.
type liveCache struct {
	kv *client.Client
	// load reads Postgres. It must fail if any of its queries fails: a partial
	// snapshot must not be cached.
	load func(ctx context.Context, tenant string) (Snapshot, error)
}

func (c *liveCache) Snapshot(ctx context.Context, tenant string) (Snapshot, error) {
	kvCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	version, err := c.kv.Get(kvCtx, "live:version:"+tenant)
	if errors.Is(err, client.ErrNil) {
		version, err = []byte("0"), nil
	}
	if err != nil {
		return c.load(ctx, tenant) // Sider is down or slow
	}
	key := "live:snapshot:" + tenant + ":" + string(version)
	var cached Snapshot
	if c.kv.GetJSON(kvCtx, key, &cached) == nil {
		return cached, nil
	}

	snap, err := c.load(ctx, tenant)
	if err != nil {
		return Snapshot{}, err
	}
	setCtx, cancelSet := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancelSet()
	if _, err := c.kv.SetJSON(setCtx, key, snap, client.SetOptions{TTL: 10 * time.Second}); err != nil {
		slog.Debug("snapshot not cached", "tenant", tenant, "err", err)
	}
	return snap, nil
}

// Changed tells every viewer that the tenant's rows changed. Call it after the
// transaction has committed, never inside InTx or InTenantTx.
func (c *liveCache) Changed(ctx context.Context, tenant string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 250*time.Millisecond)
	defer cancel()
	p := c.kv.Pipeline()
	p.Incr("live:version:" + tenant)
	p.Publish("live:changed", []byte(tenant))
	if err := p.Exec(ctx); err != nil {
		slog.Warn("viewers not notified; they catch up by polling", "tenant", tenant, "err", err)
	}
}

// liveHub shares one subscription among all SSE viewers of this process.
type liveHub struct {
	live    atomic.Bool // false: no notifications, viewers must poll
	mu      sync.Mutex
	viewers map[chan struct{}]string // wake-up channel -> tenant
}

func (h *liveHub) Run(ctx context.Context, kv *client.Client) error {
	sub, err := kv.Subscribe(ctx, "live:changed")
	if err != nil {
		return err
	}
	defer sub.Close()
	defer h.live.Store(false)
	for m := range sub.Messages() {
		switch m.Kind {
		case client.KindMessage:
			h.wake(string(m.Payload))
		case client.KindResync:
			// Changes may have been missed, and with them version bumps, so what
			// is cached under the current versions may be old.
			clearCtx, cancel := context.WithTimeout(ctx, time.Second)
			if _, err := kv.ClearPrefix(clearCtx, "live:snapshot:"); err != nil {
				slog.Warn("old snapshots not cleared; they expire by TTL", "err", err)
			}
			cancel()
			h.live.Store(true)
			h.wake("")
		case client.KindDown:
			h.live.Store(false)
			slog.Warn("live updates degraded to polling Postgres", "err", m.Err)
		}
	}
	return ctx.Err()
}

func (h *liveHub) wake(tenant string) { // "" wakes everyone
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch, t := range h.viewers {
		if tenant == "" || t == tenant {
			select {
			case ch <- struct{}{}:
			default: // a wake-up is already pending
			}
		}
	}
}

func (h *liveHub) Watch(tenant string) (changed <-chan struct{}, stop func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.viewers == nil {
		h.viewers = make(map[chan struct{}]string)
	}
	h.viewers[ch] = tenant
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.viewers, ch)
	}
}

type Server struct {
	cache *liveCache
	hub   *liveHub

	pollEvery, safetyEvery time.Duration // 1200ms and 15s
}

func (s *Server) streamLive(w http.ResponseWriter, r *http.Request) {
	tenant := r.PathValue("tenant") // the caller is already authorised for it
	changed, stop := s.hub.Watch(tenant)
	defer stop()

	var last string
	send := func(load func(context.Context, string) (Snapshot, error)) error {
		snap, err := load(r.Context(), tenant)
		if err != nil {
			return err
		}
		snap.ServerTime = time.Time{}
		b, err := json.Marshal(snap)
		if err != nil || string(b) == last {
			return err
		}
		last = string(b)
		snap.ServerTime = time.Now().UTC() // set after the cache, not before
		if b, err = json.Marshal(snap); err != nil {
			return err
		}
		fmt.Fprintf(w, "event: orchestration\ndata: %s\n\n", b)
		return http.NewResponseController(w).Flush()
	}

	w.Header().Set("Content-Type", "text/event-stream")
	if err := send(s.cache.Snapshot); err != nil {
		http.Error(w, "failed to open live stream", http.StatusInternalServerError)
		return
	}
	poll := time.NewTicker(s.pollEvery)
	defer poll.Stop()
	safety := time.NewTicker(s.safetyEvery)
	defer safety.Stop()
	loaded := time.Now()
	dirty := false // something changed that the viewer has not been sent
	for {
		load := s.cache.Snapshot
		select {
		case <-r.Context().Done():
			return
		case <-changed:
			dirty = true
			if time.Since(loaded) < s.pollEvery {
				continue // the next tick sends it, along with whatever follows
			}
		case <-poll.C:
			if !s.hub.live.Load() {
				load = s.cache.load // Sider is down: today's behaviour
			} else if !dirty {
				continue
			}
		case <-safety.C: // catches a writer that could not notify
			load = s.cache.load
			fmt.Fprint(w, ": heartbeat\n\n")
			http.NewResponseController(w).Flush()
		}
		err := send(load)
		dirty = err != nil // if it failed, the next tick tries again
		loaded = time.Now()
		poll.Reset(s.pollEvery)
		if err != nil && r.Context().Err() == nil {
			slog.Warn("live snapshot failed", "tenant", tenant, "err", err)
		}
	}
}

// sweep runs work unless another replica is already doing it.
func sweep(ctx context.Context, kv *client.Client, work func(context.Context) error) error {
	const ttl = 30 * time.Second
	lock, err := kv.AcquireLock(ctx, "lease:sweep", ttl)
	if errors.Is(err, client.ErrLockHeld) {
		return nil
	}
	if err != nil {
		return work(ctx) // Sider is down; work is safe to run twice, only wasteful
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(ttl / 3)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if errors.Is(lock.Extend(ctx, ttl), client.ErrLockLost) {
					cancel() // someone else may be running it now
					return
				}
			}
		}
	}()
	err = work(ctx)
	cancel()
	<-done
	releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancelRelease()
	if rerr := lock.Release(releaseCtx); rerr != nil {
		slog.Debug("lease not released", "err", rerr)
	}
	return err
}

// database stands in for Postgres.
type database struct {
	mu    sync.Mutex
	rows  []string
	loads int
	fail  int // how many of the next loads fail
}

func (d *database) load(context.Context, string) (Snapshot, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.loads++
	if d.fail > 0 {
		d.fail--
		return Snapshot{}, errors.New("query failed")
	}
	return Snapshot{Sessions: append([]string{}, d.rows...)}, nil
}

func (d *database) insert(row string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rows = append(d.rows, row)
}

func (d *database) loadCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.loads
}

func guideClient(t *testing.T, addr string) *client.Client {
	t.Helper()
	kv, err := connect(addr, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kv.Close() })
	return kv
}

func TestGuideTitle(t *testing.T) {
	fake := client.StartFake(t)
	kv := guideClient(t, fake.Addr)
	loads := 0
	load := func(context.Context, string) (string, error) { loads++; return "T", nil }
	for i, wantLoads := range []int{1, 1, 2} {
		if i == 2 {
			fake.Stop()
		}
		if v, err := title(context.Background(), kv, "7", load); v != "T" || err != nil || loads != wantLoads {
			t.Fatalf("read %d = %q, %v after %d loads, want %d", i, v, err, loads, wantLoads)
		}
	}
}

func TestGuideCacheAside(t *testing.T) {
	fake := client.StartFake(t)
	db := &database{rows: []string{"a"}}
	cache := &liveCache{kv: guideClient(t, fake.Addr), load: db.load}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	expect := func(sessions, loads int) {
		t.Helper()
		snap, err := cache.Snapshot(ctx, "acme")
		if err != nil || len(snap.Sessions) != sessions || db.loadCount() != loads {
			t.Fatalf("snapshot %+v, %v after %d loads; want %d sessions, %d loads", snap, err, db.loadCount(), sessions, loads)
		}
	}
	expect(1, 1)
	expect(1, 1) // served from Sider
	db.insert("b")
	cache.Changed(ctx, "acme")
	expect(2, 2)
	expect(2, 2)
	fake.Stop()
	db.insert("c")
	cache.Changed(ctx, "acme") // must not fail the caller
	expect(3, 3)
	expect(3, 4) // every read goes to Postgres while Sider is down
}

func TestGuideStream(t *testing.T) {
	fake := client.StartFake(t)
	db := &database{rows: []string{"a"}}
	kv := guideClient(t, fake.Addr)
	srv := &Server{
		cache: &liveCache{kv: kv, load: db.load}, hub: &liveHub{},
		pollEvery: 20 * time.Millisecond, safetyEvery: time.Hour,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	hubDone := make(chan struct{})
	go func() { defer close(hubDone); srv.hub.Run(ctx, kv) }()
	defer func() { cancel(); <-hubDone }()
	waitLive := func(want bool) {
		t.Helper()
		for srv.hub.live.Load() != want {
			if ctx.Err() != nil {
				t.Fatalf("hub never became live=%v", want)
			}
			time.Sleep(time.Millisecond)
		}
	}
	waitLive(true)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /live/{tenant}", srv.streamLive)
	web := httptest.NewServer(mux)
	defer web.Close()

	const viewers = 5
	var events []chan Snapshot
	for range viewers {
		req, _ := http.NewRequestWithContext(ctx, "GET", web.URL+"/live/acme", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		ch := make(chan Snapshot, 16)
		events = append(events, ch)
		go func() {
			for dec := newSSE(resp); ; {
				snap, err := dec()
				if err != nil {
					return
				}
				ch <- snap
			}
		}()
	}
	expect := func(sessions int) {
		t.Helper()
		for _, ch := range events {
			select {
			case s := <-ch:
				if len(s.Sessions) != sessions || s.ServerTime.IsZero() {
					t.Fatalf("event %+v, want %d sessions", s, sessions)
				}
			case <-ctx.Done():
				t.Fatal("no event")
			}
		}
	}
	expect(1)

	// Quiet: the viewers' poll ticks must not reach the database.
	before := db.loadCount()
	time.Sleep(100 * time.Millisecond)
	if n := db.loadCount() - before; n != 0 {
		t.Fatalf("%d database loads while nothing changed", n)
	}
	db.insert("b")
	srv.cache.Changed(ctx, "acme")
	expect(2)

	fake.Stop()
	waitLive(false)
	db.insert("c")
	expect(3) // by polling

	// "c" was never announced, so Sider still caches the snapshot without it.
	// Viewers must not go back to that after the reconnect.
	fake.Start(t)
	waitLive(true)
	db.insert("d")
	srv.cache.Changed(ctx, "acme")
	expect(4)
}

// A tenant that changes all the time must not cost more queries than polling
// does, and one failed query must not leave a viewer behind.
func TestGuideStreamLoad(t *testing.T) {
	fake := client.StartFake(t)
	db := &database{rows: []string{"a"}}
	kv := guideClient(t, fake.Addr)
	srv := &Server{
		cache: &liveCache{kv: kv, load: db.load}, hub: &liveHub{},
		pollEvery: 200 * time.Millisecond, safetyEvery: time.Hour,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	hubDone := make(chan struct{})
	go func() { defer close(hubDone); srv.hub.Run(ctx, kv) }()
	defer func() { cancel(); <-hubDone }()
	for !srv.hub.live.Load() {
		time.Sleep(time.Millisecond)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live/{tenant}", srv.streamLive)
	web := httptest.NewServer(mux)
	defer web.Close()
	req, _ := http.NewRequestWithContext(ctx, "GET", web.URL+"/live/acme", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	next := newSSE(resp)
	waitFor := func(sessions int) {
		t.Helper()
		for {
			snap, err := next()
			if err != nil {
				t.Fatal(err)
			}
			if len(snap.Sessions) == sessions {
				return
			}
		}
	}
	waitFor(1)

	before, start, commits := db.loadCount(), time.Now(), 0
	for ; time.Since(start) < 5*srv.pollEvery; commits++ {
		db.insert("x")
		srv.cache.Changed(ctx, "acme")
		time.Sleep(5 * time.Millisecond)
	}
	waitFor(1 + commits)
	if n, most := db.loadCount()-before, int(time.Since(start)/srv.pollEvery)+1; n > most {
		t.Errorf("%d queries for %d commits; polling would have made %d", n, commits, most)
	}

	time.Sleep(srv.pollEvery) // the next change is loaded at once, and fails
	db.mu.Lock()
	db.fail = 1
	db.mu.Unlock()
	db.insert("y")
	start = time.Now()
	srv.cache.Changed(ctx, "acme")
	waitFor(2 + commits)
	if took := time.Since(start); took > 5*srv.pollEvery {
		t.Errorf("after a failed query the viewer was behind for %v", took)
	}
}

func newSSE(resp *http.Response) func() (Snapshot, error) {
	dec := &sseReader{resp: resp}
	return dec.next
}

type sseReader struct {
	resp *http.Response
	buf  string
}

func (r *sseReader) next() (Snapshot, error) {
	for {
		if event, rest, ok := strings.Cut(r.buf, "\n\n"); ok {
			r.buf = rest
			if _, data, ok := strings.Cut(event, "\ndata: "); ok {
				var s Snapshot
				return s, json.Unmarshal([]byte(data), &s)
			}
			continue
		}
		b := make([]byte, 4096)
		n, err := r.resp.Body.Read(b)
		r.buf += string(b[:n])
		if err != nil {
			return Snapshot{}, err
		}
	}
}

func TestGuideLease(t *testing.T) {
	fake := client.StartFake(t)
	kv := guideClient(t, fake.Addr)
	ctx := context.Background()
	runs := 0
	err := sweep(ctx, kv, func(ctx context.Context) error {
		runs++
		return sweep(ctx, kv, func(context.Context) error { runs++; return nil }) // another replica
	})
	if err != nil || runs != 1 {
		t.Fatalf("%d runs, %v", runs, err)
	}
	fail := errors.New("failed")
	if err := sweep(ctx, kv, func(context.Context) error { return fail }); err != fail {
		t.Fatalf("the lease was not released, or the error was lost: %v", err)
	}
	fake.Stop()
	if err := sweep(ctx, kv, func(context.Context) error { runs++; return nil }); err != nil || runs != 2 {
		t.Fatalf("without Sider: %d runs, %v", runs, err)
	}
}

func TestGuideMatchesCode(t *testing.T) {
	doc, err := os.ReadFile("../docs/GO_CLIENT.md")
	if err != nil {
		t.Fatal(err)
	}
	code, err := os.ReadFile("guide_test.go")
	if err != nil {
		t.Fatal(err)
	}
	unixText := func(b []byte) string { return strings.ReplaceAll(string(b), "\r\n", "\n") }
	blocks := strings.Split(unixText(doc), "```go\n")[1:]
	if len(blocks) < 3 {
		t.Fatalf("only %d code blocks", len(blocks))
	}
	for _, b := range blocks {
		block, _, _ := strings.Cut(b, "```")
		if !strings.Contains(unixText(code), block) {
			t.Errorf("not in guide_test.go:\n%s", block)
		}
	}
}
