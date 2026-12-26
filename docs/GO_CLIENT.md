# Go client

`github.com/AgnibhaRay/sider/v2/client` uses only the standard library and speaks RESP2, so keys and values may hold any bytes, including newlines.

**Postgres stays the source of truth.** Sider holds copies, notifications and leases. Every caller must keep working, more slowly, when Sider is down, restarted or wiped: use a short timeout on each call and fall back to Postgres on any error. Nothing may exist only in Sider, and no correctness rule may depend on it.

The examples below are compiled and tested in `client/guide_test.go`.

## Setup

```go
// connect is called once per process.
func connect(addr, token string, tlsConfig *tls.Config) (*client.Client, error) {
	return client.New(client.Options{
		Addr:  addr, // host:port
		Token: token,
		TLS:   tlsConfig, // nil only on loopback or a private network
	})
}
```

`New` does not connect, so the application starts even when Sider is down. `Ping` checks that the server answers and accepts the token. A `Client` is a pool (`PoolSize`, default 10) and is safe for concurrent use. Each subscription uses one more connection.

```go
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
```

The first call on a new connection needs about four round trips for TCP, TLS and `AUTH`, later ones need one. If the timeout is too short for that, the call fails, but the connection is still completed and the next call uses it. Allow at least two round trips.

Also available: `Backup`, `Del`, `Exists`, `Incr`, `IncrBy`, `Expire`, `Persist`, `TTL`, `MGet`, `MSet`, `GetJSON`, `SetJSON`, `ClearPrefix`, `Publish`, `Ping`, and `for key, err := range kv.Scan(ctx, "prefix:")`. `Set` reports whether it wrote, which matters with `NX`, `XX` and `IfEqual`.

### Errors, timeouts and retries

* `ErrNil`: the key does not exist. `ServerError`: the server refused the command. `ErrProtocol`: the reply made no sense. `ErrClosed`: the client was closed. A cancelled or expired context gives `context.Canceled` or `context.DeadlineExceeded` (test with `errors.Is`). Anything else is a network failure.
* `ReadTimeout` (default 5s) limits silence, not total time. Only the context limits a whole call, so always set one. `Backup` and `ClearPrefix` ignore `ReadTimeout`, because the server may work for a long time before it answers.
* After a network failure a command is retried (`MaxRetries`, default 2) if none of it was sent, or if repeating it changes neither the state nor the reply: reads, plain `Set`, `MSet`, `Expire`, `Extend`. `Incr`, `Del`, `Publish`, `Backup`, conditional `Set` and `ClearPrefix` are not repeated once sent; after an error they may or may not have happened. Timeouts are never retried.
* A connection that saw an error or a cancellation is closed, never reused.
* `MSet` is atomic and syncs to disk once, however many keys it has. The server refuses more than 64 MiB or 524,287 pairs in one call, so load large amounts in batches of a few thousand keys. `Pipeline` saves round trips but is not a transaction. Its writes share disk syncs too, unless the server is older than 2.3: that syncs them one after another, a few milliseconds each on a laptop, so use `MSet` for bulk writes there, and allow for the time in the context.

## Cache-aside with JSON

sutr-os has three SSE handlers (`streamLiveOrchestration`, `streamFleetSessions`, `streamAgentSessionEvents`) that rebuild their payload from Postgres every 1 to 1.5 seconds for each viewer. The snapshot can be shared:

```go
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
```

The version number in the key is what keeps old data out. With a fixed key and a plain delete, a reader that loaded rows just before a commit could store them just after the delete. Here it stores them under the old version, which nobody reads again. The version is read before the rows, so an entry is never older than its version.

If `Changed` cannot reach Sider, readers may see the old snapshot until its TTL ends, so the TTL is the limit on staleness. Keep it short.

Three things to change in sutr-os first:

* All three builders ignore errors. Caching such a result would show every viewer an empty list, or an empty approval queue. Return the error instead:
  * `buildLiveOrchestrationSnapshot`: `ListAgentSessions`, `ListToolExecutions`, `GetDailyUsage`
  * `buildFleetSnapshot`: `ListEscalations`, `GetDailyUsage`
  * `buildSessionBundle`: `ListToolExecutions`, `ListChildAgentSessions`, `ListEscalationsByWorkflow`, `GetDailyUsage`
* `streamAgentSessionEvents` also sends live workflow state (status, turn, `waiting_on`), which `buildSessionBundle` gets from Temporal with `QueryWorkflow`. That state changes without a commit, so nobody calls `Changed` for it. Leave this handler polling, or cache only the rows and keep querying Temporal on every tick.
* Check that the caller may see the tenant before reading the cache. Row-level security does not protect what is in Sider.

## Pub/sub feeding an SSE handler

A subscription delivers three kinds of message:

| Kind | Meaning | What to do |
| --- | --- | --- |
| `KindMessage` | A payload was published | Refetch what it names |
| `KindResync` | The subscription is live, for the first time or again | Refetch everything: messages may have been missed |
| `KindDown` | The subscription is interrupted; `Err` says why | Poll until the next `KindResync` |

Delivery is at most once, so treat a message as a hint to refetch, never as the data itself. `Subscribe` returns at once and reconnects by itself, with jittered delays from 0.1 to 5 seconds. It ends when its context does.

One subscription per process is enough for any number of viewers:

```go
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
```

The handler then queries only when something changed, and never more often than today. It polls while the hub is down, and checks Postgres every 15 seconds in case a writer could not notify:

```go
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
```

Call `Changed` after every commit that affects the stream, in the API and in the Temporal workers. In a workflow, call it from an activity, not from workflow code.

This saves queries while nothing changes. A viewer of a quiet tenant costs one load every 15 seconds and sees a change at once. A tenant that changes all the time costs at most one load per viewer per `pollEvery`, the same as polling: viewers that wake together all find the new version missing. To share those loads within a process, put the call to `load` in `Snapshot` inside a `singleflight.Group` (`golang.org/x/sync`, which sutr-os already uses). Use `key`, which contains the version, as its key, and a context that does not end when the first viewer leaves.

## Leases

`AcquireLock` tries once and returns `ErrLockHeld` if someone else has the lock. `Extend` and `Release` compare a random token on the server, so they never touch a lock that has passed to someone else; they return `ErrLockLost` instead.

```go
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
```

**A lease is advisory. It is not a substitute for a database transaction.** A holder that is paused for longer than the ttl does not notice, and two holders can then run at once. Use a lease to avoid duplicate work. Where a duplicate would do harm, such as sending a message or moving money, rely on a Postgres transaction, a unique `dedupe_key`, or `SELECT ... FOR UPDATE`, as `internal/ledger` does today.

## Tests

`go test ./client` also builds and starts the real server. Set `SIDER_SKIP_INTEGRATION=1` to leave that part out.
