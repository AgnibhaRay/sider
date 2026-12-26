// Package server exposes a storage engine over TCP (the Sider line protocol and
// RESP2 on one port) and HTTP. See docs/ARCHITECTURE.md for the protocol and
// security guarantees.
package server

import (
	"container/list"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/replication"
)

// Store is the part of *engine.DB the server uses.
type Store interface {
	Get(key string) (engine.Entry, error)
	View(key string) (engine.Entry, error)
	Put(key string, value []byte, ttl time.Duration) error
	PutAll(pairs []engine.KeyValue) error
	Set(key string, value []byte, opts engine.SetOptions) (bool, error)
	Delete(keys ...string) (int, error)
	DeleteIfEqual(key string, expected []byte) (bool, error)
	Expire(key string, at time.Time) (bool, error)
	Persist(key string) (bool, error)
	IncrBy(key string, delta int64) (int64, error)
	ClearPrefix(prefix string) (int, error)
	Run(ops []engine.Op) int
	Scan(opts engine.ScanOptions) (entries []engine.Entry, next string, err error)
	Count(prefix string) (int, error)
	Compact(ctx context.Context) error
	Checkpoint(ctx context.Context, dir string) error
	Health() error
	Stats() engine.Stats
}

// Config configures New. The zero value of every field is usable.
type Config struct {
	Name          string
	Version       string
	AuthToken     string            // empty disables authentication
	MaxClients    int               // per listener; default 10000
	IdleTimeout   time.Duration     // 0 = none; never applies to subscribers
	CORSOrigins   []string          // browser origins allowed to use the HTTP API; "*" = any
	MemtableLimit int               // only reported in stats
	SyncMode      string            // only reported in INFO
	TLS           *tls.Config       // enables TLS on both listeners
	Backups       *BackupDir        // nil disables BACKUP and /api/backup; the caller closes it after Shutdown
	Replication   *replication.Node // nil turns it off; the caller closes it after Shutdown
	Logger        *slog.Logger

	// Largest accepted key and value. They must be at least the engine's own
	// limits. Defaults 64 KiB and 16 MiB.
	MaxKeyBytes   int
	MaxValueBytes int
	// Undelivered bytes after which a subscriber is disconnected; default 8 MiB.
	SubscriberQueueBytes int
	// How long one chunk of output may take to be accepted; default 30s.
	WriteTimeout time.Duration
}

// Server serves one Store. Create it with New, run it with Serve.
type Server struct {
	store  Store
	cfg    Config
	log    *slog.Logger
	broker *broker
	hub    *eventHub
	scans  *cursorTable
	stats  *serverStats
	web    *http.Server
	start  time.Time

	sseHeartbeat time.Duration
	wsPing       time.Duration
	authTimeout  time.Duration // from connecting to authenticating

	ctx        context.Context // cancelled when shutdown begins
	cancel     context.CancelFunc
	background sync.WaitGroup // compaction, streams, connections
	compacting atomic.Bool

	mu       sync.Mutex
	tcp      net.Listener
	tcpPort  string
	httpPort string
	conns    map[*conn]struct{}
	unauthed *list.List // of *conn, oldest first
	closing  bool
}

// New returns a server for store. The caller keeps ownership of store and must
// not close it before Shutdown has returned.
func New(store Store, cfg Config) *Server {
	setDefault(&cfg.MaxClients, 10000)
	setDefault(&cfg.MaxKeyBytes, 64<<10)
	setDefault(&cfg.MaxValueBytes, 16<<20)
	setDefault(&cfg.SubscriberQueueBytes, 8<<20)
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{
		store:        store,
		cfg:          cfg,
		log:          cfg.Logger,
		hub:          newEventHub(),
		scans:        newCursorTable(16384, 16<<20),
		stats:        newServerStats(),
		start:        time.Now(),
		sseHeartbeat: 15 * time.Second,
		wsPing:       30 * time.Second,
		authTimeout:  30 * time.Second,
		conns:        make(map[*conn]struct{}),
		unauthed:     list.New(),
	}
	s.broker = newBroker(func(sub *subscriber) {
		s.log.Warn("disconnected slow subscriber", "addr", sub.addr)
	})
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.web = &http.Server{
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    128 << 10, // room for a cursor holding the longest key in base64
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
	return s
}

func setDefault(v *int, def int) {
	if *v <= 0 {
		*v = def
	}
}

// Serve accepts connections until Shutdown is called, when it returns nil, or a
// listener fails, when it returns the error. web may be nil. Serve closes both
// listeners.
func (s *Server) Serve(tcp, web net.Listener) error {
	defer tcp.Close()
	if web != nil {
		defer web.Close()
	}
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.tcp = tcp
	s.tcpPort = portOf(tcp)
	if web != nil {
		s.httpPort = portOf(web)
	}
	s.background.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.background.Done()
		s.stats.sampleRate(s.ctx)
	}()

	failures := make(chan error, 2)
	running := 1
	go func() { failures <- s.acceptTCP(tcp) }()
	if web != nil {
		running++
		go func() {
			var l net.Listener = &limitListener{Listener: web, max: int64(s.cfg.MaxClients),
				onRefuse: func() { s.stats.reject(s.log, "HTTP") }}
			if s.cfg.TLS != nil {
				l = tls.NewListener(l, s.cfg.TLS)
			}
			err := s.web.Serve(l)
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			} else {
				err = fmt.Errorf("HTTP listener: %w", err)
			}
			failures <- err
		}()
	}
	for range running {
		if err := <-failures; err != nil {
			return err
		}
	}
	return nil
}

func portOf(l net.Listener) string {
	_, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		return l.Addr().String()
	}
	return ":" + port
}

func (s *Server) acceptTCP(l net.Listener) error {
	backoff := time.Duration(0)
	for {
		nc, err := l.Accept()
		if err != nil {
			if s.ctx.Err() != nil {
				return nil
			}
			if errors.Is(err, net.ErrClosed) {
				return fmt.Errorf("TCP listener: %w", err)
			}
			// Usually the process is out of file descriptors; it can recover.
			backoff = min(max(2*backoff, 5*time.Millisecond), time.Second)
			s.log.Error("accept failed", "error", err, "retry_in", backoff)
			select {
			case <-time.After(backoff):
			case <-s.ctx.Done():
				return nil
			}
			continue
		}
		backoff = 0
		s.startConn(nc)
	}
}

// Shutdown stops accepting, lets running commands finish until ctx is done, then
// cuts the remaining connections. It returns ctx.Err() if it had to. After that the
// connected replicas get what they still lack, which can take a few seconds more.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	tcp := s.tcp
	s.mu.Unlock()
	s.cancel()
	if tcp != nil {
		tcp.Close()
	}
	s.mu.Lock()
	for c := range s.conns {
		c.interrupt()
	}
	s.mu.Unlock()

	webErr := s.web.Shutdown(ctx)
	if webErr != nil {
		s.web.Close()
	}
	done := make(chan struct{})
	go func() {
		s.background.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.mu.Lock()
		for c := range s.conns {
			c.raw.Close()
		}
		s.mu.Unlock()
		// A cut connection ends as soon as its current engine call returns.
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		webErr = ctx.Err()
	}
	if s.cfg.Replication != nil {
		s.cfg.Replication.Drain() // however long the clients took
	}
	return webErr
}

// authorized compares in constant time, without revealing the token's length.
func (s *Server) authorized(token string) bool {
	if s.cfg.AuthToken == "" {
		return true
	}
	want, got := sha256.Sum256([]byte(s.cfg.AuthToken)), sha256.Sum256([]byte(token))
	ok := subtle.ConstantTimeCompare(want[:], got[:]) == 1
	if !ok {
		s.stats.authFailures.Add(1)
	}
	return ok
}

// startCompaction runs a full compaction in the background unless one is already
// running.
func (s *Server) startCompaction() {
	if !s.compacting.CompareAndSwap(false, true) {
		return
	}
	if !s.track() {
		s.compacting.Store(false)
		return
	}
	go func() {
		defer s.background.Done()
		defer s.compacting.Store(false)
		defer s.recovered("compaction", "")
		if err := s.store.Compact(s.ctx); err != nil && s.ctx.Err() == nil {
			s.log.Error("compaction failed", "error", err)
		}
	}()
}

// track adds to s.background unless shutdown has begun.
func (s *Server) track() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.background.Add(1)
	return true
}

// absent reports errors that mean a key cannot exist, for operations where that
// is an ordinary result.
func absent(err error) bool {
	return errors.Is(err, engine.ErrNotFound) || errors.Is(err, engine.ErrEmptyKey) ||
		errors.Is(err, engine.ErrKeyTooLarge)
}

var clientErrors = []error{
	engine.ErrNotFound, engine.ErrClosed, engine.ErrCorrupt, engine.ErrReadOnly, engine.ErrStorage,
	engine.ErrKeyTooLarge, engine.ErrValueTooLarge, engine.ErrEmptyKey, engine.ErrNotInteger, engine.ErrOverflow,
	engine.ErrReplica, engine.ErrLoading,
	errBackupsOff, errBackupName, errBackupExists, errBackupRunning, errShuttingDown,
	errBackupFailed, // last: it wraps the cause, which is more useful if it is one of the above
}

// errText describes err to a client. Details such as file paths go to the log.
func (s *Server) errText(err error) string {
	for _, known := range clientErrors {
		if errors.Is(err, known) {
			if errors.Is(err, engine.ErrCorrupt) {
				s.log.Error("corruption detected", "error", err)
			}
			return strings.TrimPrefix(known.Error(), "sider: ")
		}
	}
	s.log.Error("command failed", "error", err)
	return "internal error"
}

// expiresAt converts a client's expiry (relative to now, or an absolute Unix
// time) to a time. Times in the past are returned as such; ok is false when the
// time cannot be represented in Unix nanoseconds.
func expiresAt(n int64, unit time.Duration, absolute bool, now time.Time) (at time.Time, ok bool) {
	base := now
	if absolute {
		base = time.Unix(0, 0)
	}
	if n > (math.MaxInt64-base.UnixNano())/int64(unit) {
		return time.Time{}, false
	}
	if n <= 0 {
		return time.Unix(0, 1), true
	}
	return base.Add(time.Duration(n) * unit), true
}

type statField struct {
	name  string
	value any
}

// statFields returns the fields v2.1 reported in INFO and /api/stats.
func (s *Server) statFields(st engine.Stats) []statField {
	s.mu.Lock()
	tcpPort, httpPort := s.tcpPort, s.httpPort
	s.mu.Unlock()
	return []statField{
		{"status", "online"},
		{"name", s.cfg.Name},
		{"version", s.cfg.Version},
		{"port", tcpPort},
		{"http_port", httpPort},
		{"uptime_seconds", int64(time.Since(s.start).Seconds())},
		{"memtable_entries", st.MemtableEntries},
		{"memtable_bytes", st.MemtableBytes},
		{"memtable_limit", s.cfg.MemtableLimit},
		{"sstables_count", st.Tables},
		{"sstables_bytes", st.TableBytes},
		{"wal_bytes", st.WALBytes},
		{"total_ops", s.stats.dataOps.Load()},
		{"ops_per_sec", s.stats.opsPerSec.Load()},
		{"connected_clients", s.stats.clients.Load()},
		{"auth_required", s.cfg.AuthToken != ""},
	}
}

func (s *Server) info() string {
	var b strings.Builder
	b.WriteString("# Sider Server\r\n")
	for _, f := range s.statFields(s.store.Stats()) {
		fmt.Fprintf(&b, "%s:%v\r\n", f.name, f.value)
	}
	if s.cfg.SyncMode != "" {
		fmt.Fprintf(&b, "sync_mode:%s\r\n", s.cfg.SyncMode)
	}
	return b.String()
}
