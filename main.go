// Command sider runs the Sider database server. It must stay a single file:
// deployments build it with "go build -o sider main.go".
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/replication"
	"github.com/AgnibhaRay/sider/v2/internal/server"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

// version can be set with -ldflags "-X main.version=...".
var version = "2.2.0"

const shutdownTimeout = 10 * time.Second

type config struct {
	port, httpPort   string
	dataDir, walFile string
	backupDir        string
	name             string
	authToken        string
	authTokenFile    string
	memtableLimit    int
	memtableBytes    int64
	cacheBytes       int64
	sync             string
	syncInterval     time.Duration
	corsOrigins      string
	maxClients       int
	idleTimeout      time.Duration
	tlsCert, tlsKey  string
	replication      bool
	replicaOf        string
	advertise        string
	primaryTLS       bool
	primaryTLSCA     string
	replicaLogBytes  int64
	logFormat        string
	version          bool

	syncMode   engine.SyncMode
	tls        *tls.Config
	primaryCfg *tls.Config // for the connection to the primary; nil without TLS
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop() // a second signal kills the process
	}()
	os.Exit(run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, os.Stderr))
}

// run is main without the process globals. It returns the exit code.
func run(ctx context.Context, args []string, env func(string) (string, bool), stdout, stderr io.Writer) int {
	cfg, err := parseConfig(args, env, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, "sider:", err)
		return 2
	}
	if cfg.version {
		fmt.Fprintln(stdout, "sider", version)
		return 0
	}

	log := slog.New(slog.NewTextHandler(stderr, nil))
	if cfg.logFormat == "json" {
		log = slog.New(slog.NewJSONHandler(stderr, nil))
	}
	if err := serve(ctx, cfg, log); err != nil {
		log.Error("sider stopped", "error", err)
		return 1
	}
	log.Info("sider stopped")
	return 0
}

func serve(ctx context.Context, cfg config, log *slog.Logger) (err error) {
	keepLog := int64(0)
	if replication.InUse(vfs.OS(), cfg.dataDir) {
		if !cfg.replication {
			// What is written without it could later be taken for what replicas have.
			return fmt.Errorf("the database in %s has replicas or is one, but replication is turned off (--replication=false); "+
				"to make it independent of the others for good, delete the file REPLICATION there", cfg.dataDir)
		}
		keepLog = cfg.replicaLogBytes
	}
	db, err := engine.Open(engine.Options{
		Dir:             cfg.dataDir,
		WALPath:         cfg.walFile,
		Sync:            cfg.syncMode,
		SyncInterval:    cfg.syncInterval,
		MemtableBytes:   cfg.memtableBytes,
		MemtableEntries: cfg.memtableLimit,
		CacheBytes:      cfg.engineCache(),
		KeepLogBytes:    keepLog,
		Logger:          log,
	})
	if err != nil {
		return fmt.Errorf("cannot open the database in %s (WAL %s): %w", cfg.dataDir, cfg.walFile, err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("closing the database: %w", closeErr))
		}
	}()

	var backups *server.BackupDir
	if cfg.backupDir != "" {
		if backups, err = server.OpenBackupDir(cfg.backupDir, cfg.dataDir, cfg.walFile); err != nil {
			return fmt.Errorf("cannot use the backup directory (--backup-dir): %w", err)
		}
		defer backups.Close()
	}

	tcp, err := net.Listen("tcp", cfg.port)
	if err != nil {
		return fmt.Errorf("cannot listen for clients (--port): %w", err)
	}
	defer tcp.Close()
	warnIfExposed(log, cfg, "TCP", tcp.Addr())
	var web net.Listener
	httpAddr := "disabled"
	if cfg.httpPort != "" {
		if web, err = net.Listen("tcp", cfg.httpPort); err != nil {
			return fmt.Errorf("cannot listen for HTTP (--http-port): %w", err)
		}
		defer web.Close()
		httpAddr = web.Addr().String()
		warnIfExposed(log, cfg, "HTTP", web.Addr())
	}

	listeners := 1
	if web != nil {
		listeners = 2
	}
	maxClients := server.FitMaxClients(cfg.maxClients, listeners)
	if maxClients < cfg.maxClients {
		log.Warn("lowered --max-clients to fit the limit on open files (ulimit -n)", "max_clients", maxClients, "wanted", cfg.maxClients)
	}

	var node *replication.Node
	if cfg.replication {
		node, err = replication.Open(replication.Options{
			DB:        db,
			Dir:       cfg.dataDir,
			Primary:   cfg.replicaOf,
			Name:      cfg.name,
			Advertise: advertisedAddress(cfg.advertise, tcp.Addr()),
			Token:     cfg.authToken,
			TLS:       cfg.primaryCfg,
			LogBytes:  cfg.replicaLogBytes,
			Logger:    log,
		})
		if err != nil {
			return err
		}
		defer node.Close() // before the database is
	}

	srv := server.New(db, server.Config{
		Name:          cfg.name,
		Version:       version,
		AuthToken:     cfg.authToken,
		MaxClients:    maxClients,
		IdleTimeout:   cfg.idleTimeout,
		CORSOrigins:   splitList(cfg.corsOrigins),
		MemtableLimit: cfg.memtableLimit,
		SyncMode:      cfg.sync,
		TLS:           cfg.tls,
		Backups:       backups,
		Replication:   node,
		Logger:        log,
	})
	log.Info("sider is ready", "version", version, "name", cfg.name, "tcp", tcp.Addr().String(), "http", httpAddr,
		"data_dir", cfg.dataDir, "wal", cfg.walFile, "backup_dir", cfg.backupDir, "sync", cfg.sync, "auth", cfg.authToken != "", "tls", cfg.tls != nil, "replica", node != nil && node.IsReplica())

	served := make(chan error, 1)
	go func() { served <- srv.Serve(tcp, web) }()
	var serveErr error
	select {
	case serveErr = <-served:
	case <-ctx.Done():
		log.Info("shutting down")
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(stopCtx); err != nil {
		log.Warn("cut connections that did not finish in time", "error", err)
	}
	return serveErr
}

// advertisedAddress is what the other nodes and their clients are told. A listener on
// all interfaces does not know its address; the primary fills in where it sees the
// replica come from.
func advertisedAddress(given string, listener net.Addr) string {
	if given != "" {
		return given
	}
	host, port, err := net.SplitHostPort(listener.String())
	if err != nil {
		return ""
	}
	if ip := net.ParseIP(host); ip == nil || ip.IsUnspecified() {
		host = ""
	}
	return net.JoinHostPort(host, port)
}

func warnIfExposed(log *slog.Logger, cfg config, listener string, addr net.Addr) {
	if tcp, ok := addr.(*net.TCPAddr); ok && tcp.IP.IsLoopback() || cfg.authToken != "" {
		return
	}
	log.Warn("SECURITY: reachable from the network WITHOUT AUTHENTICATION: anyone who can connect can read, change and delete all data. "+
		"Set --auth-token-file (or SIDER_AUTH_TOKEN), or bind 127.0.0.1.", "listener", listener, "addr", addr.String())
}

// parseConfig reads the flags; a flag that is not given falls back to the
// environment variable SIDER_<NAME>, for example SIDER_HTTP_PORT.
func parseConfig(args []string, env func(string) (string, bool), output io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("sider", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&c.port, "port", "127.0.0.1:4000", "client address: 4000 (loopback only), :4000 (all interfaces) or host:port")
	fs.StringVar(&c.httpPort, "http-port", "127.0.0.1:4001", "HTTP address, same forms as --port; empty disables HTTP")
	fs.StringVar(&c.dataDir, "data-dir", "data", "directory for tables")
	fs.StringVar(&c.walFile, "wal-file", "sider.wal", "write-ahead log path")
	fs.StringVar(&c.backupDir, "backup-dir", "", "directory for backups made with BACKUP or POST /api/backup; empty disables them")
	fs.StringVar(&c.name, "name", "sider-primary", "instance name shown in stats")
	fs.StringVar(&c.authToken, "auth-token", "", "token clients must present; visible in process listings, prefer --auth-token-file")
	fs.StringVar(&c.authTokenFile, "auth-token-file", "", "file containing the token")
	fs.IntVar(&c.memtableLimit, "memtable-limit", 0, "also flush the memtable at this many keys; 0 = by size only")
	fs.Int64Var(&c.memtableBytes, "memtable-bytes", 8<<20, "flush the memtable at this size")
	fs.Int64Var(&c.cacheBytes, "cache-bytes", 32<<20, "keep up to this much of the tables in memory; 0 = none")
	fs.StringVar(&c.sync, "sync", "always", "when writes reach the disk: always, interval or never")
	fs.DurationVar(&c.syncInterval, "sync-interval", 100*time.Millisecond, "sync period for --sync=interval")
	fs.StringVar(&c.corsOrigins, "cors-origins", "", "comma-separated browser origins allowed to use the HTTP API; * allows any")
	fs.IntVar(&c.maxClients, "max-clients", 10000, "connection limit, per listener")
	fs.DurationVar(&c.idleTimeout, "idle-timeout", 0, "disconnect clients idle this long; 0 = never; subscribers are exempt")
	fs.StringVar(&c.tlsCert, "tls-cert", "", "certificate file (PEM); enables TLS on both listeners")
	fs.StringVar(&c.tlsKey, "tls-key", "", "private key file (PEM)")
	fs.StringVar(&c.replicaOf, "replica-of", "", "host:port of the primary to follow; this server is then a read-only replica")
	fs.StringVar(&c.advertise, "advertise", "", "host:port at which others reach this server; shown on the primary; default: as seen from there")
	fs.BoolVar(&c.primaryTLS, "primary-tls", false, "connect to the primary with TLS")
	fs.StringVar(&c.primaryTLSCA, "primary-tls-ca", "", "file of certificates (PEM) to trust instead of the system's; implies --primary-tls")
	fs.Int64Var(&c.replicaLogBytes, "replica-log-bytes", replication.DefaultLogBytes, "log to keep for replicas that are away; those that miss more get a new copy")
	fs.BoolVar(&c.replication, "replication", true, "allow replicas to connect, and clients to change the role with REPLICAOF")
	fs.StringVar(&c.logFormat, "log-format", "text", "text or json")
	fs.BoolVar(&c.version, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return c, err
	}
	if fs.NArg() > 0 {
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if c.version {
		return c, nil
	}

	given := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { given[f.Name] = true })
	// The two ways to pass a token are one setting: a flag for either wins over
	// the environment for both.
	tokenGiven := given["auth-token"] || given["auth-token-file"]
	var envErr error
	fs.VisitAll(func(f *flag.Flag) {
		if given[f.Name] || f.Name == "version" || tokenGiven && strings.HasPrefix(f.Name, "auth-token") {
			return
		}
		name := "SIDER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		if value, ok := env(name); ok {
			if err := fs.Set(f.Name, value); err != nil {
				envErr = errors.Join(envErr, fmt.Errorf("%s=%q: %w", name, value, err))
			}
		}
	})
	if envErr != nil {
		return c, envErr
	}
	return c, c.validate()
}

// engineCache translates the flag, where 0 means none, for the engine, where it
// means the default.
func (c *config) engineCache() int64 {
	if c.cacheBytes == 0 {
		return -1
	}
	return c.cacheBytes
}

func (c *config) validate() error {
	var err error
	if c.port, err = listenAddress(c.port); err != nil {
		return fmt.Errorf("port: %w", err)
	}
	if c.port == "" {
		return errors.New("port: must not be empty")
	}
	if c.httpPort, err = listenAddress(c.httpPort); err != nil {
		return fmt.Errorf("http-port: %w", err)
	}
	if c.dataDir == "" || c.walFile == "" {
		return errors.New("data-dir and wal-file must not be empty")
	}
	c.dataDir, c.walFile = filepath.Clean(c.dataDir), filepath.Clean(c.walFile)
	if c.backupDir != "" {
		c.backupDir = filepath.Clean(c.backupDir)
	}

	switch c.sync {
	case "always":
		c.syncMode = engine.SyncAlways
	case "interval":
		c.syncMode = engine.SyncInterval
	case "never":
		c.syncMode = engine.SyncNever
	default:
		return fmt.Errorf("sync: %q is not always, interval or never", c.sync)
	}
	if c.logFormat != "text" && c.logFormat != "json" {
		return fmt.Errorf("log-format: %q is not text or json", c.logFormat)
	}
	if c.memtableLimit < 0 || c.memtableBytes <= 0 || c.cacheBytes < 0 || c.syncInterval <= 0 || c.maxClients <= 0 || c.idleTimeout < 0 {
		return errors.New("memtable-bytes, sync-interval and max-clients must be positive; memtable-limit, cache-bytes and idle-timeout must not be negative")
	}

	if c.authTokenFile != "" {
		if c.authToken != "" {
			return errors.New("auth-token and auth-token-file are both set; use one")
		}
		data, err := os.ReadFile(c.authTokenFile)
		if err != nil {
			return fmt.Errorf("auth-token-file: %w", err)
		}
		if c.authToken = strings.TrimSpace(string(data)); c.authToken == "" {
			return fmt.Errorf("auth-token-file: %s is empty", c.authTokenFile)
		}
	}
	// The line protocol could not carry such a token.
	if strings.ContainsFunc(c.authToken, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return errors.New("the auth token must not contain spaces or control characters")
	}

	if err := c.validateReplication(); err != nil {
		return err
	}
	if (c.tlsCert == "") != (c.tlsKey == "") {
		return errors.New("tls-cert and tls-key must be set together")
	}
	if c.tlsCert != "" {
		cert, err := tls.LoadX509KeyPair(c.tlsCert, c.tlsKey)
		if err != nil {
			return fmt.Errorf("loading the TLS certificate: %w", err)
		}
		c.tls = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	return nil
}

func (c *config) validateReplication() error {
	if c.replicaLogBytes <= 0 {
		return errors.New("replica-log-bytes must be positive")
	}
	if c.replicaOf != "" && !c.replication {
		return errors.New("replica-of needs replication, which is turned off")
	}
	for name, addr := range map[string]string{"replica-of": c.replicaOf, "advertise": c.advertise} {
		if addr == "" {
			continue
		}
		host, port, err := net.SplitHostPort(addr)
		if n, portErr := strconv.ParseUint(port, 10, 16); err != nil || host == "" || portErr != nil || n == 0 {
			return fmt.Errorf("%s: %q is not host:port", name, addr)
		}
	}
	if !c.primaryTLS && c.primaryTLSCA == "" {
		return nil
	}
	c.primaryCfg = &tls.Config{MinVersion: tls.VersionTLS12}
	if c.primaryTLSCA != "" {
		pem, err := os.ReadFile(c.primaryTLSCA)
		if err != nil {
			return fmt.Errorf("primary-tls-ca: %w", err)
		}
		c.primaryCfg.RootCAs = x509.NewCertPool()
		if !c.primaryCfg.RootCAs.AppendCertsFromPEM(pem) {
			return fmt.Errorf("primary-tls-ca: no certificate in %s", c.primaryTLSCA)
		}
	}
	return nil
}

// listenAddress accepts "4000" (loopback), ":4000" (all interfaces) and
// "host:port".
func listenAddress(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	if !strings.Contains(s, ":") {
		s = "127.0.0.1:" + s
	}
	_, port, err := net.SplitHostPort(s)
	if err != nil {
		return "", err
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return "", fmt.Errorf("%q is not a port number", port)
	}
	return s, nil
}

func splitList(s string) []string {
	var items []string
	for _, item := range strings.Split(s, ",") {
		if item = strings.TrimRight(strings.TrimSpace(item), "/"); item != "" {
			items = append(items, item)
		}
	}
	return items
}
