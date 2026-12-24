// Command sider-cloud runs one Sider server process per database and offers an
// HTTP API to create, inspect and delete them.
//
// Every endpoint except /health needs "Authorization: Bearer <admin token>".
// A trusted caller that acts for its own users adds X-Sider-Owner to limit a
// request to one user's databases.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const adminTokenEnv = "SIDER_CLOUD_ADMIN_TOKEN"

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], log); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		log.Error("supervisor failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, log *slog.Logger) error {
	base := ".sider-cloud"
	if home, err := os.UserHomeDir(); err == nil {
		base = filepath.Join(home, base)
	}
	cfg := config{
		startTimeout: 15 * time.Second,
		minBackoff:   500 * time.Millisecond,
		maxBackoff:   30 * time.Second,
		stableAfter:  time.Minute,
		log:          log,
	}
	flags := flag.NewFlagSet("sider-cloud", flag.ContinueOnError)
	listen := flags.String("port", "127.0.0.1:8080", "address of the supervisor API, as [host]:port")
	tokenFile := flags.String("admin-token-file", "", "file holding the admin token; otherwise $"+adminTokenEnv+", otherwise one is generated beside the registry")
	flags.StringVar(&cfg.publicHost, "host", "localhost", "hostname advertised in connection strings")
	flags.StringVar(&cfg.tcpBind, "tcp-bind", "127.0.0.1", "address databases listen on for clients; 0.0.0.0 for every interface")
	flags.StringVar(&cfg.siderBin, "sider-bin", "./sider", "path to the sider server binary")
	flags.StringVar(&cfg.dataDir, "data-dir", filepath.Join(base, "dbs"), "directory for the databases")
	flags.StringVar(&cfg.registryPath, "registry", filepath.Join(base, "registry.json"), "path to the registry file")
	flags.IntVar(&cfg.startTCPPort, "start-tcp-port", 4100, "first port for database clients")
	flags.IntVar(&cfg.startHTTPPort, "start-http-port", 5100, "first loopback port for database HTTP gateways")
	flags.IntVar(&cfg.maxPerOwner, "max-databases-per-owner", 10, "databases one X-Sider-Owner may have; 0 for no limit")
	flags.DurationVar(&cfg.stopTimeout, "stop-timeout", 30*time.Second, "time a database gets to stop before it is killed")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if _, err := exec.LookPath(cfg.siderBin); err != nil {
		return fmt.Errorf("sider server binary: %w", err)
	}

	dir := filepath.Dir(cfg.registryPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// Two supervisors on one registry would overwrite each other's databases.
	lock, err := lockFile(cfg.registryPath + ".lock")
	if err != nil {
		return err
	}
	defer lock.Close()
	token, err := adminToken(*tokenFile, filepath.Join(dir, "admin-token"), log)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	sup, err := newSupervisor(cfg)
	if err != nil {
		return err
	}
	defer sup.Close()

	srv := &http.Server{
		Handler:           newAPI(sup, token, log),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		// Creating and deleting wait for a process.
		WriteTimeout: cfg.startTimeout + cfg.stopTimeout + 30*time.Second,
		IdleTimeout:  2 * time.Minute,
		ErrorLog:     slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	log.Info("supervisor is listening", "address", ln.Addr().String(), "public_host", cfg.publicHost,
		"tcp_bind", cfg.tcpBind, "data_dir", cfg.dataDir)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	// Stopping the databases first also ends the requests that wait on them.
	sup.Close()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		srv.Close()
	}
	return nil
}

// adminToken returns the token from file if set, else from the environment,
// else from generatedPath, which it creates if necessary. It never logs the
// token itself.
func adminToken(file, generatedPath string, log *slog.Logger) (string, error) {
	if file != "" {
		return readToken(file)
	}
	if token := strings.TrimSpace(os.Getenv(adminTokenEnv)); token != "" {
		return token, nil
	}
	token, err := readToken(generatedPath)
	if errors.Is(err, fs.ErrNotExist) {
		token = "sdr_admin_" + randomHex(32)
		err = writeFileAtomic(generatedPath, []byte(token+"\n"))
	}
	if err != nil {
		return "", err
	}
	log.Info("no admin token was configured; using the generated one", "path", generatedPath)
	return token, nil
}

func readToken(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("admin token file %s is empty", path)
	}
	return token, nil
}
