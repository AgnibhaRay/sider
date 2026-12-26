package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const testTimeout = 20 * time.Second

// TestMain lets tests run this binary as the real server process.
func TestMain(m *testing.M) {
	if os.Getenv("SIDER_TEST_RUN_MAIN") == "1" {
		main()
	}
	os.Exit(m.Run())
}

func noEnv(string) (string, bool) { return "", false }

func envMap(m map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) { v, ok := m[name]; return v, ok }
}

// instance is a running server.
type instance struct {
	tcp, web string
	log      *logBuffer
	wait     func() int // blocks until the server has exited
}

// logBuffer collects the log and announces the addresses in the ready line.
type logBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	ready chan [2]string
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf.Write(p)
	for _, line := range bytes.Split(p, []byte("\n")) {
		var entry struct{ Msg, TCP, HTTP string }
		if json.Unmarshal(line, &entry) == nil && entry.Msg == "sider is ready" {
			l.ready <- [2]string{entry.TCP, entry.HTTP}
		}
	}
	return len(p), nil
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func dirArgs(dir string) []string {
	return []string{"--port", "127.0.0.1:0", "--http-port", "127.0.0.1:0", "--log-format", "json",
		"--data-dir", filepath.Join(dir, "data"), "--wal-file", filepath.Join(dir, "sider.wal")}
}

func startInstance(t *testing.T, args ...string) (instance, context.CancelFunc) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	log := &logBuffer{ready: make(chan [2]string, 1)}
	exit := make(chan int, 1)
	go func() { exit <- run(ctx, args, noEnv, io.Discard, log) }()
	wait := sync.OnceValue(func() int { return <-exit })
	t.Cleanup(func() { stop(); wait() })
	return awaitReady(t, log, wait), stop
}

func awaitReady(t *testing.T, log *logBuffer, wait func() int) instance {
	t.Helper()
	select {
	case addrs := <-log.ready:
		return instance{addrs[0], addrs[1], log, wait}
	case <-time.After(testTimeout):
		t.Fatalf("server did not start:\n%s", log)
		return instance{}
	}
}

// session sends line commands over one connection.
func (i instance) session(t *testing.T) func(cmd string) string {
	t.Helper()
	conn, err := net.Dial("tcp", i.tcp)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(testTimeout))
	r := bufio.NewReader(conn)
	return func(cmd string) string {
		t.Helper()
		io.WriteString(conn, cmd+"\n")
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("%s: %v", cmd, err)
		}
		return strings.TrimSuffix(line, "\n")
	}
}

func expect(t *testing.T, ask func(string) string, steps ...string) {
	t.Helper()
	for i := 0; i < len(steps); i += 2 {
		if got := ask(steps[i]); got != steps[i+1] {
			t.Errorf("%s: got %q, want %q", steps[i], got, steps[i+1])
		}
	}
}

func TestDataSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	server, stop := startInstance(t, dirArgs(dir)...)
	expect(t, server.session(t),
		"PUT k1 v1", "OK", "PUT k1 v2", "OK", "GET k1", "v2",
		"PUT gone x", "OK", "DEL gone", "OK",
		"PUTEX brief 1 x", "OK", "PUTEX long 1000 y", "OK",
		"PUT cache:user:1 alice", "OK", "PUT cache:user:2 bob", "OK", "PUT cache:order:100 o", "OK",
		"CLEAR cache:user:", "CLEARED 2",
	)
	stop()
	if code := server.wait(); code != 0 {
		t.Fatalf("exit code %d:\n%s", code, server.log)
	}

	server, _ = startInstance(t, dirArgs(dir)...)
	time.Sleep(time.Second) // until "brief" has expired
	expect(t, server.session(t),
		"GET k1", "v2", "TTL k1", "-1", "GET gone", "(nil)",
		"GET brief", "(nil)", "TTL brief", "-2", "GET long", "y",
		"GET cache:user:1", "(nil)", "GET cache:user:2", "(nil)", "GET cache:order:100", "o",
	)
}

func TestBackupAndRestore(t *testing.T) {
	dir, backups, restored := t.TempDir(), filepath.Join(t.TempDir(), "backups"), t.TempDir()
	server, stop := startInstance(t, append(dirArgs(dir), "--backup-dir", backups)...)
	ask := server.session(t)
	expect(t, ask, "PUT k before", "OK", "PUTEX brief 1000 x", "OK")
	resp, err := http.Post("http://"+server.web+"/api/backup", "application/json", strings.NewReader(`{"name":"one"}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != `{"name":"one"}`+"\n" {
		t.Fatalf("backup: %d %s", resp.StatusCode, body)
	}
	expect(t, ask, "PUT k after", "OK")

	// The WAL of the restored server is somewhere else, and new.
	if err := os.CopyFS(filepath.Join(restored, "tables"), os.DirFS(filepath.Join(backups, "one"))); err != nil {
		t.Fatal(err)
	}
	args := append(dirArgs(restored), "--data-dir", filepath.Join(restored, "tables"), "--wal-file", filepath.Join(restored, "log", "other.wal"))
	for range 2 {
		copied, stop := startInstance(t, args...)
		expect(t, copied.session(t), "GET k", "before", "GET brief", "x")
		stop()
		copied.wait()
	}
	expect(t, ask, "GET k", "after")
	stop()
	server.wait()

	// A log that belongs to other data is refused, not mixed in.
	var stderr bytes.Buffer
	stray := append(dirArgs(dir), "--data-dir", filepath.Join(backups, "one"))
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if code := run(ctx, stray, noEnv, io.Discard, &stderr); code != 1 || !strings.Contains(stderr.String(), "log of another database") {
		t.Errorf("restore over an old log: exit code %d, output %s", code, &stderr)
	}
}

func TestTokenProtectsBothPorts(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server, _ := startInstance(t, append(dirArgs(dir), "--auth-token-file", tokenFile, "--name", "prod")...)
	expect(t, server.session(t),
		"PUT k v", "ERR NOAUTH Authentication required", "AUTH nope", "ERR invalid password",
		"AUTH file-token", "OK", "PUT k v", "OK", "GET k", "v",
	)
	get := func(token string) (int, string) {
		req, _ := http.NewRequest("GET", "http://"+server.web+"/api/stats", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	if status, _ := get("nope"); status != http.StatusUnauthorized {
		t.Errorf("wrong token: %d", status)
	}
	status, body := get("file-token")
	if status != http.StatusOK || !strings.Contains(body, `"name":"prod"`) || !strings.Contains(body, `"memtable_entries":1`) {
		t.Errorf("stats: %d %s", status, body)
	}
	if strings.Contains(server.log.String(), "file-token") {
		t.Error("the token was logged")
	}
}

func TestSignalStopsTheProcessCleanly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot deliver SIGTERM to a process")
	}
	dir := t.TempDir()
	for _, sig := range []os.Signal{syscall.SIGTERM, os.Interrupt} {
		cmd := exec.Command(os.Args[0], dirArgs(dir)...)
		cmd.Env = append(os.Environ(), "SIDER_TEST_RUN_MAIN=1")
		log := &logBuffer{ready: make(chan [2]string, 1)}
		cmd.Stderr = log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		wait := sync.OnceValue(func() int { cmd.Wait(); return cmd.ProcessState.ExitCode() })
		t.Cleanup(func() { cmd.Process.Kill(); wait() })
		server := awaitReady(t, log, wait)
		ask := server.session(t)
		ask("SUBSCRIBE idle") // an idle subscriber must not hold up the exit
		expect(t, server.session(t), "PUT k "+sig.String(), "OK")

		start := time.Now()
		cmd.Process.Signal(sig)
		if code := wait(); code != 0 {
			t.Fatalf("%v: exit code %d:\n%s", sig, code, log)
		}
		if took := time.Since(start); took > shutdownTimeout/2 {
			t.Errorf("%v: exit took %v", sig, took)
		}
		db, err := engine.Open(engine.Options{Dir: filepath.Join(dir, "data"), WALPath: filepath.Join(dir, "sider.wal")})
		if err != nil {
			t.Fatal(err)
		}
		if e, err := db.Get("k"); err != nil || string(e.Value) != sig.String() {
			t.Errorf("%v: got %q %v", sig, e.Value, err)
		}
		db.Close()
	}
}

// Clients that take every file descriptor would keep the engine from starting a
// new log, and then no write would succeed.
func TestIdleClientsLeaveFilesForTheEngine(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no ulimit")
	}
	args := append([]string{"-c", `ulimit -n 200 && exec "$0" "$@"`, os.Args[0]}, dirArgs(t.TempDir())...)
	cmd := exec.Command("sh", append(args, "--memtable-bytes", "20000", "--auth-token", "tok")...)
	cmd.Env = append(os.Environ(), "SIDER_TEST_RUN_MAIN=1")
	log := &logBuffer{ready: make(chan [2]string, 1)}
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	wait := sync.OnceValue(func() int { cmd.Wait(); return cmd.ProcessState.ExitCode() })
	t.Cleanup(func() { cmd.Process.Kill(); wait() })
	server := awaitReady(t, log, wait)
	ask := server.session(t)
	expect(t, ask, "AUTH tok", "OK")
	for _, addr := range []string{server.tcp, server.web} {
		for range 150 {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
		}
	}
	for i := range 200 { // enough for many flushes
		if got := ask("PUT k" + strconv.Itoa(i) + " " + strings.Repeat("x", 2000)); got != "OK" {
			t.Fatalf("write %d: %s\n%s", i, got, log)
		}
	}
	if !strings.Contains(log.String(), "lowered --max-clients") {
		t.Errorf("no warning:\n%s", log)
	}
}

func TestStartupFailures(t *testing.T) {
	dir := t.TempDir()
	server, _ := startInstance(t, dirArgs(dir)...)
	blocked := filepath.Join(dir, "a-file")
	os.WriteFile(blocked, nil, 0o600)
	fresh := func(extra ...string) []string { return append(dirArgs(t.TempDir()), extra...) }

	for _, test := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"directory in use", dirArgs(dir), 1, "in use by another process"},
		{"data dir is a file", fresh("--data-dir", blocked), 1, "cannot open the database in " + blocked},
		{"port taken", fresh("--port", server.tcp), 1, "cannot listen for clients (--port)"},
		{"HTTP port taken", fresh("--http-port", server.web), 1, "cannot listen for HTTP (--http-port)"},
		{"backup dir in the data dir", fresh("--data-dir", filepath.Join(dir, "x"), "--backup-dir", filepath.Join(dir, "x", "b")), 1, "--backup-dir): "},
		{"bad flag", []string{"--nope"}, 2, "nope"},
		{"bad value", []string{"--sync", "sometimes"}, 2, "not always, interval or never"},
	} {
		var stderr bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		code := run(ctx, test.args, noEnv, io.Discard, &stderr)
		if ctx.Err() != nil {
			t.Errorf("%s: the server started", test.name)
		}
		cancel()
		if code != test.code || !strings.Contains(stderr.String(), test.want) {
			t.Errorf("%s: exit code %d, output %s", test.name, code, &stderr)
		}
	}
}

func TestAdvertisedAddress(t *testing.T) {
	for _, test := range []struct{ given, listener, want string }{
		{"db:1", "10.0.0.5:4000", "db:1"}, {"", "10.0.0.5:4000", "10.0.0.5:4000"}, {"", "[::]:4000", ":4000"}, {"", "0.0.0.0:4000", ":4000"}, {"", "[::1]:4000", "[::1]:4000"},
	} {
		addr, err := net.ResolveTCPAddr("tcp", test.listener)
		if err != nil {
			t.Fatal(err)
		}
		if got := advertisedAddress(test.given, addr); got != test.want {
			t.Errorf("%q on %s: %q, want %q", test.given, test.listener, got, test.want)
		}
	}
}

// process is a server in a process of its own, which can be killed. It keeps its
// port when it is started again.
type process struct {
	t      *testing.T
	args   []string
	env    []string
	server instance
	cmd    *exec.Cmd
	wait   func() int
}

func (p *process) start(extra ...string) {
	p.t.Helper()
	args := append(slices.Clone(p.args), extra...)
	if p.server.tcp != "" {
		args = append(args, "--port", p.server.tcp)
	}
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(append(os.Environ(), "SIDER_TEST_RUN_MAIN=1"), p.env...)
	log := &logBuffer{ready: make(chan [2]string, 1)}
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.cmd, p.wait = cmd, sync.OnceValue(func() int { cmd.Wait(); return cmd.ProcessState.ExitCode() })
	p.t.Cleanup(p.kill)
	p.server = awaitReady(p.t, log, p.wait)
}

func (p *process) kill() {
	p.cmd.Process.Kill()
	p.wait()
}

func (p *process) replication() (st struct {
	Role     string
	Term     int
	Primary  struct{ State, Error string }
	Replicas []struct {
		Name, State string
		Behind      int
	}
}) {
	p.t.Helper()
	resp, err := http.Get("http://" + p.server.web + "/api/replication")
	if err != nil {
		p.t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		p.t.Fatal(err)
	}
	return st
}

func (p *process) role(primary string) {
	p.t.Helper()
	resp, err := http.Post("http://"+p.server.web+"/api/replication/role", "application/json", strings.NewReader(`{"primary": "`+primary+`"}`))
	if err != nil {
		p.t.Fatal(err)
	}
	defer resp.Body.Close()
	if body, _ := io.ReadAll(resp.Body); resp.StatusCode != 200 {
		p.t.Fatalf("change of role: %d %s", resp.StatusCode, body)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(testTimeout); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
	}
}

// Three servers. The primary is killed, a replica takes over, and the old one comes
// back as a replica.
func TestFailover(t *testing.T) {
	start := func(name string, extra ...string) *process {
		p := &process{t: t, args: append(dirArgs(t.TempDir()), "--name", name)}
		p.start(extra...)
		return p
	}
	a := start("a")
	expect(t, a.server.session(t), "PUT k 1", "OK", "PUT before 1", "OK")
	b := start("b", "--replica-of", a.server.tcp)
	c := start("c", "--replica-of", a.server.tcp)
	complete := func(p *process, n int) func() bool {
		return func() bool {
			st, following := p.replication(), 0
			for _, r := range st.Replicas {
				if r.State == "following" && r.Behind == 0 {
					following++
				}
			}
			return st.Role == "primary" && following == n
		}
	}
	eventually(t, "both follow", complete(a, 2))
	expect(t, a.server.session(t), "PUT k 2", "OK")
	eventually(t, "both have it", complete(a, 2))
	expect(t, b.server.session(t), "GET k", "2", "GET before", "1", "PUT k x", "ERR this is a read-only replica; write to its primary")

	a.kill()
	expect(t, c.server.session(t), "GET k", "2")
	b.role("")
	c.role(b.server.tcp)
	expect(t, b.server.session(t), "PUT k 3", "OK")
	eventually(t, "c follows b", complete(b, 1))
	expect(t, c.server.session(t), "GET k", "3")

	// The new primary stays one, though its flags still say otherwise.
	b.kill()
	b.start("--replica-of", a.server.tcp)
	expect(t, b.server.session(t), "PUT k 4", "OK")
	a.start("--replica-of", b.server.tcp)
	eventually(t, "a and c follow b", complete(b, 2))
	expect(t, a.server.session(t), "GET k", "4", "GET before", "1", "PUT k x", "ERR this is a read-only replica; write to its primary")
	if st := b.replication(); st.Term != 2 || len(st.Replicas) != 2 {
		t.Errorf("%+v", st)
	}

	// Taking part cannot be turned off by accident.
	c.kill()
	var stderr bytes.Buffer
	if code := run(context.Background(), append(c.args, "--replication=false"), noEnv, io.Discard, &stderr); code != 1 || !strings.Contains(stderr.String(), "delete the file REPLICATION") {
		t.Errorf("without replication: exit code %d, output %s", code, &stderr)
	}
}

func TestVersionAndHelp(t *testing.T) {
	var out bytes.Buffer
	if code := run(context.Background(), []string{"--version"}, noEnv, &out, io.Discard); code != 0 || out.String() != "sider "+version+"\n" {
		t.Errorf("--version: %d %q", code, &out)
	}
	var help bytes.Buffer
	if code := run(context.Background(), []string{"-h"}, noEnv, io.Discard, &help); code != 0 || !strings.Contains(help.String(), "-auth-token-file") {
		t.Errorf("-h: %d %s", code, &help)
	}
}

func TestExposureWarning(t *testing.T) {
	for _, test := range []struct {
		ip, token string
		warn      bool
	}{
		{"127.0.0.1", "", false}, {"::1", "", false}, {"::", "", true}, {"0.0.0.0", "", true}, {"10.0.0.5", "", true}, {"::", "tok", false},
	} {
		var log bytes.Buffer
		addr := &net.TCPAddr{IP: net.ParseIP(test.ip), Port: 4000}
		warnIfExposed(slog.New(slog.NewTextHandler(&log, nil)), config{authToken: test.token}, "TCP", addr)
		if got := strings.Contains(log.String(), "WITHOUT AUTHENTICATION"); got != test.warn {
			t.Errorf("%s with token %q: warned = %v", test.ip, test.token, got)
		}
	}
}

func TestParseConfigDefaults(t *testing.T) {
	c, err := parseConfig(nil, noEnv, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	want := config{
		port: "127.0.0.1:4000", httpPort: "127.0.0.1:4001", dataDir: "data", walFile: "sider.wal", name: "sider-primary",
		memtableBytes: 8 << 20, cacheBytes: 32 << 20, sync: "always", syncMode: engine.SyncAlways, syncInterval: 100 * time.Millisecond,
		maxClients: 10000, logFormat: "text", replication: true, replicaLogBytes: 256 << 20,
	}
	if !reflect.DeepEqual(c, want) {
		t.Errorf("got  %+v\nwant %+v", c, want)
	}
}

func TestListenAddress(t *testing.T) {
	for in, want := range map[string]string{
		"4000": "127.0.0.1:4000", ":4000": ":4000", "0.0.0.0:4000": "0.0.0.0:4000", "db.internal:4000": "db.internal:4000",
		"[::1]:4000": "[::1]:4000", "": "",
	} {
		if got, err := listenAddress(in); err != nil || got != want {
			t.Errorf("%q: got %q, %v, want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"abc", ":http", "70000", ":-1", "tcp://10.0.0.1:4000", "::1", "host:"} {
		if got, err := listenAddress(in); err == nil {
			t.Errorf("%q accepted as %q", in, got)
		}
	}
}

func TestFlagsAndEnvironment(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	os.WriteFile(tokenFile, []byte(" from-file \n"), 0o600)
	emptyFile := filepath.Join(t.TempDir(), "empty")
	os.WriteFile(emptyFile, []byte("\n"), 0o600)

	for _, test := range []struct {
		name  string
		args  []string
		env   map[string]string
		check func(c config) bool
		err   string
	}{
		{name: "supervisor's flags", args: []string{"--port", ":4100", "--http-port", ":5100", "--data-dir", "/d/data", "--wal-file", "/d/sider.wal", "--auth-token", "t", "--name", "n", "--memtable-limit", "50"},
			check: func(c config) bool {
				return c.port == ":4100" && c.httpPort == ":5100" && filepath.ToSlash(c.dataDir) == "/d/data" && filepath.ToSlash(c.walFile) == "/d/sider.wal" &&
					c.authToken == "t" && c.name == "n" && c.memtableLimit == 50
			}},
		{name: "HTTP disabled", args: []string{"--http-port", ""}, check: func(c config) bool { return c.httpPort == "" }},
		{name: "HTTP disabled by the environment", env: map[string]string{"SIDER_HTTP_PORT": ""}, check: func(c config) bool { return c.httpPort == "" }},
		{name: "environment", env: map[string]string{"SIDER_PORT": ":7000", "SIDER_MAX_CLIENTS": "5", "SIDER_IDLE_TIMEOUT": "2m", "SIDER_SYNC": "interval", "SIDER_SYNC_INTERVAL": "1s", "SIDER_AUTH_TOKEN": "e", "SIDER_BACKUP_DIR": "/b/", "SIDER_MEMTABLE_BYTES": "1024", "SIDER_LOG_FORMAT": "json", "SIDER_CORS_ORIGINS": "https://a, https://b/"},
			check: func(c config) bool {
				return c.port == ":7000" && c.maxClients == 5 && c.idleTimeout == 2*time.Minute && c.syncMode == engine.SyncInterval &&
					c.syncInterval == time.Second && c.authToken == "e" && filepath.ToSlash(c.backupDir) == "/b" && c.memtableBytes == 1024 && c.logFormat == "json" &&
					reflect.DeepEqual(splitList(c.corsOrigins), []string{"https://a", "https://b"})
			}},
		{name: "flag wins", args: []string{"--port", "1", "--sync=never"}, env: map[string]string{"SIDER_PORT": "2", "SIDER_SYNC": "always"},
			check: func(c config) bool { return c.port == "127.0.0.1:1" && c.syncMode == engine.SyncNever }},
		{name: "token file", args: []string{"--auth-token-file", tokenFile}, check: func(c config) bool { return c.authToken == "from-file" }},
		{name: "token file flag beats token variable", args: []string{"--auth-token-file", tokenFile}, env: map[string]string{"SIDER_AUTH_TOKEN": "e"},
			check: func(c config) bool { return c.authToken == "from-file" }},
		{name: "token flag beats file variable", args: []string{"--auth-token", "f"}, env: map[string]string{"SIDER_AUTH_TOKEN_FILE": tokenFile},
			check: func(c config) bool { return c.authToken == "f" }},
		{name: "two tokens", args: []string{"--auth-token", "a", "--auth-token-file", tokenFile}, err: "both set"},
		{name: "empty token file", args: []string{"--auth-token-file", emptyFile}, err: "is empty"},
		{name: "missing token file", args: []string{"--auth-token-file", emptyFile + "x"}, err: "auth-token-file"},
		{name: "token with a space", args: []string{"--auth-token", "a b"}, err: "must not contain spaces"},
		{name: "bad variable", env: map[string]string{"SIDER_MAX_CLIENTS": "many"}, err: "SIDER_MAX_CLIENTS"},
		{name: "certificate without key", args: []string{"--tls-cert", "x"}, err: "set together"},
		{name: "missing certificate", args: []string{"--tls-cert", "/none/c", "--tls-key", "/none/k"}, err: "TLS certificate"},
		{name: "replica", args: []string{"--replica-of", "db1.internal:4000", "--advertise", "[::1]:4000", "--primary-tls"}, env: map[string]string{"SIDER_REPLICA_LOG_BYTES": "5"},
			check: func(c config) bool {
				return c.replicaOf == "db1.internal:4000" && c.advertise == "[::1]:4000" && c.primaryCfg != nil && c.primaryCfg.RootCAs == nil && c.replicaLogBytes == 5
			}},
		{name: "replica of a port", args: []string{"--replica-of", ":4000"}, err: "replica-of"},
		{name: "replica of a name", args: []string{"--replica-of", "db1"}, err: "replica-of"},
		{name: "replica without replication", args: []string{"--replica-of", "a:1", "--replication=false"}, err: "turned off"},
		{name: "bad address to advertise", args: []string{"--advertise", "a:b"}, err: "advertise"},
		{name: "missing CA", args: []string{"--primary-tls-ca", emptyFile + "x"}, err: "primary-tls-ca"},
		{name: "empty CA", args: []string{"--primary-tls-ca", emptyFile}, err: "no certificate"},
		{name: "no log to keep", args: []string{"--replica-log-bytes", "0"}, err: "replica-log-bytes"},
		{name: "no port", args: []string{"--port", ""}, err: "port"},
		{name: "negative limit", args: []string{"--memtable-limit", "-1"}, err: "negative"},
		{name: "stray argument", args: []string{"serve"}, err: "unexpected argument"},
	} {
		c, err := parseConfig(test.args, envMap(test.env), io.Discard)
		switch {
		case test.err != "":
			if err == nil || !strings.Contains(err.Error(), test.err) {
				t.Errorf("%s: got error %v, want %q", test.name, err, test.err)
			}
		case err != nil:
			t.Errorf("%s: %v", test.name, err)
		case !test.check(c):
			t.Errorf("%s: got %+v", test.name, c)
		}
	}
	if _, err := parseConfig([]string{"-h"}, noEnv, io.Discard); err != flag.ErrHelp {
		t.Errorf("-h: %v", err)
	}
}
