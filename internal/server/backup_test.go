package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/vfs"
)

func openBackups(t *testing.T) *BackupDir {
	t.Helper()
	root := t.TempDir()
	data := filepath.Join(root, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	b, err := OpenBackupDir(filepath.Join(root, "backups"), data, filepath.Join(root, "sider.wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// list returns everything in the directory except the lock.
func (b *BackupDir) list(t *testing.T) string {
	t.Helper()
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if e.Name() != backupLock {
			names = append(names, e.Name())
		}
	}
	return strings.Join(names, " ")
}

// Each backup must hold every write acknowledged before it was asked for, and be
// a point in time: a writer's keys are there up to some number and none after it.
func TestBackupUnderConcurrentWrites(t *testing.T) {
	db, err := engine.Open(engine.Options{Dir: t.TempDir(), MemtableEntries: 200, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := openBackups(t)
	ts := startServer(t, db, Config{Backups: b})

	const writers = 8
	var acked [writers]atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range writers {
		c := dial(t, ts.tcp)
		c.SetDeadline(time.Now().Add(time.Minute))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int64(1); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if got := c.do("SET", fmt.Sprintf("w%d:%08d", w, i), fmt.Sprint("value ", i)); got != "+OK" {
					t.Errorf("write: %s", got)
					return
				}
				acked[w].Store(i)
			}
		}()
	}
	defer wg.Wait()
	defer sync.OnceFunc(func() { close(stop) })()

	control := dial(t, ts.tcp)
	control.SetDeadline(time.Now().Add(time.Minute))
	var before [5][writers]int64
	for n := range before {
		start := acked[0].Load()
		eventually(t, "there are new writes", func() bool { return acked[0].Load() >= start+50 || t.Failed() })
		for w := range writers {
			before[n][w] = acked[w].Load()
		}
		name := fmt.Sprint("b", n)
		if got := control.do("BACKUP", name); got != fmt.Sprintf("%q", name) {
			t.Fatalf("BACKUP: %s", got)
		}
		if n == 2 {
			control.do("COMPACT") // deletes tables that are in the backups
		}
	}

	for n := range before {
		copied, err := engine.Open(engine.Options{
			Dir: filepath.Join(b.dir, fmt.Sprint("b", n)), WALPath: filepath.Join(t.TempDir(), "restored.wal"), Logger: quietLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		for w := range writers {
			entries, _, err := copied.Scan(engine.ScanOptions{Prefix: fmt.Sprintf("w%d:", w)})
			if err != nil || int64(len(entries)) < before[n][w] {
				t.Fatalf("backup %d has %d writes of writer %d, %v; %d were acknowledged before it", n, len(entries), w, err, before[n][w])
			}
			for i, e := range entries {
				if e.Key != fmt.Sprintf("w%d:%08d", w, i+1) || string(e.Value) != fmt.Sprint("value ", i+1) {
					t.Fatalf("backup %d: write %d of writer %d is %s = %q", n, i+1, w, e.Key, e.Value)
				}
			}
		}
		if err := copied.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, body, _ := ts.request(t, "GET", "/metrics", ""); !strings.Contains(body, "\nsider_backup_failures_total 0\n") {
		t.Error("no failure count in the metrics")
	}
	if age := time.Now().Unix() - b.lastSuccess.Load(); age < 0 || age > 60 {
		t.Errorf("last backup was %d seconds ago", age)
	}
}

func TestBackupNames(t *testing.T) {
	b := openBackups(t)
	ts := startServer(t, newFakeStore(), Config{Backups: b})
	c := dial(t, ts.tcp)
	post := func(name string) (int, string) {
		body, _ := json.Marshal(map[string]string{"name": name})
		status, reply, _ := ts.request(t, "POST", "/api/backup", string(body))
		return status, reply
	}
	for _, name := range []string{
		"", ".", "..", ".hidden", partialPrefix + "x", "a/b", "../a", "/a", `a\b`, "a b", "a\nb", "a\x00", "a:b", "é", "\xff", "*",
		strings.Repeat("a", maxBackupName+1),
	} {
		if got := c.do("BACKUP", name); !strings.HasPrefix(got, "-ERR invalid backup name") {
			t.Errorf("BACKUP %q: %s", name, got)
		}
		if status, reply := post(name); status != 400 || !strings.Contains(reply, "invalid backup name") {
			t.Errorf("POST %q: %d %s", name, status, reply)
		}
	}
	if got := b.list(t); got != "" {
		t.Fatalf("refused names left %s", got)
	}

	long := strings.Repeat("a", maxBackupName)
	for _, name := range []string{"a", "A.b-c_9", "2026..", "-x", long} {
		if got := c.do("BACKUP", name); got != fmt.Sprintf("%q", name) {
			t.Errorf("BACKUP %q: %s", name, got)
		}
		if got := c.do("BACKUP", name); got != "-ERR "+errBackupExists.Error() {
			t.Errorf("second BACKUP %q: %s", name, got)
		}
		if status, _ := post(name); status != 409 {
			t.Errorf("POST of the existing %q: %d", name, status)
		}
	}
	if got := c.do("BACKUP", "x", "y"); !strings.HasPrefix(got, "-ERR wrong number of arguments") {
		t.Errorf("two names: %s", got)
	}

	// Default names, from both protocols.
	pattern := regexp.MustCompile(`^"\d{8}T\d{6}Z-[0-9a-f]{8}"$`)
	seen := map[string]bool{}
	for range 5 {
		seen[c.do("backup")] = true
	}
	for _, body := range []string{"", "{}"} {
		status, reply, _ := ts.request(t, "POST", "/api/backup", body)
		var out struct{ Name string }
		if err := json.Unmarshal([]byte(reply), &out); status != 200 || err != nil {
			t.Fatalf("POST %q: %d %s", body, status, reply)
		}
		seen[fmt.Sprintf("%q", out.Name)] = true
	}
	for name := range seen {
		if _, err := os.Stat(filepath.Join(b.dir, strings.Trim(name, `"`))); err != nil || !pattern.MatchString(name) {
			t.Errorf("default name %s: %v", name, err)
		}
	}
	if len(seen) != 7 {
		t.Errorf("%d different default names, want 7", len(seen))
	}
	if n := b.failures.Load(); n != 0 {
		t.Errorf("refused requests counted as %d failures", n)
	}
	for body, want := range map[string]int{"{": 400, `{"name":1}`: 400, `{"name":"` + strings.Repeat("a", 5000) + `"}`: 400} {
		if status, reply, _ := ts.request(t, "POST", "/api/backup", body); status != want {
			t.Errorf("POST %.20q: %d %s", body, status, reply)
		}
	}
	if status, _, _ := ts.request(t, "GET", "/api/backup", ""); status != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", status)
	}
}

func TestBackupNeedsAccessAndADirectory(t *testing.T) {
	b := openBackups(t)
	ts := startServer(t, newFakeStore(), Config{Backups: b, AuthToken: "tok"})
	c := dial(t, ts.tcp)
	if got := c.do("BACKUP", "x"); !strings.HasPrefix(got, "-NOAUTH") {
		t.Errorf("without a token: %s", got)
	}
	for _, header := range [][]string{nil, {"Authorization", "Bearer nope"}} {
		if status, _, _ := ts.request(t, "POST", "/api/backup", "", header...); status != 401 {
			t.Errorf("POST with %q: %d", header, status)
		}
	}
	auth := []string{"Authorization", "Bearer tok"}
	// Not a line command, even with the token.
	if _, body, _ := ts.request(t, "POST", "/api/exec", `{"command":"BACKUP x"}`, auth...); !strings.Contains(body, "ERR Unknown Command") {
		t.Errorf("/api/exec: %s", body)
	}
	if got := b.list(t); got != "" {
		t.Fatalf("a backup was made: %s", got)
	}
	c.do("AUTH", "tok")
	if got := c.do("BACKUP", "x"); got != `"x"` {
		t.Errorf("with the token: %s", got)
	}
	if status, body, _ := ts.request(t, "POST", "/api/backup", `{"name":"y"}`, auth...); status != 200 || body != "{\"name\":\"y\"}\n" {
		t.Errorf("POST with the token: %d %s", status, body)
	}

	off := startServer(t, newFakeStore(), Config{})
	if got := dial(t, off.tcp).do("BACKUP"); got != "-ERR "+errBackupsOff.Error() {
		t.Errorf("without a directory: %s", got)
	}
	if status, body, _ := off.request(t, "POST", "/api/backup", ""); status != 404 || !strings.Contains(body, "--backup-dir") {
		t.Errorf("POST without a directory: %d %s", status, body)
	}
	if status, _, _ := off.request(t, "POST", "/api/backup", "", "Origin", "https://evil.example"); status != 403 {
		t.Errorf("POST from another site: %d", status)
	}
}

// Whatever goes wrong, nothing is left and the same name can be used again.
func TestFailedBackupLeavesNothing(t *testing.T) {
	var log bytes.Buffer
	store := newFakeStore()
	b := openBackups(t)
	disk := vfs.NewFaultFS(b.fs)
	b.fs = disk
	ts := startServer(t, store, Config{Backups: b, Logger: slog.New(slog.NewTextHandler(&log, nil))})
	c := dial(t, ts.tcp)
	fail := func(what, want string) {
		t.Helper()
		if got := c.do("BACKUP", "x"); got != want {
			t.Errorf("%s: %s", what, got)
		}
		if got := b.list(t); got != "" {
			t.Errorf("%s left %s", what, got)
		}
	}
	failed := "-ERR " + errBackupFailed.Error()

	store.hook(func(string) error { return errors.New("no space on /secret/path") })
	fail("a failed checkpoint", failed)
	if status, body, _ := ts.request(t, "POST", "/api/backup", ""); status != 500 || strings.Contains(body, "secret") {
		t.Errorf("POST: %d %s", status, body)
	}
	store.hook(func(string) error { return engine.ErrReadOnly })
	fail("a read-only engine", "-ERR "+strings.TrimPrefix(engine.ErrReadOnly.Error(), "sider: "))
	store.hook(func(string) error { panic("bug") })
	if got := dial(t, ts.tcp).do("BACKUP", "x"); got != "-ERR internal error" {
		t.Errorf("panic: %s", got)
	}
	store.hook(nil)
	for _, rule := range []vfs.FaultRule{{Op: vfs.OpRename, Nth: 1}, {Op: vfs.OpSyncDir}} {
		fault := disk.Add(rule)
		fail("a failed "+string(rule.Op), failed)
		fault.Disable()
	}

	if n := b.lastSuccess.Load(); n != 0 {
		t.Errorf("last success is %d", n)
	}
	if _, body, _ := ts.request(t, "GET", "/metrics", ""); !strings.Contains(body, "\nsider_backup_failures_total 5\n") ||
		!strings.Contains(body, "\nsider_backup_last_success_timestamp_seconds 0\n") {
		t.Errorf("metrics: %s", regexp.MustCompile(`(?m)^sider_backup.*$`).FindAllString(body, -1))
	}
	if got := c.do("BACKUP", "x"); got != `"x"` || b.list(t) != "x" {
		t.Errorf("after the faults: %s, directory holds %s", got, b.list(t))
	}
	ts.Shutdown(context.Background())
	if !strings.Contains(log.String(), "/secret/path") {
		t.Error("the cause is not in the log")
	}
}

func TestBackupRunsAloneAndInTheBackground(t *testing.T) {
	store := newFakeStore()
	b := openBackups(t)
	ts := startServer(t, store, Config{Backups: b})
	entered, release := make(chan struct{}, 1), make(chan struct{})
	store.hook(func(op string) error {
		if op == "checkpoint" {
			entered <- struct{}{}
			<-release
		}
		return nil
	})

	// The client gives up; the backup does not.
	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", "http://"+ts.web+"/api/backup", strings.NewReader(`{"name":"first"}`))
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-entered
	c := dial(t, ts.tcp)
	if got := c.do("SET", "k", "v") + c.do("GET", "k"); got != `+OK"v"` {
		t.Errorf("another connection during a backup: %s", got)
	}
	if got := c.do("BACKUP", "second"); got != "-ERR "+errBackupRunning.Error() {
		t.Errorf("second backup: %s", got)
	}
	if status, _, _ := ts.request(t, "POST", "/api/backup", ""); status != 409 {
		t.Errorf("second POST: %d", status)
	}
	if got := b.list(t); got != partialPrefix+"first" {
		t.Errorf("an unfinished backup shows as %s", got)
	}
	cancel()
	<-gone
	close(release)
	eventually(t, "the first backup is complete", func() bool { return b.list(t) == "first" })
}

func TestShutdownStopsABackup(t *testing.T) {
	store := newFakeStore()
	b := openBackups(t)
	ts := startServer(t, store, Config{Backups: b})
	entered := make(chan struct{})
	store.hook(func(string) error { close(entered); <-ts.ctx.Done(); return nil })
	c := dial(t, ts.tcp)
	c.write(encode("BACKUP", "x"))
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if err := ts.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if got := c.reply(); got != "-ERR "+errShuttingDown.Error() {
		t.Errorf("reply: %s", got)
	}
	if got := b.list(t); got != "" || b.failures.Load() != 0 {
		t.Errorf("left %q and %d failures", got, b.failures.Load())
	}
}

func TestOpenBackupDir(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := func(p string) string { return filepath.Join(root, filepath.FromSlash(p)) }
	for _, d := range []string{"db/data/sub", "log", "backups/good", "backups/" + partialPrefix + "old"} {
		if err := os.MkdirAll(path(d), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"backups/good/1.sst", "backups/notes", "backups/" + partialPrefix + "old/1.sst"} {
		if err := os.WriteFile(path(f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	bad := []string{"db/data", "db/data/sub", "db/data/new/deep", "db/data/../data/x", "db", "", "log", "backups/notes", "backups/notes/x"}
	if os.Symlink(path("db/data"), path("link")) == nil {
		bad = append(bad, "link", "link/new")
	}
	for _, dir := range bad {
		if b, err := OpenBackupDir(path(dir), path("db/data"), path("log/sider.wal")); err == nil {
			t.Errorf("%q accepted", dir)
			b.Close()
		}
	}
	if _, err := os.Stat(path("db/data/new")); err == nil {
		t.Error("a refused directory was created")
	}

	// What a crash left goes; everything else stays.
	b, err := OpenBackupDir(path("backups"), path("db/data"), path("log/sider.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if got := b.list(t); got != "good notes" {
		t.Errorf("directory holds %s", got)
	}
	if _, err := OpenBackupDir(path("backups"), path("db/data"), path("log/sider.wal")); err == nil || !strings.Contains(err.Error(), "in use by another server") {
		t.Errorf("second server: %v", err)
	}
	b.Close()
	b, err = OpenBackupDir(path("db/backups/deep"), path("db/data"), path("log/sider.wal"))
	if err != nil {
		t.Fatalf("next to the data: %v", err)
	}
	b.Close()
}
