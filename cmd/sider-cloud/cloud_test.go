package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/testport"
)

const testAdminToken = "test-admin-token"

type fixture struct {
	t       *testing.T
	cfg     config
	timeout time.Duration // the API server's read and write timeout
	events  string
	sup     *Supervisor
	srv     *httptest.Server
}

// newFixture prepares a configuration that runs fake children in mode.
func newFixture(t *testing.T, mode string) *fixture {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	logs := &logBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("supervisor log:\n%s", logs)
		}
	})
	f := &fixture{t: t, timeout: 20 * time.Second, events: filepath.Join(dir, "events.log")}
	t.Setenv(fakeEnv, "1")
	t.Setenv(fakeModeEnv, mode)
	t.Setenv(fakeLogEnv, f.events)
	t.Setenv("GORACE", "atexit_sleep_ms=0") // otherwise a child takes 1 s to exit
	t.Setenv(adminTokenEnv, testAdminToken)
	f.cfg = config{
		registryPath: filepath.Join(dir, "registry.json"),
		dataDir:      filepath.Join(dir, "dbs"),
		siderBin:     self,
		publicHost:   "db.example",
		tcpBind:      "127.0.0.1",
		startTCPPort: testport.Free(t), startHTTPPort: testport.Free(t),
		startTimeout: 10 * time.Second,
		stopTimeout:  10 * time.Second,
		minBackoff:   20 * time.Millisecond,
		maxBackoff:   100 * time.Millisecond,
		stableAfter:  time.Minute,
		log:          slog.New(slog.NewTextHandler(logs, nil)),
	}
	return f
}

// logBuffer holds the supervisor's log, to be shown if the test fails.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (f *fixture) start() *fixture {
	f.t.Helper()
	sup, err := newSupervisor(f.cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	f.sup = sup
	f.srv = httptest.NewUnstartedServer(newAPI(sup, testAdminToken, f.cfg.log))
	f.srv.Config.ReadTimeout = f.timeout
	f.srv.Config.WriteTimeout = f.timeout
	f.srv.Start()
	f.t.Cleanup(func() {
		sup.Close()
		f.srv.Close()
	})
	return f
}

// call makes a request as owner, or as the unrestricted admin if owner is "".
func (f *fixture) call(method, path, owner, body string) (int, string) {
	f.t.Helper()
	req, err := http.NewRequest(method, f.srv.URL+path, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	if owner != "" {
		req.Header.Set("X-Sider-Owner", owner)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return resp.StatusCode, string(data)
}

func (f *fixture) create(name, owner string) Database {
	f.t.Helper()
	status, body := f.call("POST", "/api/databases", owner, fmt.Sprintf(`{"name":%q}`, name))
	if status != http.StatusCreated {
		f.t.Fatalf("create: %d %s", status, body)
	}
	var db Database
	if err := json.Unmarshal([]byte(body), &db); err != nil {
		f.t.Fatal(err)
	}
	return db
}

func (f *fixture) countEvents(prefix string) int {
	n := 0
	for _, line := range readLines(f.t, f.events) {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}
	return n
}

func (f *fixture) dbDir(id string) string { return filepath.Join(f.cfg.dataDir, id) }

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting until %s", what)
}

func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func TestEverythingButHealthNeedsTheAdminToken(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("secret-db", "")
	requests := [][2]string{
		{"GET", "/api/databases"}, {"POST", "/api/databases"},
		{"GET", "/api/databases/" + db.ID}, {"DELETE", "/api/databases/" + db.ID},
		{"GET", "/api/databases/" + db.ID + "/stats"}, {"GET", "/api/databases/" + db.ID + "/keys"},
		{"GET", "/api/databases/" + db.ID + "/events"}, {"POST", "/api/databases/" + db.ID + "/exec"},
		{"POST", "/api/databases/" + db.ID + "/token"},
		{"OPTIONS", "/api/databases"}, {"GET", "/"}, {"GET", "/unknown"},
	}
	for _, auth := range []string{"", "Bearer", "Bearer ", "Bearer wrong", "Bearer " + testAdminToken + "x",
		"Basic " + testAdminToken, testAdminToken, "Bearer " + db.Token} {
		for _, rq := range requests {
			req, _ := http.NewRequest(rq[0], f.srv.URL+rq[1], nil)
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized || strings.Contains(string(body), db.Token) {
				t.Errorf("%s %s with %q: got %d %s", rq[0], rq[1], auth, resp.StatusCode, body)
			}
		}
	}
	if _, err := f.sup.Get(db.ID, scope{}); err != nil {
		t.Errorf("an unauthenticated request removed the database: %v", err)
	}

	resp, err := http.Get(f.srv.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if got := strings.TrimSpace(string(body)); resp.StatusCode != 200 || got != `{"status":"ok"}` {
		t.Errorf("health: got %d %s", resp.StatusCode, got)
	}
}

func TestOwnersSeeOnlyTheirDatabases(t *testing.T) {
	f := newFixture(t, "").start()
	alice, bob, nobody := f.create("a", "alice"), f.create("b", "bob"), f.create("n", "")
	if alice.Owner != "alice" || nobody.Owner != "" {
		t.Fatalf("owners not recorded: %+v %+v", alice, nobody)
	}

	list := func(owner string) string {
		status, body := f.call("GET", "/api/databases", owner, "")
		if status != 200 {
			t.Fatalf("list: %d %s", status, body)
		}
		return body
	}
	for _, tc := range []struct {
		owner string
		want  []Database
		not   []Database
	}{
		{"alice", []Database{alice}, []Database{bob, nobody}},
		{"carol", nil, []Database{alice, bob, nobody}},
		{"", []Database{alice, bob, nobody}, nil},
	} {
		body := list(tc.owner)
		for _, db := range tc.want {
			if !strings.Contains(body, db.ID) {
				t.Errorf("owner %q cannot see %s", tc.owner, db.Name)
			}
		}
		for _, db := range tc.not {
			if strings.Contains(body, db.ID) {
				t.Errorf("owner %q can see %s", tc.owner, db.Name)
			}
		}
	}

	for _, target := range []Database{bob, nobody} {
		for _, rq := range [][2]string{{"GET", ""}, {"DELETE", ""}, {"GET", "/stats"}, {"GET", "/keys"}, {"GET", "/events"}, {"POST", "/exec"}, {"POST", "/token"}} {
			status, body := f.call(rq[0], "/api/databases/"+target.ID+rq[1], "alice", "{}")
			if status != http.StatusNotFound || strings.Contains(body, target.Token) {
				t.Errorf("alice: %s %s%s: got %d %s", rq[0], target.Name, rq[1], status, body)
			}
		}
	}
	if status, _ := f.call("GET", "/api/databases/"+bob.ID, "bob", ""); status != 200 {
		t.Errorf("bob cannot get his own database: %d", status)
	}

	for name, values := range map[string][]string{"empty": {""}, "blank": {" "}, "repeated": {"alice", "bob"}, "control": {"a\tb"}} {
		req, _ := http.NewRequest("GET", f.srv.URL+"/api/databases", nil)
		req.Header.Set("Authorization", "Bearer "+testAdminToken)
		req.Header["X-Sider-Owner"] = values
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s owner header: got %d, want 400", name, resp.StatusCode)
		}
	}
}

func TestOwnerQuota(t *testing.T) {
	f := newFixture(t, "")
	f.cfg.maxPerOwner = 2
	f.start()

	var wg sync.WaitGroup
	statuses := make([]int, 5)
	for i := range statuses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			statuses[i], _ = f.call("POST", "/api/databases", "alice", "{}")
		}()
	}
	wg.Wait()
	count := map[int]int{}
	for _, status := range statuses {
		count[status]++
	}
	if count[http.StatusCreated] != 2 || count[http.StatusConflict] != 3 {
		t.Errorf("concurrent creates with a quota of 2: %v", statuses)
	}
	f.create("other", "bob")
}

func TestCreateRejectsBadInput(t *testing.T) {
	f := newFixture(t, "").start()
	for _, tc := range []struct {
		body string
		want int
	}{
		{`{"name":"-flag"}`, 400}, {`{"name":"a b"}`, 400}, {`{"name":"a\nb"}`, 400}, {`{"name":"../x"}`, 400},
		{`{"name":"` + strings.Repeat("a", 64) + `"}`, 400}, {`{"name":"ok","region":"a/b"}`, 400},
		{`{"name":`, 400}, {`[]`, 400},
		{`{"name":"` + strings.Repeat("a", maxCreateBody) + `"}`, 413},
	} {
		if status, body := f.call("POST", "/api/databases", "", tc.body); status != tc.want {
			t.Errorf("%.40s: got %d %s, want %d", tc.body, status, body, tc.want)
		}
	}
	if n := f.countEvents("start"); n != 0 {
		t.Errorf("rejected requests started %d processes", n)
	}
}

func TestChildCommandLine(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("my-db", "")
	lines := readLines(t, f.events)
	if len(lines) != 1 {
		t.Fatalf("events: %q", lines)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(strings.SplitN(lines[0], " ", 3)[2]), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"port":          fmt.Sprintf("127.0.0.1:%d", db.TCPPort),
		"http_port":     fmt.Sprintf("127.0.0.1:%d", db.HTTPPort),
		"wal":           filepath.Join(f.dbDir(db.ID), "sider.wal"),
		"name":          "my-db",
		"token":         db.Token,
		"token_in_argv": false,
		"admin_in_env":  false,
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("%s: got %v, want %v", key, got[key], value)
		}
	}
	if want := fmt.Sprintf("sider://default:%s@db.example:%d", db.Token, db.TCPPort); db.ConnectionURI != want {
		t.Errorf("connection_uri: got %s, want %s", db.ConnectionURI, want)
	}
}

func TestRotateToken(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("db", "alice")
	stats := "http://" + fmt.Sprintf("127.0.0.1:%d", db.HTTPPort) + "/api/stats"
	try := func(token string) int {
		req, _ := http.NewRequest("GET", stats, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := try(db.Token); got != 200 {
		t.Fatalf("before: %d", got)
	}
	status, body := f.call("POST", "/api/databases/"+db.ID+"/token", "alice", "")
	var rotated Database
	if err := json.Unmarshal([]byte(body), &rotated); err != nil || status != 200 {
		t.Fatalf("%d %s", status, body)
	}
	if rotated.ID != db.ID || rotated.Token == db.Token || !strings.HasPrefix(rotated.Token, "sdr_live_") ||
		!strings.Contains(rotated.ConnectionURI, rotated.Token) {
		t.Fatalf("%s", body)
	}
	if n := f.countEvents("stop " + db.ID); n != 1 {
		t.Errorf("answered before the process with the old token had stopped (%d)", n)
	}
	eventually(t, "the new token works", func() bool { return try(rotated.Token) == 200 })
	if got := try(db.Token); got != http.StatusUnauthorized {
		t.Errorf("old token: %d", got)
	}
	eventually(t, "the supervisor uses the new token", func() bool {
		status, _ := f.call("GET", "/api/databases/"+db.ID+"/stats", "alice", "")
		return status == 200
	})

	// It is kept across a restart of the supervisor.
	records, err := loadRegistry(f.cfg.registryPath)
	if err != nil || records[db.ID].Token != rotated.Token {
		t.Errorf("registry: %+v, %v", records, err)
	}
	if status, _ := f.call("POST", "/api/databases/sdr-db-00000000/token", "", ""); status != http.StatusNotFound {
		t.Errorf("unknown database: %d", status)
	}
}

// A database that does not start can get a new token too, and tries it at once.
func TestRotateTokenOfAFailingDatabase(t *testing.T) {
	f := newFixture(t, "")
	f.cfg.minBackoff, f.cfg.maxBackoff = time.Hour, time.Hour
	f.start()
	db := f.create("db", "")
	f.call("POST", "/api/databases/"+db.ID+"/exec", "", `{"command":"CRASH"}`)
	eventually(t, "it is down", func() bool {
		got, _ := f.sup.Get(db.ID, scope{})
		return got.Status == statusRestarting
	})
	if status, body := f.call("POST", "/api/databases/"+db.ID+"/token", "", ""); status != 200 {
		t.Fatalf("%d %s", status, body)
	}
	eventually(t, "it runs", func() bool {
		got, _ := f.sup.Get(db.ID, scope{})
		return got.Status == statusRunning && got.Token != db.Token
	})
}

// A child can outlive a supervisor that was killed. It still accepts the old
// token, so rotating must not report success.
func TestRotateTokenReportsAnOldProcess(t *testing.T) {
	f := newFixture(t, "")
	f.cfg.minBackoff, f.cfg.maxBackoff = time.Hour, time.Hour
	f.start()
	db := f.create("db", "")
	f.call("POST", "/api/databases/"+db.ID+"/exec", "", `{"command":"CRASH"}`)
	eventually(t, "it is down", func() bool {
		got, _ := f.sup.Get(db.ID, scope{})
		return got.Status == statusRestarting
	})
	old, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", db.HTTPPort))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	status, body := f.call("POST", "/api/databases/"+db.ID+"/token", "", "")
	if status != http.StatusConflict || !strings.Contains(body, "still serves") {
		t.Fatalf("got %d %s", status, body)
	}
	saved, _ := f.sup.Get(db.ID, scope{})
	if saved.Token == db.Token {
		t.Error("the new token was not saved")
	}
	old.Close()
	eventually(t, "rotating works once that process is gone", func() bool {
		status, _ := f.call("POST", "/api/databases/"+db.ID+"/token", "", "")
		return status == 200
	})
}

func TestCreateFailsWhenTheChildDoesNotStart(t *testing.T) {
	for _, mode := range []string{"exit", "hang"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t, mode)
			if mode == "hang" {
				f.cfg.startTimeout = 300 * time.Millisecond
			}
			f.start()
			if status, body := f.call("POST", "/api/databases", "", "{}"); status != http.StatusInternalServerError {
				t.Fatalf("got %d %s", status, body)
			}
			if list := f.sup.List(scope{}); len(list) != 0 {
				t.Errorf("the failed database is still listed: %+v", list)
			}
			if records, err := loadRegistry(f.cfg.registryPath); err != nil || len(records) != 0 {
				t.Errorf("registry: %v %v", records, err)
			}
			if entries, err := os.ReadDir(f.cfg.dataDir); err != nil || len(entries) != 0 {
				t.Errorf("left-over files: %v %v", entries, err)
			}
			starts := f.countEvents("start")
			time.Sleep(5 * f.cfg.maxBackoff)
			if n := f.countEvents("start"); n != starts {
				t.Error("the failed database is still being restarted")
			}
		})
	}
}

func TestCrashedChildIsRestarted(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("crashy", "")
	for want := 2; want <= 3; want++ {
		if status, _ := f.call("POST", "/api/databases/"+db.ID+"/exec", "", `"CRASH"`); status != http.StatusBadGateway {
			t.Errorf("exec on a crashing child: got %d, want 502", status)
		}
		eventually(t, "the child runs again", func() bool {
			got, err := f.sup.Get(db.ID, scope{})
			return err == nil && got.Status == statusRunning && f.countEvents("start "+db.ID) == want
		})
	}
	if status, body := f.call("GET", "/api/databases/"+db.ID+"/stats", "", ""); status != 200 {
		t.Errorf("stats after restart: %d %s", status, body)
	}
}

func TestRestartsBackOff(t *testing.T) {
	f := newFixture(t, "")
	f.cfg.minBackoff, f.cfg.maxBackoff = 150*time.Millisecond, 600*time.Millisecond
	f.start()
	db := f.create("loop", "")
	t.Setenv(fakeModeEnv, "exit")
	crashed := time.Now()
	f.call("POST", "/api/databases/"+db.ID+"/exec", "", `"CRASH"`)
	eventually(t, "the failure is reported", func() bool {
		got, _ := f.sup.Get(db.ID, scope{})
		return got.Status == statusRestarting && strings.Contains(got.LastError, "exit status 3")
	})
	if status, _ := f.call("GET", "/api/databases/"+db.ID+"/stats", "", ""); status != http.StatusServiceUnavailable {
		t.Errorf("stats while down: got %d, want 503", status)
	}
	// Without growth there would be one restart every 150 ms or so.
	time.Sleep(1800 * time.Millisecond)
	n, limit := f.countEvents("start "+db.ID)-1, 3+int(time.Since(crashed)/f.cfg.maxBackoff)
	if n < 2 || n > limit {
		t.Errorf("%d restarts, want 2 to %d", n, limit)
	}
	// Deleting must not wait for the backoff.
	begin := time.Now()
	if status, body := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != 200 {
		t.Fatalf("delete: %d %s", status, body)
	}
	if took := time.Since(begin); took > 5*time.Second {
		t.Errorf("delete took %v", took)
	}
}

func TestDeleteRemovesDataOnlyAfterTheProcessExits(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no SIGTERM")
	}
	f := newFixture(t, "").start()
	db := f.create("gone", "")
	if status, body := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != 200 {
		t.Fatalf("delete: %d %s", status, body)
	}
	// The child writes this after the 200 ms it takes to stop.
	if n := f.countEvents("stop " + db.ID + " data-present=true"); n != 1 {
		t.Errorf("events: %q", readLines(t, f.events))
	}
	if exists(f.dbDir(db.ID)) {
		t.Error("files were not deleted")
	}
	if records, err := loadRegistry(f.cfg.registryPath); err != nil || len(records) != 0 {
		t.Errorf("registry: %v %v", records, err)
	}
	if status, _ := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != http.StatusNotFound {
		t.Errorf("second delete: got %d, want 404", status)
	}
}

func TestChildThatIgnoresTermIsKilled(t *testing.T) {
	f := newFixture(t, "ignore-term")
	f.cfg.stopTimeout = 300 * time.Millisecond
	f.start()
	db := f.create("stubborn", "")
	begin := time.Now()
	if status, body := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != 200 {
		t.Fatalf("delete: %d %s", status, body)
	}
	if took := time.Since(begin); runtime.GOOS != "windows" && took < f.cfg.stopTimeout {
		t.Errorf("killed after %v, before the deadline", took)
	}
	if listening(fmt.Sprintf("127.0.0.1:%d", db.HTTPPort)) {
		t.Error("the process is still running")
	}
}

func TestDeleteKeepsFilesInUseByAnotherProcess(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("orphaned", "")
	f.sup.Close()
	// Stands in for a child left behind by a killed supervisor.
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", db.HTTPPort))
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != http.StatusInternalServerError {
		t.Errorf("delete: got %d, want 500", status)
	}
	if !exists(f.dbDir(db.ID)) {
		t.Error("deleted files that another process is using")
	}
	ln.Close()
	if status, body := f.call("DELETE", "/api/databases/"+db.ID, "", ""); status != 200 {
		t.Errorf("retry: %d %s", status, body)
	}
	if exists(f.dbDir(db.ID)) {
		t.Error("files were not deleted")
	}
}

func TestSupervisorRestart(t *testing.T) {
	f := newFixture(t, "").start()
	keep, drop := f.create("keep", "alice"), f.create("drop", "")
	f.sup.Close()
	if status, _ := f.call("POST", "/api/databases", "", "{}"); status != http.StatusServiceUnavailable {
		t.Errorf("create while shutting down: got %d, want 503", status)
	}
	for _, db := range []Database{keep, drop} {
		if listening(fmt.Sprintf("127.0.0.1:%d", db.HTTPPort)) {
			t.Errorf("%s is still running after Close", db.Name)
		}
		if runtime.GOOS != "windows" && f.countEvents("stop "+db.ID) != 1 {
			t.Errorf("%s was not stopped gracefully", db.Name)
		}
	}

	// As if the old supervisor had crashed while deleting "drop".
	records, err := loadRegistry(f.cfg.registryPath)
	if err != nil {
		t.Fatal(err)
	}
	rec := records[drop.ID]
	rec.Deleting = true
	records[drop.ID] = rec
	if err := saveRegistry(f.cfg.registryPath, records); err != nil {
		t.Fatal(err)
	}

	f.start()
	eventually(t, "the kept database runs", func() bool {
		db, err := f.sup.Get(keep.ID, scope{limited: true, owner: "alice"})
		return err == nil && db.Status == statusRunning
	})
	eventually(t, "the interrupted deletion finishes", func() bool {
		_, err := f.sup.Get(drop.ID, scope{})
		return err == errNotFound
	})
	if f.countEvents("start "+drop.ID) != 1 || exists(f.dbDir(drop.ID)) {
		t.Error("the deleted database came back")
	}
	if db, _ := f.sup.Get(keep.ID, scope{}); db.Token != keep.Token || db.TCPPort != keep.TCPPort {
		t.Errorf("identity changed across a restart: %+v, was %+v", db, keep)
	}
}

func TestProxy(t *testing.T) {
	f := newFixture(t, "").start()
	db := f.create("proxied", "alice")
	base := "/api/databases/" + db.ID

	status, body := f.call("GET", base+"/stats", "alice", "")
	if status != 200 || !strings.Contains(body, `"name":"proxied"`) {
		t.Errorf("stats: %d %s", status, body)
	}
	if strings.Contains(body, testAdminToken) || strings.Contains(body, "X-Sider-Owner") {
		t.Errorf("the child received the caller's credentials: %s", body)
	}
	if status, body = f.call("GET", base+"/keys?q=user%3A1&limit=5", "alice", ""); status != 200 || body != `{"query":"q=user%3A1&limit=5"}` {
		t.Errorf("keys: %d %s", status, body)
	}
	if status, body = f.call("POST", base+"/exec", "alice", `{"command":"PING"}`); status != 202 || body != `{"got":{"command":"PING"}}` {
		t.Errorf("exec: %d %s", status, body)
	}
	if status, _ = f.call("POST", base+"/exec", "alice", strings.Repeat("x", maxExecBody+1)); status != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized exec: got %d, want 413", status)
	}
	if status, _ = f.call("GET", base+"/exec", "alice", ""); status != http.StatusMethodNotAllowed {
		t.Errorf("GET exec: got %d, want 405", status)
	}

	req, _ := http.NewRequest("GET", f.srv.URL+base+"/stats", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.Header.Get("Access-Control-Allow-Origin") != "" {
		t.Error("the child's CORS header was passed on")
	}
}

func TestChildRejectingItsTokenIsABadGateway(t *testing.T) {
	f := newFixture(t, "reject-token").start()
	db := f.create("confused", "")
	if status, _ := f.call("GET", "/api/databases/"+db.ID+"/stats", "", ""); status != http.StatusBadGateway {
		t.Errorf("got %d, want 502", status)
	}
}

func TestEventStream(t *testing.T) {
	f := newFixture(t, "")
	f.timeout = 300 * time.Millisecond
	f.start()
	db, err := f.sup.Create("stream", "", "")
	if err != nil {
		t.Fatal(err)
	}
	open := func(ctx context.Context) *bufio.Reader {
		req, _ := http.NewRequestWithContext(ctx, "GET", f.srv.URL+"/api/databases/"+db.ID+"/events", nil)
		req.Header.Set("Authorization", "Bearer "+testAdminToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		if resp.StatusCode != 200 || resp.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("events: %d %v", resp.StatusCode, resp.Header)
		}
		return bufio.NewReader(resp.Body)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := open(ctx)
	// The server's timeouts must not end the stream.
	for begin := time.Now(); time.Since(begin) < 900*time.Millisecond; {
		if _, err := stream.ReadString('\n'); err != nil {
			t.Fatalf("stream ended after %v: %v", time.Since(begin), err)
		}
	}
	cancel()
	eventually(t, "the child sees the client leave", func() bool { return f.countEvents("events-closed") == 1 })

	stream = open(context.Background())
	if _, err := stream.ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		io.Copy(io.Discard, stream)
	}()
	f.sup.Close()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Error("shutdown did not end the stream")
	}
}

// Meaningful with -race: earlier releases mutated records under a read lock.
func TestConcurrentUse(t *testing.T) {
	f := newFixture(t, "").start()
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			db, err := f.sup.Create(fmt.Sprintf("db-%d", i), "", "")
			if err != nil {
				t.Error(err)
				return
			}
			var deletes sync.WaitGroup
			for range 2 {
				deletes.Add(1)
				go func() {
					defer deletes.Done()
					if err := f.sup.Delete(db.ID, scope{}); err != nil && err != errNotFound {
						t.Error(err)
					}
				}()
			}
			deletes.Wait()
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				for _, db := range f.sup.List(scope{}) {
					f.sup.Get(db.ID, scope{})
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if list := f.sup.List(scope{}); len(list) != 0 {
		t.Errorf("left over: %+v", list)
	}
}

func TestChildEnvironment(t *testing.T) {
	t.Setenv("SIDER_BACKUP_DIR", "/shared")
	t.Setenv("SIDER_REPLICA_OF", "outer:1")
	t.Setenv("SIDER_REPLICATION", "true")
	t.Setenv("SIDER_ADVERTISE", "outer:2")
	t.Setenv("SIDER_AUTH_TOKEN", "outer")
	t.Setenv("SIDER_LOG_FORMAT", "json")
	env := strings.Join(childEnv("inner"), "\n") + "\n"
	for want, present := range map[string]bool{
		"SIDER_AUTH_TOKEN=inner\n": true, "SIDER_LOG_FORMAT=json\n": true, "SIDER_REPLICATION=false\n": true, "SIDER_REPLICATION=true": false,
		"outer": false, "SIDER_BACKUP_DIR": false, "SIDER_CLOUD_": false,
	} {
		if strings.Contains(env, want) != present {
			t.Errorf("%q present: %v", want, !present)
		}
	}
}
