package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/testport"
)

// Written by the first release, before owners existed.
const oldRegistry = `{
  "sdr-db-0a1b2c3d": {
    "id": "sdr-db-0a1b2c3d",
    "name": "My old database",
    "region": "ind-tbn-1",
    "tcp_port": 4100,
    "http_port": 5100,
    "token": "sdr_live_00112233445566778899aabbccddeeff",
    "status": "running",
    "data_dir": "/srv/dbs/sdr-db-0a1b2c3d/data",
    "wal_path": "/srv/dbs/sdr-db-0a1b2c3d/sider.wal",
    "created_at": "2026-09-28T16:15:00.123456+05:30",
    "connection_uri": "sider://default:x@localhost:4100",
    "http_endpoint": "http://localhost:5100"
  }
}`

func writeRegistry(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "registry.json")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}

func TestOldRegistryLoads(t *testing.T) {
	path := writeRegistry(t, oldRegistry)
	for _, step := range []string{"as written by the old release", "after saving"} {
		records, err := loadRegistry(path)
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		rec := records["sdr-db-0a1b2c3d"]
		if len(records) != 1 || rec.Name != "My old database" || rec.TCPPort != 4100 || rec.HTTPPort != 5100 ||
			rec.Token != "sdr_live_00112233445566778899aabbccddeeff" || rec.Owner != "" || rec.Deleting ||
			rec.dir() != filepath.FromSlash("/srv/dbs/sdr-db-0a1b2c3d") || rec.CreatedAt.IsZero() {
			t.Fatalf("%s: %+v", step, records)
		}
		if runtime.GOOS != "windows" && mode(t, path) != 0o600 {
			t.Errorf("%s: mode %v", step, mode(t, path))
		}
		if err := saveRegistry(path, records); err != nil {
			t.Fatal(err)
		}
	}
	if entries, _ := os.ReadDir(filepath.Dir(path)); len(entries) != 1 {
		t.Errorf("temporary files left behind: %v", entries)
	}
}

func TestCorruptRegistryIsFatalAndKept(t *testing.T) {
	for name, content := range map[string]string{
		"empty":        "",
		"truncated":    oldRegistry[:200],
		"null":         "null",
		"wrong type":   "[]",
		"null entry":   `{"sdr-db-0a1b2c3d": null}`,
		"wrong key":    strings.Replace(oldRegistry, "sdr-db-0a1b2c3d", "sdr-db-ffffffff", 1),
		"no token":     strings.Replace(oldRegistry, "sdr_live_00112233445566778899aabbccddeeff", "", 1),
		"bad port":     strings.Replace(oldRegistry, "4100,", "0,", 1),
		"shared port":  strings.Replace(oldRegistry, "5100,", "4100,", 1),
		"shared files": strings.Replace(oldRegistry, "/srv/dbs/sdr-db-0a1b2c3d/data", "/srv/data", 1),
	} {
		t.Run(name, func(t *testing.T) {
			path := writeRegistry(t, content)
			cfg := config{registryPath: path, dataDir: t.TempDir(), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
			if sup, err := newSupervisor(cfg); err == nil {
				sup.Close()
				t.Error("the supervisor started")
			}
			if after, err := os.ReadFile(path); err != nil || string(after) != content {
				t.Errorf("the registry was changed: %q %v", after, err)
			}
		})
	}
}

func TestMissingRegistryIsEmpty(t *testing.T) {
	records, err := loadRegistry(filepath.Join(t.TempDir(), "none.json"))
	if err != nil || records == nil || len(records) != 0 {
		t.Errorf("got %v, %v", records, err)
	}
}

func TestLockFileExcludesASecondSupervisor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "registry.lock")
	first, err := lockFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := lockFile(path); err == nil {
		second.Close()
		t.Error("locked twice")
	}
	first.Close()
	again, err := lockFile(path)
	if err != nil {
		t.Fatalf("after release: %v", err)
	}
	again.Close()
}

func TestAdminToken(t *testing.T) {
	var logged strings.Builder
	log := slog.New(slog.NewTextHandler(&logged, nil))
	generated := filepath.Join(t.TempDir(), "admin-token")

	t.Setenv(adminTokenEnv, "")
	token, err := adminToken("", generated, log)
	if err != nil || len(token) < 64 {
		t.Fatalf("generated %q, %v", token, err)
	}
	if runtime.GOOS != "windows" && mode(t, generated) != 0o600 {
		t.Errorf("token file mode %v", mode(t, generated))
	}
	if strings.Contains(logged.String(), token) || !strings.Contains(logged.String(), generated) {
		t.Errorf("log must hold the path and not the token: %s", logged.String())
	}
	if again, err := adminToken("", generated, log); err != nil || again != token {
		t.Errorf("after a restart: %q, %v; want the same token", again, err)
	}

	t.Setenv(adminTokenEnv, "from-env")
	if got, err := adminToken("", generated, log); err != nil || got != "from-env" {
		t.Errorf("environment: %q, %v", got, err)
	}
	file := filepath.Join(t.TempDir(), "token")
	os.WriteFile(file, []byte("from-file\n"), 0o600)
	if got, err := adminToken(file, generated, log); err != nil || got != "from-file" {
		t.Errorf("file: %q, %v", got, err)
	}
	os.WriteFile(file, []byte("\n"), 0o600)
	if _, err := adminToken(file, generated, log); err == nil {
		t.Error("an empty token file was accepted")
	}
	if _, err := adminToken(filepath.Join(t.TempDir(), "none"), generated, log); err == nil {
		t.Error("a missing token file was replaced silently")
	}
}

func TestRunServesAndShutsDown(t *testing.T) {
	f := newFixture(t, "")
	addr := fmt.Sprintf("127.0.0.1:%d", testport.Free(t))
	args := []string{"-port", addr, "-registry", f.cfg.registryPath, "-data-dir", f.cfg.dataDir,
		"-start-tcp-port", strconv.Itoa(f.cfg.startTCPPort), "-start-http-port", strconv.Itoa(f.cfg.startHTTPPort),
		"-sider-bin", f.cfg.siderBin}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- run(ctx, args, f.cfg.log) }()
	eventually(t, "the API listens", func() bool { return listening(addr) })

	req, _ := http.NewRequest("POST", "http://"+addr+"/api/databases", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken) // from the environment
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var db Database
	if err := json.NewDecoder(resp.Body).Decode(&db); err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d %v", resp.StatusCode, err)
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("did not shut down")
	}
	if listening(strings.TrimPrefix(db.HTTPEndpoint, "http://")) {
		t.Error("the database outlived the supervisor")
	}

	args[len(args)-1] = filepath.Join(t.TempDir(), "none")
	if err := run(context.Background(), args, f.cfg.log); err == nil {
		t.Error("started without a server binary")
	}
}
