package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseTarget(t *testing.T) {
	for in, want := range map[string]target{
		"sider=127.0.0.1:4000":        {"sider", "127.0.0.1:4000", ""},
		"redis=db.example:6379,se=c,": {"redis", "db.example:6379", "se=c,"},
		"v6=[::1]:6379,pw":            {"v6", "[::1]:6379", "pw"},
	} {
		if got, err := parseTarget(in); err != nil || got != want {
			t.Errorf("%q: got %+v, %v", in, got, err)
		}
	}
	for _, in := range []string{"", "127.0.0.1:4000", "=h:1", "x=", "x=host", "x=host:", "x=:1", "x=::1:1"} {
		if got, err := parseTarget(in); err == nil {
			t.Errorf("%q was accepted as %+v", in, got)
		}
	}
}

func TestParseOptions(t *testing.T) {
	opts, err := parseOptions([]string{"--target", "a=h:1", "--target", "b=h:2,pw", "--workloads", "set, mixed", "--clients", "3", "--json"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(opts.targets, []target{{"a", "h:1", ""}, {"b", "h:2", "pw"}}) ||
		!reflect.DeepEqual(opts.workloads, []string{"set", "mixed"}) || opts.load.clients != 3 || !opts.json {
		t.Errorf("got %+v", opts)
	}
	for _, args := range []string{
		"", "--target a=h:1 --target a=h:2", "--target a=h:1 --workloads get", "--target a=h:1 --workloads=",
		"--target a=h:1 --clients 0", "--target a=h:1 --pipeline 0", "--target a=h:1 --keyspace 0",
		"--target a=h:1 --value-size 0", "--target a=h:1 --duration 0s", "--target a=h:1 --warmup -1s", "--target a=h:1 stray",
	} {
		if _, err := parseOptions(strings.Fields(args), io.Discard); err == nil {
			t.Errorf("%q was accepted", args)
		}
	}
}

func TestDurability(t *testing.T) {
	info := "# Server\r\nredis_version:7.4.1\r\nos:Darwin\r\n\r\n# Persistence\r\nloading:0\r\naof_enabled:%s\r\n\r\n# Stats\r\nkeyspace_hits:1\r\nsync_full:0\r\n"
	redis := parseInfo(fmt.Sprintf(info, "1"))
	if want := map[string]string{"redis_version": "7.4.1", "loading": "0", "aof_enabled": "1", "sync_full": "0"}; !reflect.DeepEqual(redis, want) {
		t.Errorf("parseInfo: got %v, want %v", redis, want)
	}
	redis["appendfsync"] = "everysec"
	snapshots := parseInfo(fmt.Sprintf(info, "0"))
	snapshots["save"] = "3600 1"
	for _, tc := range []struct {
		settings map[string]string
		want     string
	}{
		{redis, "append-only file, appendfsync=everysec"},
		{snapshots, "no append-only file, snapshots only (save 3600 1): a crash loses recent acknowledged writes"},
		{parseInfo("# Persistence\nsync_mode:always\nwal_syncs:12\n"), "sync_mode=always"},
		{parseInfo("nothing useful"), "not reported by the target"},
	} {
		if got := durability(tc.settings); got != tc.want {
			t.Errorf("%v: got %q, want %q", tc.settings, got, tc.want)
		}
	}
}

// fakeServer is a RESP2 server whose replies a test can replace.
type fakeServer struct {
	addr     string
	override func(args []string) string // "" keeps the normal reply; "close" hangs up

	mu    sync.Mutex
	data  map[string]string
	calls map[string]int
}

func startFake(t *testing.T, override func(args []string) string) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{addr: ln.Addr().String(), override: override, data: map[string]string{}, calls: map[string]int{}}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(nc)
		}
	}()
	return s
}

func (s *fakeServer) serve(nc net.Conn) {
	defer nc.Close()
	r, w := bufio.NewReader(nc), bufio.NewWriter(nc)
	authed := false
	for {
		cmd, err := readReply(r, nil, 0)
		if err != nil {
			return
		}
		args := make([]string, len(cmd.elems))
		for i, e := range cmd.elems {
			args[i] = string(e.data)
		}
		out := s.reply(args, &authed)
		if out == "close" {
			return
		}
		w.WriteString(out)
		if r.Buffered() == 0 {
			w.Flush()
		}
	}
}

func (s *fakeServer) reply(args []string, authed *bool) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls[args[0]]++
	if args[0] == "AUTH" {
		*authed = args[1] == "secret"
	}
	if !*authed {
		return "-NOAUTH\r\n"
	}
	if s.override != nil {
		if out := s.override(args); out != "" {
			return out
		}
	}
	switch args[0] {
	case "AUTH":
		return "+OK\r\n"
	case "INFO":
		info := "# Persistence\r\nsync_mode:always\r\n"
		return fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)
	case "SET":
		s.data[args[1]] = args[2]
		return "+OK\r\n"
	case "GET":
		if v, ok := s.data[args[1]]; ok {
			return fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		}
		return "$-1\r\n"
	case "DEL":
		delete(s.data, args[1])
		return ":1\r\n"
	}
	return "-ERR unknown command\r\n"
}

func runBench(t *testing.T, s *fakeServer, extra ...string) (report, error) {
	t.Helper()
	args := append([]string{"--target", "fake=" + s.addr + ",secret", "--clients", "4", "--keyspace", "500",
		"--value-size", "50", "--warmup", "20ms", "--duration", "100ms", "--json"}, extra...)
	opts, err := parseOptions(args, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out bytes.Buffer
	runErr := run(ctx, opts, &out)
	if strings.Contains(out.String(), "secret") {
		t.Error("the output contains the password")
	}
	var rep report
	if out.Len() > 0 {
		if err := json.Unmarshal(out.Bytes(), &rep); err != nil {
			t.Fatalf("output is not JSON: %v\n%s", err, out.String())
		}
	}
	return rep, runErr
}

func TestRun(t *testing.T) {
	for _, pipeline := range []string{"1", "16"} {
		s := startFake(t, nil)
		rep, err := runBench(t, s, "--pipeline", pipeline)
		if err != nil {
			t.Fatal(err)
		}
		if len(rep.Targets) != 1 || rep.Targets[0].Durability != "sync_mode=always" {
			t.Errorf("targets: %+v", rep.Targets)
		}
		if len(rep.Results) != len(workloadNames) {
			t.Fatalf("results: %+v", rep.Results)
		}
		for i, res := range rep.Results {
			lat := res.Latency
			if res.Workload != workloadNames[i] || res.Ops == 0 || res.Errors != 0 || res.Seconds < 0.05 || res.Seconds > 5 ||
				lat.Min <= 0 || lat.Min > lat.P50 || lat.P50 > lat.P99 || lat.P99 > lat.P999 || lat.P999 > lat.Max {
				t.Errorf("implausible result: %+v", res)
			}
		}
		if len(s.data) != 0 {
			t.Errorf("%d keys left on the server", len(s.data))
		}
		// 500 initial sets and 20% of the mixed workload on top of "set".
		mixed := rep.Results[3]
		if s.calls["SET"] <= 500+int(rep.Results[0].Ops) || mixed.Ops < 20 {
			t.Errorf("mixed did not write: %v", s.calls)
		}
	}
}

func TestRunFailsWhenOperationsFail(t *testing.T) {
	n := 0 // guarded by fakeServer.mu while a server runs
	for name, tc := range map[string]struct {
		workload  string
		override  func(args []string) string
		wantError string
	}{
		"error reply": {"set", func(args []string) string {
			if n++; args[0] == "SET" && n > 700 && n%10 == 0 { // after the 500 initial ones
				return "-ERR storage write failed\r\n"
			}
			return ""
		}, "storage write failed"},
		"missing key": {"get-hit", func(args []string) string {
			if args[0] == "GET" {
				return "$-1\r\n"
			}
			return ""
		}, "the key is missing"},
		"wrong value": {"get-hit", func(args []string) string {
			if args[0] == "GET" {
				return "$1\r\nx\r\n"
			}
			return ""
		}, "unexpected reply"},
		"invented value": {"get-miss", func(args []string) string {
			if args[0] == "GET" {
				return "$1\r\nx\r\n"
			}
			return ""
		}, "unexpected reply"},
		"lost connections": {"get-hit", func(args []string) string {
			if args[0] == "GET" {
				return "close"
			}
			return ""
		}, "EOF"},
	} {
		t.Run(name, func(t *testing.T) {
			n = 0
			rep, err := runBench(t, startFake(t, tc.override), "--workloads", tc.workload)
			if !errors.Is(err, errResults) {
				t.Errorf("run returned %v, want errResults", err)
			}
			if len(rep.Results) != 1 || rep.Results[0].Errors == 0 || !strings.Contains(rep.Results[0].Error, tc.wantError) {
				t.Errorf("results: %+v", rep.Results)
			}
		})
	}

	s := startFake(t, nil)
	opts, _ := parseOptions([]string{"--target", "x=" + s.addr + ",wrong"}, io.Discard)
	if err := run(context.Background(), opts, io.Discard); err == nil || !strings.Contains(err.Error(), "NOAUTH") {
		t.Errorf("wrong password: got %v", err)
	}
}
