package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// v2.1 crashed here: the subscription registered a client without a connection
// and the next PUBLISH dereferenced it.
func TestSubscribeOverHTTPIsRefused(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	for _, cmd := range []string{"SUBSCRIBE ch", "UNSUBSCRIBE ch", "subscribe ch"} {
		_, body, _ := ts.request(t, "POST", "/api/exec", `{"command":"`+cmd+`"}`)
		if want := strings.ToUpper(strings.Fields(cmd)[0]) + " is not available over HTTP"; !strings.Contains(body, want) {
			t.Errorf("%s: %s", cmd, body)
		}
	}
	c := dial(t, ts.tcp)
	if got := c.ask("PUBLISH ch boom"); got != "PUBLISHED 0\n" {
		t.Fatalf("got %q", got)
	}
}

func TestPanicsAreContained(t *testing.T) {
	store := newFakeStore()
	ts := startServer(t, store, Config{})
	store.hook(func(string) error { panic("bug in a handler") })
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	if got := line.ask("GET k"); got != "ERR internal error\n" {
		t.Errorf("line: %q", got)
	}
	if got := resp.do("MGET", "k"); got != "-ERR internal error" {
		t.Errorf("RESP: %q", got)
	}
	resp.expectClosed()
	if _, body, _ := ts.request(t, "POST", "/api/exec", `{"command":"GET k"}`); !strings.Contains(body, "ERR internal error") {
		t.Errorf("exec: %s", body)
	}
	if r, err := http.Get("http://" + ts.web + "/api/keys"); err == nil {
		r.Body.Close()
		t.Errorf("/api/keys answered %d despite the panic", r.StatusCode)
	}
	line.ask("COMPACT") // panics in the background

	store.hook(nil)
	if got := dial(t, ts.tcp).ask("PING"); got != "PONG\n" {
		t.Errorf("server unusable afterwards: %q", got)
	}
	eventually(t, "the panics are counted", func() bool { return ts.stats.panics.Load() == 4 })
}

func TestHTTPRequiresToken(t *testing.T) {
	store := newFakeStore()
	store.Put("secret-key", []byte("v"), 0)
	ts := startServer(t, store, Config{AuthToken: "tok"})
	for _, path := range []string{"/metrics", "/api/stats", "/api/keys", "/api/events", "/api/monitor", "/ws/monitor"} {
		for _, header := range [][]string{nil, {"Authorization", "Bearer wrong"}, {"Authorization", "tok"}, {"Authorization", "Basic tok"}} {
			status, body, h := ts.request(t, "GET", path, "", header...)
			if status != http.StatusUnauthorized || h.Get("WWW-Authenticate") != "Bearer" || strings.Contains(body, "secret-key") {
				t.Errorf("%s %v: %d %s", path, header, status, body)
			}
		}
	}
	for _, path := range []string{"/metrics", "/api/stats", "/api/keys"} {
		if status, body, _ := ts.request(t, "GET", path, "", "Authorization", "Bearer tok"); status != http.StatusOK {
			t.Errorf("%s with the token: %d %s", path, status, body)
		}
	}
	for _, path := range []string{"/health", "/ready"} {
		if status, body, _ := ts.request(t, "GET", path, ""); status != http.StatusOK {
			t.Errorf("%s without a token: %d %s", path, status, body)
		}
	}
}

func TestExec(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok"})
	exec := func(command, token string, header ...string) (int, string) {
		t.Helper()
		payload, _ := json.Marshal(map[string]string{"command": command, "token": token})
		status, body, _ := ts.request(t, "POST", "/api/exec", string(payload), header...)
		var out map[string]string
		if err := json.Unmarshal([]byte(body), &out); err != nil {
			t.Fatalf("%v: %s", err, body)
		}
		if out["command"] != command {
			t.Errorf("command echoed as %q", out["command"])
		}
		return status, out["response"]
	}
	for _, test := range []struct {
		command, token string
		header         []string
		status         int
		want           string
	}{
		{"PUT k some value", "", nil, 401, "ERR NOAUTH Authentication required"},
		{"PUT k some value", "bad", nil, 401, "ERR NOAUTH Authentication required"},
		{"GET k", "", []string{"Authorization", "Bearer bad"}, 401, "ERR NOAUTH Authentication required"},
		{"PING", "", nil, 200, "PONG"},
		{"PUT k some value", "tok", nil, 200, "OK"},
		{"GET k", "", []string{"Authorization", "Bearer tok"}, 200, "some value"},
		{"GET k", "tok", []string{"Authorization", "Bearer stale"}, 200, "some value"},
		{"FROB", "tok", nil, 200, "ERR Unknown Command"},
		{"", "tok", nil, 200, ""},
	} {
		if status, got := exec(test.command, test.token, test.header...); status != test.status || got != test.want {
			t.Errorf("%q: got %d %q, want %d %q", test.command, status, got, test.status, test.want)
		}
	}
	if status, _, _ := ts.request(t, "POST", "/api/exec", "{"); status != http.StatusBadRequest {
		t.Errorf("bad JSON: %d", status)
	}
	if status, _, _ := ts.request(t, "GET", "/api/exec", ""); status != http.StatusMethodNotAllowed {
		t.Errorf("GET: %d", status)
	}
	small := startServer(t, newFakeStore(), Config{MaxKeyBytes: 10, MaxValueBytes: 1000})
	if status, _, _ := small.request(t, "POST", "/api/exec", `{"command":"`+strings.Repeat("x", 5000)+`"}`); status != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized body: %d", status)
	}
}

type keysReply struct {
	Count int       `json:"count"`
	Keys  []keyInfo `json:"keys"`
	Next  string    `json:"next_cursor"`
}

func (ts *testServer) keys(t *testing.T, query string) keysReply {
	t.Helper()
	status, body, _ := ts.request(t, "GET", "/api/keys?"+query, "")
	var out keysReply
	if err := json.Unmarshal([]byte(body), &out); err != nil || status != http.StatusOK {
		t.Fatalf("%s: %d %v %.200s", query, status, err, body)
	}
	if out.Count != len(out.Keys) {
		t.Errorf("%s: count %d with %d keys", query, out.Count, len(out.Keys))
	}
	return out
}

func TestKeysAPI(t *testing.T) {
	eachStore(t, func(t *testing.T, store Store) {
		ts := startServer(t, store, Config{})
		if _, body, _ := ts.request(t, "GET", "/api/keys", ""); body != "{\"count\":0,\"keys\":[]}\n" {
			t.Errorf("empty database: %s", body)
		}
		for i := range 1500 {
			if err := store.Put(fmt.Sprintf("user:%04d", i), []byte(strconv.Itoa(i)), 0); err != nil {
				t.Fatal(err)
			}
		}
		store.Put("session", []byte("s"), time.Hour)
		store.Put("zz\xff", []byte("\xfe"), 0)

		page := ts.keys(t, "")
		if len(page.Keys) != defaultKeyLimit || page.Next == "" {
			t.Fatalf("default page has %d keys, cursor %q", len(page.Keys), page.Next)
		}
		if k := page.Keys[0]; k.Key != "session" || k.Value != "s" || k.TTL < 3590 || k.TTL > 3600 || k.Tier != "memtable" || k.Expires == "" {
			t.Errorf("key with expiry: %+v", k)
		}
		if k := page.Keys[1]; k.Key != "user:0000" || k.Value != "0" || k.TTL != -1 || k.Expires != "" {
			t.Errorf("key without expiry: %+v", k)
		}

		seen := map[string]bool{}
		for query, pages := "limit=400", 0; ; pages++ {
			page := ts.keys(t, query)
			for _, k := range page.Keys {
				if seen[k.Key] {
					t.Fatalf("%q listed twice", k.Key)
				}
				seen[k.Key] = true
			}
			if page.Next == "" {
				break
			}
			query = "limit=400&cursor=" + url.QueryEscape(page.Next)
			if pages > 10 {
				t.Fatal("paging does not end")
			}
		}
		if len(seen) != 1502 {
			t.Errorf("paging listed %d keys, want 1502", len(seen))
		}

		if page := ts.keys(t, "q=0149"); len(page.Keys) != 1 || page.Keys[0].Key != "user:0149" || page.Next != "" {
			t.Errorf("q filter: %+v", page)
		}
		if page := ts.keys(t, "q=149&limit=1"); len(page.Keys) != 1 || page.Next == "" {
			t.Errorf("q filter with limit: %+v", page)
		} else if page = ts.keys(t, "q=149&limit=50&cursor="+page.Next); len(page.Keys) != 11 {
			t.Errorf("q filter, second page: %d keys", len(page.Keys))
		}
		if page := ts.keys(t, "q=nothing"); len(page.Keys) != 0 || page.Next != "" {
			t.Errorf("no match: %+v", page)
		}
		if page := ts.keys(t, "q=zz"); len(page.Keys) != 1 || page.Keys[0].KeyEncoding != "base64" ||
			page.Keys[0].Key != "enr/" || page.Keys[0].ValueEncoding != "base64" || page.Keys[0].Value != "/g==" {
			t.Errorf("binary key: %+v", page)
		}
		for _, query := range []string{"limit=0", "limit=x", "cursor=!!"} {
			if status, _, _ := ts.request(t, "GET", "/api/keys?"+query, ""); status != http.StatusBadRequest {
				t.Errorf("%s: %d", query, status)
			}
		}
	})
}

func TestKeysAPIBoundsPageBytes(t *testing.T) {
	store := newFakeStore()
	for i := range 6 {
		store.Put(fmt.Sprint("k", i), []byte(strings.Repeat("x", 5<<20)), 0)
	}
	ts := startServer(t, store, Config{})
	first := ts.keys(t, "")
	if len(first.Keys) != 4 || first.Next == "" {
		t.Fatalf("first page: %d keys, cursor %q", len(first.Keys), first.Next)
	}
	if rest := ts.keys(t, "cursor="+first.Next); len(rest.Keys) != 2 || rest.Next != "" {
		t.Fatalf("second page: %d keys", len(rest.Keys))
	}
}

func TestStatsAndHealth(t *testing.T) {
	store := newFakeStore()
	ts := startServer(t, store, Config{})
	dial(t, ts.tcp).ask("PUT a 1")
	_, body, _ := ts.request(t, "GET", "/api/stats", "")
	var stats map[string]any
	if err := json.Unmarshal([]byte(body), &stats); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]any{
		"status": "online", "name": "test-db", "version": "2.2.0", "memtable_entries": 1.0, "memtable_bytes": 11.0,
		"sstables_count": 2.0, "sstables_bytes": 22.0, "wal_bytes": 33.0, "total_ops": 1.0, "auth_required": false,
		"read_only": false, "flush_failures": 55.0,
	} {
		if stats[name] != want {
			t.Errorf("%s = %v, want %v", name, stats[name], want)
		}
	}
	for _, name := range []string{"port", "http_port", "uptime_seconds", "memtable_limit", "ops_per_sec", "connected_clients"} {
		if _, ok := stats[name]; !ok {
			t.Errorf("%s is missing", name)
		}
	}

	store.mu.Lock()
	store.health = errors.Join(engine.ErrReadOnly, errors.New("/data/secret"))
	store.mu.Unlock()
	if status, body, _ := ts.request(t, "GET", "/ready", ""); status != 503 || !strings.Contains(body, "read-only") || strings.Contains(body, "/data") {
		t.Errorf("/ready with a failed engine: %d %s", status, body)
	}
	if status, _, _ := ts.request(t, "GET", "/health", ""); status != 200 {
		t.Errorf("/health is liveness only, got %d", status)
	}
	if _, body, _ := ts.request(t, "GET", "/metrics", ""); !strings.Contains(body, "\nsider_read_only 1\n") {
		t.Error("read-only state missing from the metrics")
	}
}

func TestMetrics(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{Name: `a"b`})
	line, resp := dial(t, ts.tcp), dial(t, ts.tcp)
	line.ask("PUT a 1")
	line.ask("GET a")
	line.ask("GET")
	line.ask("s3cret-token-typed-by-mistake")
	resp.do("GET", "a")
	resp.do("FROB")
	line.ask("SUBSCRIBE ch")
	resp.do("PUBLISH", "ch", "m")

	// SUBSCRIBE is confirmed just before it is counted.
	eventually(t, "every command is counted", func() bool {
		_, body, _ := ts.request(t, "GET", "/metrics", "")
		return strings.Contains(body, "\nsider_command_duration_seconds_count 8\n")
	})
	_, body, header := ts.request(t, "GET", "/metrics", "")
	if !strings.HasPrefix(header.Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Errorf("content type %q", header.Get("Content-Type"))
	}
	for _, want := range []string{
		`sider_build_info{version="2.2.0",name="a\"b"} 1`,
		"sider_read_only 0", "sider_wal_syncs_total 44", "sider_flush_failures_total 55", "sider_bloom_skips_total 66",
		"sider_connected_clients 2", "sider_connections_total 2", "sider_pubsub_subscriptions 1",
		"sider_pubsub_delivered_total 1", "sider_pubsub_slow_subscribers_dropped_total 0",
		`sider_commands_total{command="PUT"} 1`, `sider_commands_total{command="GET"} 3`,
		`sider_command_errors_total{command="GET"} 1`, `sider_commands_total{command="UNKNOWN"} 2`,
		`sider_command_duration_seconds_bucket{le="+Inf"} 8`, "sider_command_duration_seconds_count 8",
	} {
		if !strings.Contains(body, "\n"+want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
	if strings.Contains(body, "TOKEN-TYPED") || strings.Contains(body, "token-typed") {
		t.Error("client input became a metric label")
	}

	// Every sample belongs to a declared metric, declared once, and histogram
	// buckets never decrease.
	types := map[string]string{}
	last := uint64(0)
	for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
		fields := strings.Fields(line)
		if strings.HasPrefix(line, "# TYPE ") {
			if types[fields[2]] != "" {
				t.Errorf("%s declared twice", fields[2])
			}
			types[fields[2]] = fields[3]
			continue
		}
		if strings.HasPrefix(line, "#") {
			continue
		}
		name, _, _ := strings.Cut(fields[0], "{")
		for _, suffix := range []string{"_bucket", "_sum", "_count"} {
			if base := strings.TrimSuffix(name, suffix); types[base] == "histogram" {
				name = base
			}
		}
		if types[name] == "" {
			t.Errorf("undeclared sample %q", line)
		}
		if types[name] == "counter" && !strings.HasSuffix(name, "_total") {
			t.Errorf("counter %s should end in _total", name)
		}
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			t.Errorf("bad value in %q", line)
		}
		if strings.Contains(fields[0], "_bucket{") {
			if uint64(value) < last {
				t.Errorf("bucket decreases at %q", line)
			}
			last = uint64(value)
		}
	}
}

func TestBrowserPolicy(t *testing.T) {
	open := startServer(t, newFakeStore(), Config{CORSOrigins: []string{"https://console.example"}})
	locked := startServer(t, newFakeStore(), Config{AuthToken: "tok"})
	put := `{"command":"PUT pwned 1"}`
	for _, test := range []struct {
		name         string
		ts           *testServer
		method, path string
		header       []string
		status       int
		allowOrigin  string
	}{
		{"no origin", open, "GET", "/api/stats", nil, 200, ""},
		{"configured origin", open, "GET", "/api/stats", []string{"Origin", "https://console.example"}, 200, "https://console.example"},
		{"preflight", open, "OPTIONS", "/api/exec", []string{"Origin", "https://console.example"}, 204, "https://console.example"},
		{"foreign origin", open, "GET", "/api/stats", []string{"Origin", "https://evil.example"}, 403, ""},
		{"foreign write", open, "POST", "/api/exec", []string{"Origin", "https://evil.example"}, 403, ""},
		{"foreign preflight", open, "OPTIONS", "/api/exec", []string{"Origin", "https://evil.example"}, 403, ""},
		{"DNS rebinding", open, "GET", "/api/stats", []string{"Host", "evil.example:4001"}, 403, ""},
		{"localhost", open, "GET", "/api/stats", []string{"Host", "localhost:4001"}, 200, ""},
		{"IPv6 loopback", open, "GET", "/api/stats", []string{"Host", "[::1]:4001"}, 200, ""},
		{"health by any name", open, "GET", "/health", []string{"Host", "sider.internal"}, 200, ""},
		{"token, foreign origin", locked, "GET", "/api/stats", []string{"Origin", "https://evil.example", "Authorization", "Bearer tok"}, 200, ""},
		{"token, preflight", locked, "OPTIONS", "/api/exec", []string{"Origin", "https://evil.example"}, 204, ""},
	} {
		body := ""
		if test.method == "POST" {
			body = put
		}
		status, reply, header := test.ts.request(t, test.method, test.path, body, test.header...)
		if status != test.status || header.Get("Access-Control-Allow-Origin") != test.allowOrigin {
			t.Errorf("%s: got %d, allow origin %q: %s", test.name, status, header.Get("Access-Control-Allow-Origin"), reply)
		}
	}
	if got := dial(t, open.tcp).ask("GET pwned"); got != "(nil)\n" {
		t.Error("a foreign page wrote to the database")
	}
}

// stream opens a streaming GET.
func (ts *testServer) stream(t *testing.T, path string, header ...string) (*bufio.Reader, func()) {
	t.Helper()
	req, _ := http.NewRequest("GET", "http://"+ts.web+path, nil)
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	client := &http.Client{Transport: &http.Transport{}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d", path, resp.StatusCode)
	}
	timer := time.AfterFunc(testTimeout, func() { resp.Body.Close() })
	closeStream := func() { timer.Stop(); resp.Body.Close() }
	t.Cleanup(closeStream)
	return bufio.NewReader(resp.Body), closeStream
}

func readUntilBlank(t *testing.T, r *bufio.Reader) string {
	t.Helper()
	var b strings.Builder
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("stream ended: %v", err)
		}
		if line == "\n" {
			return b.String()
		}
		b.WriteString(line)
	}
}

func TestEventStream(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok", Name: `quo"te`}, func(s *Server) {
		s.web.ReadTimeout, s.web.WriteTimeout = 50*time.Millisecond, 50*time.Millisecond
	})
	for _, path := range []string{"/api/events", "/api/monitor"} {
		r, closeStream := ts.stream(t, path, "Authorization", "Bearer tok")
		if got := readUntilBlank(t, r); got != "event: connected\ndata: {\"name\":\"quo\\\"te\",\"status\":\"connected\"}\n" {
			t.Fatalf("%s: greeting %q", path, got)
		}
		time.Sleep(150 * time.Millisecond) // past the server's request timeouts
		c := dial(t, ts.tcp)
		c.ask("AUTH not-the-token")
		c.ask("AUTH tok")
		c.ask("PUT mykey hush-hush")
		var events []operationEvent
		for range 3 {
			data := strings.TrimPrefix(readUntilBlank(t, r), "data: ")
			if strings.Contains(data, "tok") || strings.Contains(data, "hush") {
				t.Errorf("%s: event leaks a token or value: %s", path, data)
			}
			var e operationEvent
			if err := json.Unmarshal([]byte(data), &e); err != nil {
				t.Fatalf("%s: %v in %q", path, err, data)
			}
			events = append(events, e)
		}
		if events[0].Status != "ERR AUTH" || events[1].Status != "AUTH OK" {
			t.Errorf("%s: %+v", path, events)
		}
		if e := events[2]; e.Command != "PUT" || e.Key != "mykey" || e.Status != "OK" || e.StorageTier != "memtable" ||
			e.ClientAddr != c.LocalAddr().String() || e.Timestamp == 0 {
			t.Errorf("%s: %+v", path, e)
		}
		closeStream()
		eventually(t, "the closed viewer is noticed", func() bool { return ts.hub.viewers.Load() == 0 })
	}
}

func TestEventStreamHeartbeat(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{}, func(s *Server) { s.sseHeartbeat = 5 * time.Millisecond })
	r, _ := ts.stream(t, "/api/events")
	readUntilBlank(t, r)
	if got := readUntilBlank(t, r); got != ": keep-alive\n" {
		t.Fatalf("got %q", got)
	}
}

func (ts *testServer) websocket(t *testing.T, header string) *client {
	t.Helper()
	c := dial(t, ts.web)
	c.write("GET /ws/monitor HTTP/1.1\r\nHost: " + ts.web + "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" + header + "\r\n")
	return c
}

func (c *client) handshake() {
	c.t.Helper()
	if got := c.line(); got != "HTTP/1.1 101 Switching Protocols\r\n" {
		c.t.Fatalf("got %q", got)
	}
	accepted := false
	for line := c.line(); line != "\r\n"; line = c.line() {
		accepted = accepted || line == "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n" // from RFC 6455
	}
	if !accepted {
		c.t.Fatal("wrong Sec-WebSocket-Accept")
	}
}

// frame reads one server frame (never masked, always under 64 KiB here).
func (c *client) frame() (op byte, payload string) {
	c.t.Helper()
	head := make([]byte, 2)
	if _, err := io.ReadFull(c.r, head); err != nil {
		c.t.Fatal(err)
	}
	size := int(head[1])
	if size == 126 {
		ext := make([]byte, 2)
		io.ReadFull(c.r, ext)
		size = int(ext[0])<<8 | int(ext[1])
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(c.r, body); err != nil {
		c.t.Fatal(err)
	}
	return head[0], string(body)
}

func maskedFrame(op byte, payload string) string {
	mask := []byte{1, 2, 3, 4}
	b := append([]byte{0x80 | op, 0x80 | byte(len(payload))}, mask...)
	for i := range len(payload) {
		b = append(b, payload[i]^mask[i%4])
	}
	return string(b)
}

func TestWebSocketMonitor(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{AuthToken: "tok"})
	ws := ts.websocket(t, "Authorization: Bearer tok\r\n")
	ws.handshake()
	db := dial(t, ts.tcp)
	db.ask("AUTH tok")
	db.ask("PUT " + strings.Repeat("k", 200) + " v")
	if op, payload := ws.frame(); op != 0x81 || !strings.Contains(payload, `"AUTH OK"`) {
		t.Fatalf("frame %x %s", op, payload)
	}
	if op, payload := ws.frame(); op != 0x81 || !strings.Contains(payload, strings.Repeat("k", 200)) || !json.Valid([]byte(payload)) {
		t.Fatalf("frame %x %s", op, payload)
	}
	ws.write(maskedFrame(wsText, "ignored") + maskedFrame(wsPing, "are you there"))
	if op, payload := ws.frame(); op != 0x80|wsPong || payload != "are you there" {
		t.Fatalf("frame %x %q", op, payload)
	}
	ws.write(maskedFrame(wsClose, ""))
	if op, payload := ws.frame(); op != 0x80|wsClose || payload != "\x03\xe8" {
		t.Fatalf("frame %x %q", op, payload)
	}
	ws.expectClosed()

	if status, _, _ := ts.request(t, "GET", "/ws/monitor", "", "Authorization", "Bearer tok"); status != http.StatusBadRequest {
		t.Errorf("without an upgrade: %d", status)
	}
}

// v2.1 kept a viewer until the next event failed to be written, which on an idle
// database was forever.
func TestWebSocketNoticesClosedClient(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	ws := ts.websocket(t, "")
	ws.handshake()
	eventually(t, "the viewer is registered", func() bool { return ts.hub.viewers.Load() == 1 })
	ws.Close()
	eventually(t, "the closed viewer is noticed", func() bool { return ts.hub.viewers.Load() == 0 })

	// An oversized or unmasked frame ends the connection too.
	for _, bad := range []string{"\x81\x05hello", "\x82\xff\x00\x00\x00\x00\x7f\xff\xff\xff"} {
		ws := ts.websocket(t, "")
		ws.handshake()
		ws.write(bad)
		if op, _ := ws.frame(); op != 0x80|wsClose {
			t.Errorf("%q: frame %x", bad, op)
		}
	}
}

func TestWebSocketPing(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{}, func(s *Server) { s.wsPing = 5 * time.Millisecond })
	ws := ts.websocket(t, "")
	ws.handshake()
	if op, _ := ws.frame(); op != 0x80|wsPing {
		t.Fatalf("frame %x", op)
	}
}

func TestWebSocketRejectsForeignOrigin(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	ws := ts.websocket(t, "Origin: https://evil.example\r\n")
	if got := ws.line(); got != "HTTP/1.1 403 Forbidden\r\n" {
		t.Fatalf("got %q", got)
	}
}
