package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/replication"
)

// groupMember is a server with a real database that can have replicas or be one.
type groupMember struct {
	*testServer
	db   *engine.DB
	node *replication.Node
}

func startMember(t *testing.T, name, primary string, cfg Config) groupMember {
	t.Helper()
	dir := t.TempDir()
	db, err := engine.Open(engine.Options{Dir: dir, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	node, err := replication.Open(replication.Options{
		DB: db, Dir: dir, Primary: primary, Name: name, Advertise: "10.0.0.9:" + fmt.Sprint(len(name)), Token: cfg.AuthToken, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(node.Close)
	cfg.Replication, cfg.Name = node, name
	return groupMember{startServer(t, db, cfg), db, node}
}

func (m groupMember) following() bool {
	p := m.node.Status().Primary
	return p != nil && p.State == replication.StateFollowing
}

// dial returns a client that has authenticated.
func (m groupMember) dial(t *testing.T) *client {
	c := dial(t, m.tcp)
	if token := m.cfg.AuthToken; token != "" {
		if got := c.do("AUTH", token); got != "+OK" {
			t.Fatalf("AUTH: %s", got)
		}
	}
	return c
}

func infoFields(t *testing.T, c *client) map[string]string {
	t.Helper()
	c.write(encode("INFO"))
	fields := map[string]string{}
	reply := c.reply()
	for _, line := range strings.Split(strings.Trim(reply, `"`), `\r\n`) {
		if name, value, ok := strings.Cut(line, ":"); ok {
			fields[name] = value
		}
	}
	return fields
}

func TestReplicaServer(t *testing.T) {
	// A replica does not take the place of a client.
	a := startMember(t, "a", "", Config{AuthToken: "tok", MaxClients: 1})
	b := startMember(t, "b", a.tcp, Config{AuthToken: "tok"})
	eventually(t, "b follows", b.following)
	eventually(t, "it is no longer a client", func() bool { return a.stats.clients.Load() == 0 })
	ac, bc := a.dial(t), b.dial(t)
	for _, step := range []struct{ got, want string }{
		{ac.do("SET", "k", "1"), "+OK"},
		{ac.do("WAIT", "1", "5000"), ":1"},
		{bc.do("GET", "k"), `"1"`},
		{bc.do("SET", "k", "2"), "-" + errOnReplica},
		{bc.do("DEL", "k"), "-" + errOnReplica},
		{bc.do("CLEAR", "k"), "-" + errOnReplica},
		{bc.do("WAIT", "1", "1"), "-ERR WAIT cannot be used with replica instances."},
		{ac.do("WAIT", "2", "10"), ":1"},
		{ac.do("WAIT", "x", "10"), "-" + errNotInt},
		{ac.do("WAIT", "1", "-1"), "-ERR timeout is negative"},
		{ac.do("ROLE"), `["master" :1 [["10.0.0.9" "1" "1"]]]`},
		{bc.do("ROLE"), fmt.Sprintf(`["slave" "127.0.0.1" :%s "connected" :1]`, strings.TrimPrefix(a.tcp, "127.0.0.1:"))},
		{ac.do("HELLO"), `["server" "sider" "version" "2.2.0" "proto" :2 "id" :` + fmt.Sprint(a.stats.connections.Load()) + ` "mode" "standalone" "role" "master" "modules" []]`},
		{bc.do("REPLICATION", "NONSENSE"), "-ERR unknown subcommand 'NONSENSE'. Try REPLICATION HELP."},
		{ac.do("REPLICATION", "FORGET"), "-ERR wrong number of arguments for 'replication|forget' command"},
		{ac.do("REPLICATION", "FORGET", b.node.Status().Node), "-ERR that replica is connected"},
		{ac.do("REPLICATION", "FORGET", "x"), "-ERR there is no such replica"},
		{ac.do("REPLICAOF", "host", "0"), "-ERR Invalid master port"},
	} {
		if step.got != step.want {
			t.Errorf("got %s, want %s", step.got, step.want)
		}
	}
	if got := bc.do("HELLO"); !strings.Contains(got, `"role" "replica"`) {
		t.Errorf("HELLO on the replica: %s", got)
	}
	// A pipeline gets one answer for each command.
	bc.write(encode("SET", "x", "1") + encode("GET", "k") + encode("INCR", "k") + encode("PING"))
	for _, want := range []string{"-" + errOnReplica, `"1"`, "-" + errOnReplica, "+PONG"} {
		if got := bc.reply(); got != want {
			t.Errorf("pipeline: got %s, want %s", got, want)
		}
	}

	fields := infoFields(t, ac)
	for name, want := range map[string]string{"role": "master", "connected_slaves": "1", "slave0": "ip=10.0.0.9,port=1,state=online,offset=1,lag=0", "master_repl_offset": "1"} {
		if fields[name] != want {
			t.Errorf("INFO of the primary: %s is %q, want %q", name, fields[name], want)
		}
	}
	fields = infoFields(t, bc)
	host, port, _ := net.SplitHostPort(a.tcp)
	for name, want := range map[string]string{"role": "slave", "master_host": host, "master_port": port, "master_link_status": "up", "slave_repl_offset": "1", "slave_read_only": "1", "replica_loaded": "true"} {
		if fields[name] != want {
			t.Errorf("INFO of the replica: %s is %q, want %q", name, fields[name], want)
		}
	}

	auth := []string{"Authorization", "Bearer tok"}
	_, metrics, _ := a.request(t, "GET", "/metrics", "", auth...)
	labels := fmt.Sprintf(`{node="%s",name="b"}`, b.node.Status().Node)
	for _, want := range []string{"sider_replica 0\n", "sider_replicas_connected 1\n", "sider_replica_up" + labels + " 1\n", "sider_replica_behind" + labels + " 0\n", "sider_replication_term 1\n"} {
		if !strings.Contains(metrics, want) {
			t.Errorf("metrics of the primary lack %q", want)
		}
	}
	_, metrics, _ = b.request(t, "GET", "/metrics", "", auth...)
	for _, want := range []string{"sider_replica 1\n", "sider_replica_link_up 1\n", "sider_replica_loaded 1\n", "sider_replica_lag_seconds 0\n"} {
		if !strings.Contains(metrics, want) {
			t.Errorf("metrics of the replica lack %q", want)
		}
	}
	if code, _, _ := b.request(t, "GET", "/ready", ""); code != 200 {
		t.Errorf("/ready of the replica: %d", code)
	}
	if code, _, _ := a.request(t, "GET", "/api/replication", ""); code != 401 {
		t.Errorf("/api/replication without the token: %d", code)
	}
	code, body, _ := a.request(t, "GET", "/api/replication", "", auth...)
	var st replication.Status
	if err := json.Unmarshal([]byte(body), &st); err != nil || code != 200 || st.Role != "primary" || len(st.Replicas) != 1 || st.Replicas[0].Name != "b" {
		t.Errorf("/api/replication: %d %s, %v", code, body, err)
	}
}

func TestReplicaMustAuthenticate(t *testing.T) {
	a := startMember(t, "a", "", Config{AuthToken: "tok"})
	hello := encode("REPLICATE", "1", "n", "name", "", "0", "-", "0")
	c := dial(t, a.tcp)
	c.write(hello)
	if got := c.reply(); got != "-"+errNoAuth {
		t.Errorf("without a token: %s", got)
	}
	if st := a.node.Status(); st.Node != "" {
		t.Errorf("a stranger has made it part of a group: %+v", st)
	}
	b := startMember(t, "b", a.tcp, Config{AuthToken: "wrong"})
	eventually(t, "b is told", func() bool { return strings.Contains(b.node.Status().Primary.Error, "WRONGPASS") })

	// Replies to what came before are not lost, and nothing follows a refusal.
	c = a.dial(t)
	c.write(encode("SET", "k", "1") + encode("GET", "k") + encode("REPLICATE", "9", "n"))
	for _, want := range []string{"+OK", `"1"`} {
		if got := c.reply(); got != want {
			t.Errorf("before REPLICATE: got %s, want %s", got, want)
		}
	}
	if got := c.reply(); !strings.HasPrefix(got, "-ERR this version of Sider speaks version 1") {
		t.Errorf("unknown version: %s", got)
	}
	c.expectClosed()
}

func TestLoadingReplica(t *testing.T) {
	b := startMember(t, "b", "127.0.0.1:1", Config{Backups: mustOpenBackups(t)})
	c := b.dial(t)
	for _, cmd := range [][]string{{"GET", "k"}, {"MGET", "k", "l"}, {"EXISTS", "k"}, {"TTL", "k"}, {"SCAN", "0"}, {"KEYS", "*"}, {"DBSIZE"}, {"BACKUP"}} {
		if got := c.do(cmd...); got != "-"+errNotLoaded {
			t.Errorf("%v: %s", cmd, got)
		}
	}
	line := dial(t, b.tcp)
	if got := line.ask("GET k"); got != "ERR this replica has not received its data yet\n" {
		t.Errorf("line protocol: %q", got)
	}
	for path, want := range map[string]int{"/health": 200, "/ready": 503, "/api/keys": 503} {
		if code, body, _ := b.request(t, "GET", path, ""); code != want {
			t.Errorf("%s: %d %s", path, code, body)
		}
	}
	if code, body, _ := b.request(t, "POST", "/api/backup", ""); code != 503 {
		t.Errorf("backup: %d %s", code, body)
	}
	if got := c.do("ROLE"); got != `["slave" "127.0.0.1" :1 "connecting" :0]` {
		t.Errorf("ROLE: %s", got)
	}
	if fields := infoFields(t, c); fields["master_link_status"] != "down" || fields["master_link_error"] == "" {
		t.Errorf("INFO: %v", fields)
	}
}

func mustOpenBackups(t *testing.T) *BackupDir {
	b, err := OpenBackupDir(t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "wal"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

// The three ways to change the roles.
func TestChangeRoles(t *testing.T) {
	a, b := startMember(t, "a", "", Config{}), startMember(t, "b", "", Config{})
	host, port, _ := net.SplitHostPort(a.tcp)
	ac, bc := a.dial(t), b.dial(t)
	if got := ac.do("SET", "k", "a"); got != "+OK" {
		t.Fatal(got)
	}
	if got := bc.do("REPLICAOF", host, port); got != "+OK" {
		t.Fatal(got)
	}
	eventually(t, "b has it", func() bool { return bc.do("GET", "k") == `"a"` })
	if got := bc.do("slaveof", "no", "one"); got != "+OK" {
		t.Fatal(got)
	}
	if got := bc.do("SET", "k", "b"); got != "+OK" {
		t.Fatalf("after the promotion: %s", got)
	}

	line := dial(t, a.tcp)
	host, port, _ = net.SplitHostPort(b.tcp)
	for _, step := range [][2]string{
		{"REPLICAOF x", "ERR Usage: REPLICAOF <host> <port>, or REPLICAOF NO ONE\n"}, {"REPLICAOF x y", "ERR invalid port\n"},
		{"REPLICAOF " + host + " " + port, "OK\n"}, {"PUT k x", "ERR this is a read-only replica; write to its primary\n"},
	} {
		if got := line.ask(step[0]); got != step[1] {
			t.Errorf("%s: %q", step[0], got)
		}
	}
	eventually(t, "a has it", func() bool { return ac.do("GET", "k") == `"b"` })

	const path = "/api/replication/role"
	for body, want := range map[string]int{`{}`: 400, `{"primary": "x"}`: 400, `{"primary": ":1"}`: 400, `{"primary": "no:one"}`: 400, `x`: 400} {
		if code, reply, _ := a.request(t, "POST", path, body); code != want {
			t.Errorf("%s: %d %s", body, code, reply)
		}
	}
	if code, body, _ := a.request(t, "POST", path, `{"primary": ""}`); code != 200 || !strings.Contains(body, `"role":"primary"`) || !strings.Contains(body, `"term":3`) {
		t.Errorf("promotion: %d %s", code, body)
	}
	if code, body, _ := b.request(t, "POST", path, `{"primary": "`+a.tcp+`"}`); code != 200 || !strings.Contains(body, `"role":"replica"`) {
		t.Errorf("follow: %d %s", code, body)
	}
	eventually(t, "b follows", b.following)
	known := a.node.Status().Replicas[0].Node
	forget := func(node string) int {
		code, _, _ := a.request(t, "POST", "/api/replication/forget", `{"node": "`+node+`"}`)
		return code
	}
	if got := forget("x"); got != 404 {
		t.Errorf("forget an unknown one: %d", got)
	}
	if got := forget(known); got != 409 {
		t.Errorf("forget a connected one: %d", got)
	}
	b.node.Close()
	eventually(t, "b is gone", func() bool { return forget(known) == 200 })
}

func TestReplicationOff(t *testing.T) {
	ts := startServer(t, newFakeStore(), Config{})
	c := dial(t, ts.tcp)
	for _, cmd := range [][]string{{"REPLICATE", "1"}, {"REPLICAOF", "NO", "ONE"}, {"SLAVEOF", "h", "1"}, {"REPLICATION", "FORGET", "x"}} {
		if got := c.do(cmd...); got != "-"+errReplicationOff {
			t.Errorf("%v: %s", cmd, got)
		}
	}
	for _, step := range []struct{ got, want string }{
		{c.do("WAIT", "1", "0"), ":0"}, {c.do("ROLE"), `["master" :0 []]`},
	} {
		if step.got != step.want {
			t.Errorf("got %s, want %s", step.got, step.want)
		}
	}
	if got := infoFields(t, c)["role"]; got != "master" {
		t.Errorf("INFO: role %q", got)
	}
	if got := dial(t, ts.tcp).ask("REPLICAOF NO ONE"); got != errReplicationOff+"\n" {
		t.Errorf("line protocol: %q", got)
	}
	if code, _, _ := ts.request(t, "POST", "/api/replication/role", `{"primary": ""}`); code != 404 {
		t.Errorf("HTTP: %d", code)
	}
	if code, body, _ := ts.request(t, "GET", "/api/replication", ""); code != 200 || !strings.Contains(body, `"role":"primary"`) {
		t.Errorf("status: %d %s", code, body)
	}
}

// A planned stop leaves the replica with every write that was acknowledged.
func TestShutdownDrainsReplicas(t *testing.T) {
	for range 5 {
		a := startMember(t, "a", "", Config{})
		b := startMember(t, "b", a.tcp, Config{})
		eventually(t, "b follows", b.following)
		acked := make(chan int)
		go func() {
			c, n := a.dial(t), 0
			for ; ; n++ {
				c.write(encode("SET", fmt.Sprint(n), "x"))
				if line, err := c.r.ReadString('\n'); err != nil || line != "+OK\r\n" {
					break
				}
			}
			acked <- n
		}()
		time.Sleep(20 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		start := time.Now()
		if err := a.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		cancel()
		if took := time.Since(start); took > 3*time.Second {
			t.Errorf("it took %v", took)
		}
		n := <-acked
		if n == 0 {
			t.Fatal("nothing was written")
		}
		if err := b.node.Promote(); err != nil {
			t.Fatal(err)
		}
		if got, err := b.db.Count(""); err != nil || got < n {
			t.Fatalf("the replica has %d keys, %v, but %d were acknowledged", got, err, n)
		}
	}
}

func TestReplicationOverTLS(t *testing.T) {
	serverCfg, clientCfg := testCertificate(t)
	a := startMember(t, "a", "", Config{TLS: serverCfg})
	if err := a.db.Put("k", []byte("1"), 0); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	db, err := engine.Open(engine.Options{Dir: dir, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	node, err := replication.Open(replication.Options{DB: db, Dir: dir, Primary: a.tcp, Name: "b", TLS: clientCfg, Logger: quietLogger()})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	eventually(t, "it has the data", func() bool { e, err := db.Get("k"); return err == nil && string(e.Value) == "1" })
	if err := a.db.Put("k", []byte("2"), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if n := a.node.Wait(ctx, 2, 1); n != 1 {
		t.Fatalf("Wait = %d", n)
	}
}

// Clients that take up all the time for the shutdown do not cost the replicas theirs.
func TestStopWithStuckClient(t *testing.T) {
	a := startMember(t, "a", "", Config{})
	b := startMember(t, "b", a.tcp, Config{})
	eventually(t, "b follows", b.following)
	c := a.dial(t)
	if got := c.do("SET", "k", strings.Repeat("v", 1<<20)); got != "+OK" {
		t.Fatal(got)
	}
	c.write(strings.Repeat(encode("GET", "k"), 100)) // and reads none of it
	time.Sleep(100 * time.Millisecond)
	if err := a.db.Put("last", nil, 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := a.Shutdown(ctx); err != context.DeadlineExceeded {
		t.Fatalf("Shutdown: %v", err)
	}
	if s := a.node.Status().Replicas[0]; s.State != replication.StateOffline || s.Behind != 0 {
		t.Errorf("after the shutdown: %+v", s)
	}
}

// Another goroutine writes to a connection that has subscribed.
func TestSubscriberCannotReplicate(t *testing.T) {
	a := startMember(t, "a", "", Config{})
	c := a.dial(t)
	c.write(encode("SUBSCRIBE", "ch") + encode("UNSUBSCRIBE", "ch") + encode("REPLICATE", "1", "n", "x", "", "0", "-", "0"))
	c.reply()
	c.reply()
	if got := c.reply(); !strings.Contains(got, "subscribed") {
		t.Errorf("REPLICATE: %s", got)
	}
	if st := a.node.Status(); st.Node != "" {
		t.Errorf("it is part of a group: %+v", st)
	}
}
