package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
	"github.com/AgnibhaRay/sider/v2/internal/replication"
)

const (
	errReplicationOff = "ERR replication is turned off on this server (--replication=false)"
	errOnReplica      = "READONLY You can't write against a read only replica."
	errNotLoaded      = "LOADING This replica has not received its data yet"

	// WAIT 0 waits as long as it takes, but a client that is gone cannot be noticed
	// meanwhile.
	maxWait = time.Hour
)

// replicationStatus is that of a primary without replicas if there is no
// replication.
func (s *Server) replicationStatus() replication.Status {
	if node := s.cfg.Replication; node != nil {
		return node.Status()
	}
	return replication.Status{
		Role: "primary", Name: s.cfg.Name, Sequence: s.store.Stats().LastSequence, Replicas: []replication.ReplicaStatus{},
	}
}

func (s *Server) isReplica() bool { return s.cfg.Replication != nil && s.cfg.Replication.IsReplica() }

// loaded returns an error as long as a replica has nothing to show.
func (s *Server) loaded() error {
	if s.isReplica() {
		if p := s.cfg.Replication.Status().Primary; p != nil && !p.Loaded {
			return engine.ErrLoading
		}
	}
	return nil
}

// node returns nil after replying with an error if there is no replication.
func (c *conn) node() *replication.Node {
	if c.srv.cfg.Replication == nil {
		c.buf.fail(errReplicationOff)
	}
	return c.srv.cfg.Replication
}

// cmdReplicate turns the connection into that of a replica once the replies so far
// are sent. See serveReplica.
func (c *conn) cmdReplicate(args [][]byte) {
	if c.node() == nil {
		return
	}
	if c.sub != nil {
		// Messages may still be on their way, from another goroutine.
		c.buf.fail("ERR a connection that has subscribed to something cannot become that of a replica")
		return
	}
	c.replicate = make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		c.replicate = append(c.replicate, string(arg))
	}
	c.quit = true
}

// serveReplica hands the connection over. From then on it does not count as a
// client: it is not subject to limits, and Shutdown does not wait for it, but
// Node.Close does.
func (c *conn) serveReplica() {
	s := c.srv
	c.w.Flush()
	c.out.drain()
	c.release()
	c.raw.SetDeadline(time.Time{})
	ahead, _ := c.r.Peek(c.r.Buffered())
	s.cfg.Replication.Serve(c.nc, bytes.NewReader(bytes.Clone(ahead)), c.replicate)
}

// parseReplicaOf returns the address in the arguments of REPLICAOF, or "" for
// NO ONE.
func parseReplicaOf(host, port string) (addr string, ok bool) {
	if strings.EqualFold(host, "no") && strings.EqualFold(port, "one") {
		return "", true
	}
	n, ok := parseInt(port)
	if !ok || n < 1 || n > 65535 || host == "" {
		return "", false
	}
	return net.JoinHostPort(strings.Trim(host, "[]"), port), true
}

// changeRole follows the node at addr, or promotes this one if addr is empty.
func (s *Server) changeRole(addr string) error {
	if addr == "" {
		return s.cfg.Replication.Promote()
	}
	return s.cfg.Replication.Follow(addr)
}

func (c *conn) cmdReplicaOf(args [][]byte) {
	if c.node() == nil {
		return
	}
	addr, ok := parseReplicaOf(string(args[1]), string(args[2]))
	if !ok {
		c.buf.fail("ERR Invalid master port")
		return
	}
	c.flush()
	if err := c.srv.changeRole(addr); err != nil {
		c.buf.fail("ERR " + replicationText(err))
		return
	}
	c.buf.simple("OK")
}

// replicationText is err for a client. These errors are about the group, which only
// its administrator deals with.
func replicationText(err error) string {
	return strings.TrimPrefix(strings.ReplaceAll(err.Error(), "\n", " "), "replication: ")
}

// cmdRole answers like Redis, whose clients use it to find the primary.
func (c *conn) cmdRole([][]byte) {
	st := c.srv.replicationStatus()
	if p := st.Primary; p != nil {
		host, port, _ := net.SplitHostPort(p.Addr)
		n, _ := parseInt(port)
		c.buf.array(5)
		c.buf.bulkString("slave")
		c.buf.bulkString(host)
		c.buf.integer(n)
		c.buf.bulkString(map[string]string{
			replication.StateConnecting: "connecting", replication.StateCopying: "sync", replication.StateFollowing: "connected",
		}[p.State])
		c.buf.integer(int64(st.Sequence))
		return
	}
	connected := connectedReplicas(st)
	c.buf.array(3)
	c.buf.bulkString("master")
	c.buf.integer(int64(st.Sequence))
	c.buf.array(len(connected))
	for _, r := range connected {
		host, port, _ := net.SplitHostPort(r.Addr)
		c.buf.array(3)
		c.buf.bulkString(host)
		c.buf.bulkString(port)
		c.buf.bulkString(fmt.Sprint(r.Sequence))
	}
}

func connectedReplicas(st replication.Status) (connected []replication.ReplicaStatus) {
	if st.Primary != nil {
		return nil // it only knows of them
	}
	for _, r := range st.Replicas {
		if r.State != replication.StateOffline {
			connected = append(connected, r)
		}
	}
	return connected
}

// cmdWait waits until enough replicas have everything written so far, on whichever
// connection.
func (c *conn) cmdWait(args [][]byte) {
	want, ok1 := parseInt(string(args[1]))
	ms, ok2 := parseInt(string(args[2]))
	switch {
	case !ok1 || !ok2:
		c.buf.fail(errNotInt)
		return
	case ms < 0:
		c.buf.fail("ERR timeout is negative")
		return
	case c.srv.isReplica():
		c.buf.fail("ERR WAIT cannot be used with replica instances.")
		return
	case c.srv.cfg.Replication == nil:
		c.buf.integer(0)
		return
	}
	timeout := maxWait
	if ms > 0 && ms < maxWait.Milliseconds() {
		timeout = time.Duration(ms) * time.Millisecond
	}
	c.flush()
	ctx, cancel := context.WithTimeout(c.srv.ctx, timeout)
	defer cancel()
	last := c.srv.store.Stats().LastSequence
	c.buf.integer(int64(c.srv.cfg.Replication.Wait(ctx, last, int(min(max(want, 0), 1<<20)))))
}

// cmdReplication is what Redis has no command for.
func (c *conn) cmdReplication(args [][]byte) {
	sub := strings.ToLower(string(args[1]))
	want := map[string]int{"status": 2, "forget": 3}[sub]
	switch {
	case want == 0:
		c.unknownSubcommand(args, "REPLICATION")
	case len(args) != want:
		c.wrongArity("replication|" + sub)
	case sub == "status":
		b, _ := json.Marshal(c.srv.replicationStatus()) // cannot fail for this type
		c.buf.bulk(b)
	case c.node() == nil:
	default:
		if err := c.srv.cfg.Replication.Forget(string(args[2])); err != nil {
			c.buf.fail("ERR " + replicationText(err))
			return
		}
		c.buf.simple("OK")
	}
}

// replicationInfo is the section of INFO that tools for Redis know.
func (s *Server) replicationInfo() string {
	var b strings.Builder
	field := func(name string, value any) { fmt.Fprintf(&b, "%s:%v\r\n", name, value) }
	b.WriteString("# Replication\r\n")
	st := s.replicationStatus()
	if p := st.Primary; p != nil {
		host, port, _ := net.SplitHostPort(p.Addr)
		field("role", "slave")
		field("master_host", host)
		field("master_port", port)
		link, sinceContact, copying := "down", int64(-1), 0
		if p.State == replication.StateFollowing {
			link = "up"
		}
		if p.State == replication.StateCopying {
			copying = 1
		}
		if !p.LastContact.IsZero() {
			sinceContact = int64(time.Since(p.LastContact).Seconds())
		}
		field("master_link_status", link)
		field("master_last_io_seconds_ago", sinceContact)
		field("master_sync_in_progress", copying)
		field("slave_repl_offset", st.Sequence)
		field("slave_read_only", 1)
		field("replica_loaded", p.Loaded)
		field("replica_lag_seconds", fmt.Sprintf("%.3f", p.LagSeconds))
		if p.Error != "" {
			field("master_link_error", strings.Join(strings.Fields(p.Error), " "))
		}
	} else {
		field("role", "master")
	}
	connected := connectedReplicas(st)
	field("connected_slaves", len(connected))
	for i, r := range connected {
		host, port, _ := net.SplitHostPort(r.Addr)
		state := "online"
		if r.State == replication.StateCopying {
			state = "send_bulk"
		}
		field(fmt.Sprint("slave", i), fmt.Sprintf("ip=%s,port=%s,state=%s,offset=%d,lag=0", host, port, state, r.Sequence))
	}
	field("master_replid", st.Epoch)
	field("master_repl_offset", st.Sequence)
	field("replication_term", st.Term)
	field("known_replicas", len(st.Replicas))
	return b.String()
}

func (s *Server) replicationMetrics(gauge, counter func(name, help string, value any), series func(kind, name, help string, values map[string]any)) {
	st := s.replicationStatus()
	if st.Node == "" {
		return
	}
	is := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	gauge("replica", "1 on a replica, 0 on a primary.", is(st.Primary != nil))
	gauge("replication_term", "Goes up with each promotion.", st.Term)
	gauge("replication_highest_term", "Highest term this node has heard of. On a primary, more than its own means that it has been replaced.", st.HighestTerm)
	if p := st.Primary; p != nil {
		gauge("replica_link_up", "1 while the replica receives what is written on the primary.", is(p.State == replication.StateFollowing))
		gauge("replica_loaded", "1 once the replica has data to serve.", is(p.Loaded))
		gauge("replica_lag_seconds", "How long ago the replica last had everything.", p.LagSeconds)
		counter("replica_copies_total", "Copies of the whole database received since the start.", p.Copies)
		return
	}
	gauge("replicas_connected", "Connected replicas.", len(connectedReplicas(st)))
	gauge("replicas_known", "Replicas that have ever connected and were not forgotten.", len(st.Replicas))
	behind, up := make(map[string]any), make(map[string]any)
	for _, r := range st.Replicas {
		labels := fmt.Sprintf("{node=%s,name=%s}", labelValue(r.Node), labelValue(r.Name))
		behind[labels], up[labels] = r.Behind, is(r.State == replication.StateFollowing)
	}
	series("gauge", "replica_up", "1 while the replica receives what is written here.", up)
	series("gauge", "replica_behind", "Operations that the replica has not confirmed.", behind)
}

// HTTP.

func (s *Server) handleReplication(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.replicationStatus())
}

// handleRole changes the role of the node: with {"primary": "host:port"} it follows
// that one, with {"primary": ""} it is promoted.
func (s *Server) handleRole(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Primary *string `json:"primary"`
	}
	if !s.replicationRequest(w, r, &payload) {
		return
	}
	if payload.Primary == nil {
		writeError(w, http.StatusBadRequest, `"primary" is missing: the address of the node to follow, or "" to promote this one`)
		return
	}
	addr := *payload.Primary
	if addr != "" {
		host, port, err := net.SplitHostPort(addr)
		var ok bool
		if addr, ok = parseReplicaOf(host, port); err != nil || !ok || addr == "" {
			writeError(w, http.StatusBadRequest, `"primary" must be host:port`)
			return
		}
	}
	if err := s.changeRole(addr); err != nil {
		writeError(w, http.StatusInternalServerError, replicationText(err))
		return
	}
	s.handleReplication(w, r)
}

func (s *Server) handleForget(w http.ResponseWriter, r *http.Request) {
	var payload struct {
		Node string `json:"node"`
	}
	if !s.replicationRequest(w, r, &payload) {
		return
	}
	switch err := s.cfg.Replication.Forget(payload.Node); {
	case errors.Is(err, replication.ErrUnknownReplica):
		writeError(w, http.StatusNotFound, replicationText(err))
	case errors.Is(err, replication.ErrConnected):
		writeError(w, http.StatusConflict, replicationText(err))
	case err != nil:
		writeError(w, http.StatusInternalServerError, replicationText(err))
	default:
		s.handleReplication(w, r)
	}
}

// replicationRequest decodes the body into payload. It returns false if the request
// has been answered.
func (s *Server) replicationRequest(w http.ResponseWriter, r *http.Request, payload any) bool {
	if s.cfg.Replication == nil {
		writeError(w, http.StatusNotFound, strings.TrimPrefix(errReplicationOff, "ERR "))
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
	if err := json.NewDecoder(r.Body).Decode(payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload")
		return false
	}
	return true
}
