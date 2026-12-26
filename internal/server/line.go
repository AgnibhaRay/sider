package server

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// lineSession is the state of one line-protocol client. conn is nil for commands
// that arrive over HTTP, which therefore cannot subscribe.
type lineSession struct {
	addr   string
	authed bool
	conn   *conn
}

// lineResult is the outcome of one line command.
type lineResult struct {
	reply  string
	silent bool // no reply (blank input, or already queued by the broker)
	status string
	key    string
	tier   string
}

func lineError(msg string) lineResult { return lineResult{reply: "ERR " + msg, status: "ERR"} }

func (s *Server) lineFailure(err error, key string) lineResult {
	r := lineError(s.errText(err))
	r.key = key
	return r
}

// execLine runs one command. ok is false if the client gets no reply here.
func (s *Server) execLine(session *lineSession, line string) (reply string, ok bool) {
	line = strings.TrimSpace(line)
	if line == "" {
		return "", false
	}
	start := time.Now()
	verb, _, _ := strings.Cut(line, " ")
	cmd := strings.ToUpper(verb)
	res := lineError("internal error") // reported if the command panics
	func() {
		defer s.recovered("line command", s.stats.label(cmd))
		res = s.runLine(session, cmd, line)
	}()
	if res.status == "" {
		res.status = "OK"
	}
	s.observe(cmd, session.addr, res.key, res.status, res.tier, time.Since(start))
	return res.reply, !res.silent
}

// runLine implements the v2.1 commands. Arguments are split at single spaces and
// the last one keeps any further spaces, so "PUT k  v" stores " v".
func (s *Server) runLine(session *lineSession, cmd, line string) lineResult {
	parts := strings.SplitN(line, " ", 3)
	if !session.authed && cmd != "AUTH" && cmd != "PING" {
		return lineResult{reply: "ERR NOAUTH Authentication required", status: "ERR NOAUTH"}
	}

	switch cmd {
	case "AUTH":
		if len(parts) < 2 {
			return lineError("Usage: AUTH <password>")
		}
		if !s.authorized(parts[1]) {
			return lineResult{reply: "ERR invalid password", status: "ERR AUTH"}
		}
		session.authed = true
		if session.conn != nil {
			session.conn.authenticated()
		}
		return lineResult{reply: "OK", status: "AUTH OK"}

	case "PING":
		if len(parts) > 1 {
			return lineResult{reply: parts[1], silent: parts[1] == ""}
		}
		return lineResult{reply: "PONG"}

	case "PUT":
		if len(parts) < 3 {
			return lineError("Usage: PUT <key> <val>")
		}
		return s.linePut(parts[1], parts[2], 0)

	case "PUTEX":
		args := strings.SplitN(line, " ", 4)
		if len(args) < 4 {
			return lineError("Usage: PUTEX <key> <ttl-seconds> <val>")
		}
		now := time.Now()
		at, problem := lineExpiry(args[2], now)
		if problem != "" {
			return lineError(problem)
		}
		return s.linePut(args[1], args[3], at.Sub(now))

	case "GET":
		if len(parts) < 2 {
			return lineError("Usage: GET <key>")
		}
		return s.lineGet(session, parts[1])

	case "DEL":
		if len(parts) < 2 {
			return lineError("Usage: DEL <key>")
		}
		if _, err := s.store.Delete(parts[1]); err != nil && !absent(err) {
			return s.lineFailure(err, parts[1])
		}
		return lineResult{reply: "OK", key: parts[1], tier: "memtable"}

	case "EXPIRE":
		if len(parts) < 3 {
			return lineError("Usage: EXPIRE <key> <ttl-seconds>")
		}
		at, problem := lineExpiry(parts[2], time.Now())
		if problem != "" {
			return lineError(problem)
		}
		found, err := s.store.Expire(parts[1], at)
		if err != nil && !absent(err) {
			return s.lineFailure(err, parts[1])
		}
		reply := "0"
		if found {
			reply = "1"
		}
		return lineResult{reply: reply, key: parts[1], tier: "memtable"}

	case "TTL":
		if len(parts) < 2 {
			return lineError("Usage: TTL <key>")
		}
		entry, err := s.store.Get(parts[1])
		if absent(err) {
			return lineResult{reply: "-2", key: parts[1]}
		}
		if err != nil {
			return s.lineFailure(err, parts[1])
		}
		return lineResult{reply: strconv.FormatInt(ttlSeconds(entry), 10), key: parts[1]}

	case "CLEAR":
		// "CLEAR  x" (two spaces) names an empty prefix, which would delete
		// everything; v2.1 did that.
		if len(parts) < 2 || parts[1] == "" {
			return lineError("Usage: CLEAR <key-prefix>")
		}
		if session.conn != nil {
			session.conn.flush()
		}
		n, err := s.store.ClearPrefix(parts[1])
		if err != nil {
			return s.lineFailure(err, parts[1])
		}
		return lineResult{reply: "CLEARED " + strconv.Itoa(n), key: parts[1]}

	case "SUBSCRIBE", "UNSUBSCRIBE":
		if len(parts) < 2 {
			return lineError("Usage: " + cmd + " <channel>")
		}
		if session.conn == nil {
			return lineError(cmd + " is not available over HTTP; use a TCP connection")
		}
		s.lineSubscription(session.conn, cmd, parts[1])
		return lineResult{silent: true, key: parts[1]}

	case "PUBLISH":
		if len(parts) < 3 {
			return lineError("Usage: PUBLISH <channel> <message>")
		}
		n := s.broker.publish(parts[1], parts[2])
		return lineResult{reply: "PUBLISHED " + strconv.Itoa(n), key: parts[1]}

	case "COMPACT":
		s.startCompaction()
		return lineResult{reply: "OK Compact Started"}

	case "REPLICAOF":
		if len(parts) < 3 {
			return lineError("Usage: REPLICAOF <host> <port>, or REPLICAOF NO ONE")
		}
		if s.cfg.Replication == nil {
			return lineError(strings.TrimPrefix(errReplicationOff, "ERR "))
		}
		addr, ok := parseReplicaOf(parts[1], parts[2])
		if !ok {
			return lineError("invalid port")
		}
		if err := s.changeRole(addr); err != nil {
			return lineError(replicationText(err))
		}
		return lineResult{reply: "OK"}

	case "INFO":
		return lineResult{reply: s.info()}

	case "POST", "HOST:":
		// A web page can make a browser send an HTTP request here, with commands
		// in the body. Stop before reaching them.
		if session.conn != nil {
			s.log.Warn("closed a connection that speaks HTTP to the database port", "addr", session.addr)
			session.conn.quit = true
		}
	}
	return lineError("Unknown Command")
}

func (s *Server) linePut(key, value string, ttl time.Duration) lineResult {
	if err := s.store.Put(key, []byte(value), ttl); err != nil {
		return s.lineFailure(err, key)
	}
	return lineResult{reply: "OK", key: key, tier: "memtable"}
}

func (s *Server) lineGet(session *lineSession, key string) lineResult {
	entry, err := s.store.Get(key)
	if absent(err) {
		return lineResult{reply: "(nil)", key: key, tier: "none"}
	}
	if err != nil {
		return s.lineFailure(err, key)
	}
	value := string(entry.Value)
	// CR counts too: many line readers, Java's among them, end a line at it and
	// would take the rest of the value for the next reply. HTTP has no such limit.
	if session.conn != nil && strings.ContainsAny(value, "\r\n") {
		r := lineError("value contains a newline; read it over RESP")
		r.key = key
		return r
	}
	return lineResult{reply: value, key: key, tier: entry.Tier}
}

func (s *Server) lineSubscription(c *conn, cmd, channel string) {
	sub := c.subscriber(false)
	confirm := func(int) []byte { return fmt.Appendf(nil, "%sD %s\n", cmd, channel) }
	if cmd == "SUBSCRIBE" {
		s.broker.subscribe(sub, channel, confirm)
	} else {
		s.broker.unsubscribe(sub, channel, confirm)
	}
}

func lineExpiry(arg string, now time.Time) (at time.Time, problem string) {
	seconds, err := strconv.ParseInt(arg, 10, 64)
	if err != nil || seconds <= 0 {
		return time.Time{}, "TTL must be a positive integer"
	}
	at, ok := expiresAt(seconds, time.Second, false, now)
	if !ok {
		return time.Time{}, "TTL is too large"
	}
	return at, ""
}

// ttlSeconds is the v2.1 TTL: whole seconds left, rounded down, or -1.
func ttlSeconds(e engine.Entry) int64 {
	if e.ExpiresAt.IsZero() {
		return -1
	}
	return max(0, int64(time.Until(e.ExpiresAt)/time.Second))
}
