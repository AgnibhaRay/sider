package server

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// command describes one RESP command the way Redis does: arity counts the name
// and is negative for a minimum; first, last and step locate the keys.
type command struct {
	name              string
	arity             int
	flags             string
	first, last, step int
	run               func(c *conn, args [][]byte)
	// Instead of run, for commands that are one operation of the engine: plan fills
	// in op and returns what turns the result into a reply. If it returns nil it has
	// left an error in c.buf.
	plan func(c *conn, args [][]byte, op *engine.Op) replyFunc

	label string // for metrics and events
}

const (
	errSyntax     = "ERR syntax error"
	errNotInt     = "ERR value is not an integer or out of range"
	errWrongPass  = "WRONGPASS invalid username-password pair or user is disabled."
	errNoAuth     = "NOAUTH Authentication required."
	errHelloAuth  = "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time"
	maxReplyBytes = 256 << 20
)

var respCommands map[string]*command

func init() { // not a literal: COMMAND refers to the table
	respCommands = make(map[string]*command)
	for _, cmd := range []command{
		{"auth", -2, "noauth", 0, 0, 0, (*conn).cmdAuth, nil, ""},
		{"hello", -1, "noauth", 0, 0, 0, (*conn).cmdHello, nil, ""},
		{"ping", -1, "fast", 0, 0, 0, (*conn).cmdPing, nil, ""},
		{"echo", 2, "fast", 0, 0, 0, func(c *conn, a [][]byte) { c.buf.bulk(a[1]) }, nil, ""},
		{"quit", -1, "noauth", 0, 0, 0, func(c *conn, _ [][]byte) { c.buf.simple("OK"); c.quit = true }, nil, ""},
		{"select", 2, "fast", 0, 0, 0, (*conn).cmdSelect, nil, ""},
		{"client", -2, "admin", 0, 0, 0, (*conn).cmdClient, nil, ""},
		{"command", -1, "loading", 0, 0, 0, (*conn).cmdCommand, nil, ""},
		{"info", -1, "loading", 0, 0, 0, func(c *conn, _ [][]byte) {
			c.buf.bulkString(c.srv.info() + "\r\n" + c.srv.replicationInfo())
		}, nil, ""},
		{"dbsize", 1, "readonly", 0, 0, 0, (*conn).cmdDBSize, nil, ""},
		{"get", 2, "readonly", 1, 1, 1, nil, planRead(replyEntry), ""},
		{"set", -3, "write", 1, 1, 1, nil, (*conn).planSet, ""},
		{"setnx", 3, "write", 1, 1, 1, nil, func(_ *conn, a [][]byte, op *engine.Op) replyFunc {
			op.Kind, op.Key, op.Value, op.Set = engine.OpSet, string(a[1]), a[2], engine.SetOptions{NX: true}
			return replyWasSet
		}, ""},
		{"setex", 4, "write", 1, 1, 1, nil, planSetWithTTL("setex", time.Second), ""},
		{"psetex", 4, "write", 1, 1, 1, nil, planSetWithTTL("psetex", time.Millisecond), ""},
		{"mget", -2, "readonly", 1, -1, 1, (*conn).cmdMGet, nil, ""},
		{"mset", -3, "write", 1, -1, 2, nil, (*conn).planMSet, ""},
		{"del", -2, "write", 1, -1, 1, nil, (*conn).planDel, ""},
		{"unlink", -2, "write", 1, -1, 1, nil, (*conn).planDel, ""},
		{"delifeq", 3, "write", 1, 1, 1, nil, func(_ *conn, a [][]byte, op *engine.Op) replyFunc {
			op.Kind, op.Key, op.Value = engine.OpDeleteIfEqual, string(a[1]), a[2]
			return replyBool
		}, ""},
		{"exists", -2, "readonly", 1, -1, 1, (*conn).cmdExists, nil, ""},
		{"expire", -3, "write", 1, 1, 1, nil, planExpire("expire", time.Second, false), ""},
		{"pexpire", -3, "write", 1, 1, 1, nil, planExpire("pexpire", time.Millisecond, false), ""},
		{"expireat", -3, "write", 1, 1, 1, nil, planExpire("expireat", time.Second, true), ""},
		{"pexpireat", -3, "write", 1, 1, 1, nil, planExpire("pexpireat", time.Millisecond, true), ""},
		{"persist", 2, "write", 1, 1, 1, nil, func(_ *conn, a [][]byte, op *engine.Op) replyFunc {
			op.Kind, op.Key = engine.OpPersist, string(a[1])
			return replyBool
		}, ""},
		{"ttl", 2, "readonly", 1, 1, 1, nil, planRead(replyTTL(time.Second)), ""},
		{"pttl", 2, "readonly", 1, 1, 1, nil, planRead(replyTTL(time.Millisecond)), ""},
		{"incr", 2, "write", 1, 1, 1, nil, func(_ *conn, a [][]byte, op *engine.Op) replyFunc { return planIncr(op, a[1], 1) }, ""},
		{"decr", 2, "write", 1, 1, 1, nil, func(_ *conn, a [][]byte, op *engine.Op) replyFunc { return planIncr(op, a[1], -1) }, ""},
		{"incrby", 3, "write", 1, 1, 1, nil, (*conn).planIncrBy, ""},
		{"decrby", 3, "write", 1, 1, 1, nil, (*conn).planDecrBy, ""},
		{"strlen", 2, "readonly", 1, 1, 1, nil, planRead(replyStrlen), ""},
		{"type", 2, "readonly", 1, 1, 1, nil, planRead(replyType), ""},
		{"keys", 2, "readonly", 0, 0, 0, (*conn).cmdKeys, nil, ""},
		{"scan", -2, "readonly", 0, 0, 0, (*conn).cmdScan, nil, ""},
		{"subscribe", -2, "pubsub", 0, 0, 0, (*conn).cmdSubscribe, nil, ""},
		{"unsubscribe", -1, "pubsub", 0, 0, 0, (*conn).cmdUnsubscribe, nil, ""},
		{"publish", 3, "pubsub", 0, 0, 0, func(c *conn, a [][]byte) {
			c.buf.integer(int64(c.srv.broker.publish(string(a[1]), string(a[2]))))
		}, nil, ""},
		{"clear", 2, "write", 0, 0, 0, (*conn).cmdClear, nil, ""},
		{"compact", 1, "admin", 0, 0, 0, func(c *conn, _ [][]byte) { c.srv.startCompaction(); c.buf.simple("OK") }, nil, ""},
		{"backup", -1, "admin", 0, 0, 0, (*conn).cmdBackup, nil, ""},
		{"replicaof", 3, "admin", 0, 0, 0, (*conn).cmdReplicaOf, nil, ""},
		{"slaveof", 3, "admin", 0, 0, 0, (*conn).cmdReplicaOf, nil, ""},
		{"role", 1, "fast", 0, 0, 0, (*conn).cmdRole, nil, ""},
		{"wait", 3, "blocking", 0, 0, 0, (*conn).cmdWait, nil, ""},
		{"replication", -2, "admin", 0, 0, 0, (*conn).cmdReplication, nil, ""},
		{"replicate", -2, "admin", 0, 0, 0, (*conn).cmdReplicate, nil, ""}, // sent by replicas
	} {
		cmd.label = strings.ToUpper(cmd.name)
		respCommands[cmd.name] = &cmd
	}
}

// execRESP runs one command and sends the reply, unless it can wait for more of
// the pipeline.
func (c *conn) execRESP(args [][]byte) {
	cmd := findCommand(args[0])
	batched := c.batched(cmd)
	if !batched {
		if c.commit(); c.quit {
			return
		}
	}
	// Commands follow each other so closely that the end of one is the start of the
	// next. The clock is a good part of the cost of a small command.
	if c.now.IsZero() {
		c.now = time.Now()
	}
	name, key := "unknown", ""
	if cmd != nil {
		name = cmd.name
		if cmd.first == 1 && len(args) > 1 && c.srv.hub.viewers.Load() > 0 {
			key = string(args[1])
		}
	}

	op := &c.op
	if batched {
		op = c.batch.next()
	}
	*op = engine.Op{}
	c.buf = c.buf[:0]
	var reply replyFunc
	completed := false
	func() {
		defer c.srv.recovered("RESP command", name)
		reply = c.dispatch(cmd, args, op)
		if reply != nil && !batched {
			op.Entry, op.Err = c.srv.store.View(op.Key)
			reply(c, op)
		}
		completed = true
	}()
	if !completed {
		c.buf = c.buf[:0]
		c.buf.fail("ERR internal error")
		c.quit = true
	}

	s := step{reply: reply, cmd: name, key: key, start: c.now}
	if cmd != nil {
		s.cmd = cmd.label
	}
	if !batched {
		c.now = time.Now()
		c.finish(&s)
		return
	}
	if reply == nil {
		s.text, *op = bytes.Clone(c.buf), engine.Op{}
	}
	c.batch.add(s, args)
}

// dispatch runs a command, or returns the reply to op, which is still to be run.
func (c *conn) dispatch(cmd *command, args [][]byte, op *engine.Op) replyFunc {
	switch {
	case cmd == nil:
		c.unknownCommand(args)
	case cmd.arity > 0 && len(args) != cmd.arity || len(args) < -cmd.arity:
		c.wrongArity(cmd.name)
	case !c.authed && cmd.flags != "noauth" && cmd.name != "ping":
		c.buf.fail(errNoAuth)
	case c.subscribed() && !slices.Contains([]string{"subscribe", "unsubscribe", "ping", "quit"}, cmd.name):
		c.buf.fail("ERR Can't execute '" + cmd.name + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")
	case cmd.plan != nil:
		return cmd.plan(c, args, op)
	default:
		cmd.run(c, args)
	}
	return nil
}

func (c *conn) subscribed() bool { return c.sub != nil && c.srv.subscriptionCount(c.sub) > 0 }

func (c *conn) wrongArity(name string) {
	c.buf.fail("ERR wrong number of arguments for '" + name + "' command")
}

// findCommand returns nil if there is no such command.
func findCommand(name []byte) *command {
	var lower [16]byte // longer than any name
	if len(name) > len(lower) {
		return nil
	}
	for i, ch := range name {
		if 'A' <= ch && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		lower[i] = ch
	}
	return respCommands[string(lower[:len(name)])]
}

func (c *conn) unknownCommand(args [][]byte) {
	clip := func(b []byte) string { return string(b[:min(len(b), 128)]) }
	var b strings.Builder
	fmt.Fprintf(&b, "ERR unknown command '%s'", clip(args[0]))
	if len(args) > 1 {
		b.WriteString(", with args beginning with: ")
	}
	for _, arg := range args[1:] {
		if b.Len() > 192 {
			break
		}
		fmt.Fprintf(&b, "'%s' ", clip(arg))
	}
	c.buf.fail(b.String())
}

// check reports whether a store call succeeded, replying with the error if not.
func (c *conn) check(err error) bool {
	switch {
	case err == nil:
		return true
	case errors.Is(err, engine.ErrReplica):
		c.buf.fail(errOnReplica)
	case errors.Is(err, engine.ErrLoading):
		c.buf.fail(errNotLoaded)
	default:
		c.buf.fail("ERR " + c.srv.errText(err))
	}
	return false
}

// lookup is View with missing keys reported as found == false. A real failure has
// been replied to when ok is false.
func (c *conn) lookup(key []byte) (entry engine.Entry, found, ok bool) {
	entry, err := c.srv.store.View(string(key))
	if absent(err) {
		return engine.Entry{}, false, true
	}
	return entry, err == nil, c.check(err)
}

// Connection commands.

func (c *conn) cmdAuth(args [][]byte) {
	switch {
	case len(args) > 3:
		c.buf.fail(errSyntax)
	case len(args) == 2 && c.srv.cfg.AuthToken == "":
		c.buf.fail("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?")
	case len(args) == 2:
		if c.login("default", string(args[1])) {
			c.buf.simple("OK")
		}
	case c.login(string(args[1]), string(args[2])):
		c.buf.simple("OK")
	}
}

func (c *conn) login(user, token string) bool {
	if !c.srv.authorized(token) || user != "default" {
		c.buf.fail(errWrongPass)
		return false
	}
	c.authenticated()
	return true
}

// cmdHello never switches to RESP3. Most clients fall back on NOPROTO.
func (c *conn) cmdHello(args [][]byte) {
	if len(args) > 1 {
		proto, ok := parseInt(string(args[1]))
		if !ok {
			c.buf.fail("ERR Protocol version is not an integer or out of range")
			return
		}
		if proto != 2 {
			c.buf.fail("NOPROTO unsupported protocol version")
			return
		}
	}
	name, setName := "", false
	for i := 2; i < len(args); {
		left := len(args) - i - 1
		switch option := strings.ToUpper(string(args[i])); {
		case option == "AUTH" && left >= 2:
			if !c.login(string(args[i+1]), string(args[i+2])) {
				return
			}
			i += 3
		case option == "SETNAME" && left >= 1:
			name, setName = string(args[i+1]), true
			if !validClientName(name) {
				c.buf.fail(errClientName)
				return
			}
			i += 2
		default:
			c.buf.fail("ERR Syntax error in HELLO option '" + option + "'")
			return
		}
	}
	if !c.authed {
		c.buf.fail(errHelloAuth)
		return
	}
	if setName {
		c.name = name
	}
	c.buf.array(14)
	c.buf.bulkString("server")
	c.buf.bulkString("sider")
	c.buf.bulkString("version")
	c.buf.bulkString(c.srv.cfg.Version)
	c.buf.bulkString("proto")
	c.buf.integer(2)
	c.buf.bulkString("id")
	c.buf.integer(int64(c.id))
	c.buf.bulkString("mode")
	c.buf.bulkString("standalone")
	c.buf.bulkString("role")
	if c.srv.isReplica() {
		c.buf.bulkString("replica")
	} else {
		c.buf.bulkString("master")
	}
	c.buf.bulkString("modules")
	c.buf.array(0)
}

func (c *conn) cmdPing(args [][]byte) {
	if len(args) > 2 {
		c.wrongArity("ping")
		return
	}
	if c.subscribed() {
		c.buf.array(2)
		c.buf.bulkString("pong")
		c.buf.bulk(bytes.Join(args[1:], nil))
	} else if len(args) == 2 {
		c.buf.bulk(args[1])
	} else {
		c.buf.simple("PONG")
	}
}

func (c *conn) cmdSelect(args [][]byte) {
	db, ok := parseInt(string(args[1]))
	switch {
	case !ok:
		c.buf.fail(errNotInt)
	case db != 0:
		c.buf.fail("ERR DB index is out of range")
	default:
		c.buf.simple("OK")
	}
}

const errClientName = "ERR Client names cannot contain spaces, newlines or special characters."

func validClientName(name string) bool {
	return !strings.ContainsFunc(name, func(r rune) bool { return r < '!' || r > '~' })
}

func (c *conn) cmdClient(args [][]byte) {
	sub := strings.ToLower(string(args[1]))
	want := map[string]int{"id": 2, "getname": 2, "info": 2, "setname": 3, "setinfo": 4}[sub]
	if want == 0 {
		c.unknownSubcommand(args, "CLIENT")
		return
	}
	if len(args) != want {
		c.wrongArity("client|" + sub)
		return
	}
	switch sub {
	case "id":
		c.buf.integer(int64(c.id))
	case "getname":
		if c.name == "" {
			c.buf.null()
		} else {
			c.buf.bulkString(c.name)
		}
	case "info":
		c.buf.bulkString(fmt.Sprintf("id=%d addr=%s laddr=%s name=%s db=0 resp=2\n",
			c.id, c.peer, c.raw.LocalAddr(), c.name))
	case "setname":
		if name := string(args[2]); validClientName(name) {
			c.name = name
			c.buf.simple("OK")
		} else {
			c.buf.fail(errClientName)
		}
	case "setinfo":
		// Library name and version; accepted because clients send it on connect.
		c.buf.simple("OK")
	}
}

func (c *conn) unknownSubcommand(args [][]byte, parent string) {
	c.buf.fail(fmt.Sprintf("ERR unknown subcommand '%.128s'. Try %s HELP.", args[1], parent))
}

func (c *conn) cmdCommand(args [][]byte) {
	names := make([]string, 0, len(respCommands))
	for name := range respCommands {
		names = append(names, name)
	}
	slices.Sort(names)
	if len(args) == 1 {
		c.buf.array(len(names))
		for _, name := range names {
			c.describe(respCommands[name])
		}
		return
	}
	switch strings.ToLower(string(args[1])) {
	case "count":
		if len(args) != 2 {
			c.wrongArity("command|count")
			return
		}
		c.buf.integer(int64(len(names)))
	case "docs":
		c.buf.array(0)
	case "list":
		c.buf.array(len(names))
		for _, name := range names {
			c.buf.bulkString(name)
		}
	case "info":
		c.buf.array(len(args) - 2)
		for _, arg := range args[2:] {
			c.describe(respCommands[strings.ToLower(string(arg))])
		}
	default:
		c.unknownSubcommand(args, "COMMAND")
	}
}

func (c *conn) describe(cmd *command) {
	if cmd == nil {
		c.buf = append(c.buf, "*-1\r\n"...)
		return
	}
	c.buf.array(6)
	c.buf.bulkString(cmd.name)
	c.buf.integer(int64(cmd.arity))
	c.buf.array(1)
	c.buf.simple(cmd.flags)
	c.buf.integer(int64(cmd.first))
	c.buf.integer(int64(cmd.last))
	c.buf.integer(int64(cmd.step))
}

// Reads.

func (c *conn) cmdDBSize([][]byte) {
	c.flush()
	if n, err := c.srv.store.Count(""); c.check(err) {
		c.buf.integer(int64(n))
	}
}

func (c *conn) bulkOrNull(value []byte, found bool) {
	if found {
		c.buf.bulk(value)
	} else {
		c.buf.null()
	}
}

func (c *conn) cmdMGet(args [][]byte) {
	start := len(c.buf)
	c.buf.array(len(args) - 1)
	for _, key := range args[1:] {
		entry, err := c.srv.store.View(string(key))
		if err != nil && !absent(err) {
			c.buf = c.buf[:start]
			c.check(err)
			return
		}
		if len(c.buf)+len(entry.Value) > maxReplyBytes {
			c.buf = c.buf[:start]
			c.buf.fail("ERR reply too large; request fewer keys")
			return
		}
		c.bulkOrNull(entry.Value, err == nil)
	}
}

func (c *conn) cmdExists(args [][]byte) {
	n := int64(0)
	for _, key := range args[1:] { // a repeated key counts each time
		_, found, ok := c.lookup(key)
		if !ok {
			return
		}
		if found {
			n++
		}
	}
	c.buf.integer(n)
}

func (c *conn) cmdKeys(args [][]byte) {
	c.flush()
	pattern := string(args[1])
	prefix, after := literalPrefix(pattern), ""
	var keys []string
	size := 0
	for {
		page, next, err := c.srv.store.Scan(engine.ScanOptions{Prefix: prefix, After: after, Limit: 1000, KeysOnly: true})
		if !c.check(err) {
			return
		}
		for _, entry := range page {
			if globMatch(pattern, entry.Key) {
				keys = append(keys, entry.Key)
				size += len(entry.Key)
			}
		}
		if size > maxReplyBytes {
			c.buf.fail("ERR reply too large; use SCAN")
			return
		}
		if next == "" {
			break
		}
		after = next
	}
	c.buf.array(len(keys))
	for _, key := range keys {
		c.buf.bulkString(key)
	}
}

// cmdScan examines up to COUNT keys in key order. Every key present for the
// whole scan is returned exactly once. See cursorTable for the cursors.
func (c *conn) cmdScan(args [][]byte) {
	const maxCount = 10000
	id, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		c.buf.fail("ERR invalid cursor")
		return
	}
	pattern, count, wanted := "*", int64(10), true
	for i := 2; i < len(args); i += 2 {
		if i+1 == len(args) {
			c.buf.fail(errSyntax)
			return
		}
		value := string(args[i+1])
		switch strings.ToUpper(string(args[i])) {
		case "MATCH":
			pattern = value
		case "COUNT":
			n, ok := parseInt(value)
			if !ok {
				c.buf.fail(errNotInt)
				return
			}
			if n < 1 {
				c.buf.fail(errSyntax)
				return
			}
			count = min(n, maxCount)
		case "TYPE":
			wanted = strings.EqualFold(value, "string")
		default:
			c.buf.fail(errSyntax)
			return
		}
	}
	after := ""
	if id != 0 {
		var ok bool
		if after, ok = c.srv.scans.resolve(id); !ok {
			c.buf.fail("ERR invalid cursor: it has expired, restart the scan from 0")
			return
		}
	}

	var keys []string
	next := uint64(0)
	if wanted { // every key is a string
		page, more, err := c.srv.store.Scan(engine.ScanOptions{
			Prefix: literalPrefix(pattern), After: after, Limit: int(count), KeysOnly: true,
		})
		if !c.check(err) {
			return
		}
		for _, entry := range page {
			if globMatch(pattern, entry.Key) {
				keys = append(keys, entry.Key)
			}
		}
		if more != "" {
			next = c.srv.scans.create(id, more)
		}
	}
	c.buf.array(2)
	c.buf.bulkString(strconv.FormatUint(next, 10))
	c.buf.array(len(keys))
	for _, key := range keys {
		c.buf.bulkString(key)
	}
}

// Commands that are one operation of the engine. See pipeline.go for the replies.

func planRead(reply replyFunc) func(*conn, [][]byte, *engine.Op) replyFunc {
	return func(_ *conn, args [][]byte, op *engine.Op) replyFunc {
		op.Kind, op.Key = engine.OpGet, string(args[1])
		return reply
	}
}

type setRequest struct {
	opts engine.SetOptions
	get  bool
}

// parseSet parses the options after SET key value. Any combination Redis
// rejects is a syntax error.
func parseSet(args [][]byte) (req setRequest, problem string) {
	hasExpiry := false
	for i := 0; i < len(args); i++ {
		option := strings.ToUpper(string(args[i]))
		conditional := req.opts.NX || req.opts.XX || req.opts.IfEqual != nil
		switch option {
		case "NX", "XX":
			if option == "NX" && (req.opts.XX || req.opts.IfEqual != nil) ||
				option == "XX" && (req.opts.NX || req.opts.IfEqual != nil) {
				return req, errSyntax
			}
			req.opts.NX = option == "NX"
			req.opts.XX = option == "XX"
		case "GET":
			req.get = true
		case "KEEPTTL":
			if hasExpiry {
				return req, errSyntax
			}
			req.opts.KeepTTL = true
		case "IFEQ":
			if conditional || i+1 == len(args) {
				return req, errSyntax
			}
			i++
			value := args[i] // args itself does not last until the command is run
			req.opts.IfEqual = &value
		case "EX", "PX", "EXAT", "PXAT":
			if hasExpiry || req.opts.KeepTTL || i+1 == len(args) {
				return req, errSyntax
			}
			i++
			hasExpiry = true
			unit := time.Second
			if option[0] == 'P' {
				unit = time.Millisecond
			}
			// Later syntax errors take precedence, as in Redis.
			if problem == "" {
				req.opts.TTL, problem = parseTTL(args[i], "set", unit, strings.HasSuffix(option, "AT"))
			}
		default:
			return req, errSyntax
		}
	}
	return req, problem
}

// parseTTL parses a positive expiry. An absolute time already past gives a TTL
// so short that the value is written and gone at once, which is what Redis does.
func parseTTL(arg []byte, cmd string, unit time.Duration, absolute bool) (ttl time.Duration, problem string) {
	n, ok := parseInt(string(arg))
	if !ok {
		return 0, errNotInt
	}
	now := time.Now()
	at, ok := expiresAt(n, unit, absolute, now)
	if n <= 0 || !ok {
		return 0, "ERR invalid expire time in '" + cmd + "' command"
	}
	return max(at.Sub(now), 1), ""
}

func (c *conn) planSet(args [][]byte, op *engine.Op) replyFunc {
	req, problem := parseSet(args[3:])
	if problem != "" {
		c.buf.fail(problem)
		return nil
	}
	op.Kind, op.Key, op.Value, op.Set, op.ReturnOld = engine.OpSet, string(args[1]), args[2], req.opts, req.get
	if req.get {
		return replyOldValue
	}
	return replyWritten
}

func planSetWithTTL(cmd string, unit time.Duration) func(*conn, [][]byte, *engine.Op) replyFunc {
	return func(c *conn, args [][]byte, op *engine.Op) replyFunc {
		ttl, problem := parseTTL(args[2], cmd, unit, false)
		if problem != "" {
			c.buf.fail(problem)
			return nil
		}
		op.Kind, op.Key, op.Value, op.Set.TTL = engine.OpSet, string(args[1]), args[3], ttl
		return replyDone
	}
}

func (c *conn) planMSet(args [][]byte, op *engine.Op) replyFunc {
	if len(args)%2 == 0 {
		c.wrongArity("mset")
		return nil
	}
	op.Kind, op.Pairs = engine.OpPutAll, make([]engine.KeyValue, 0, len(args)/2)
	for i := 1; i < len(args); i += 2 {
		op.Pairs = append(op.Pairs, engine.KeyValue{Key: string(args[i]), Value: args[i+1]})
	}
	return replyDone
}

func (c *conn) planDel(args [][]byte, op *engine.Op) replyFunc {
	op.Kind, op.Keys = engine.OpDelete, make([]string, 0, len(args)-1)
	for _, key := range args[1:] {
		// A key that cannot exist must not fail the deletion of the others.
		if len(key) > 0 && len(key) <= c.srv.cfg.MaxKeyBytes {
			op.Keys = append(op.Keys, string(key))
		}
	}
	return replyNumber
}

func planExpire(cmd string, unit time.Duration, absolute bool) func(*conn, [][]byte, *engine.Op) replyFunc {
	return func(c *conn, args [][]byte, op *engine.Op) replyFunc {
		n, ok := parseInt(string(args[2]))
		if !ok {
			c.buf.fail(errNotInt)
			return nil
		}
		if len(args) > 3 {
			c.buf.fail(fmt.Sprintf("ERR Unsupported option %.128s", args[3]))
			return nil
		}
		at, ok := expiresAt(n, unit, absolute, time.Now())
		if !ok {
			c.buf.fail("ERR invalid expire time in '" + cmd + "' command")
			return nil
		}
		op.Kind, op.Key, op.At = engine.OpExpire, string(args[1]), at
		return replyBool
	}
}

func planIncr(op *engine.Op, key []byte, delta int64) replyFunc {
	op.Kind, op.Key, op.Delta = engine.OpIncr, string(key), delta
	return replyNumber
}

func (c *conn) planIncrBy(args [][]byte, op *engine.Op) replyFunc {
	delta, ok := parseInt(string(args[2]))
	if !ok {
		c.buf.fail(errNotInt)
		return nil
	}
	return planIncr(op, args[1], delta)
}

func (c *conn) planDecrBy(args [][]byte, op *engine.Op) replyFunc {
	delta, ok := parseInt(string(args[2]))
	switch {
	case !ok:
		c.buf.fail(errNotInt)
	case delta == -delta && delta != 0: // the smallest int64 has no negation
		c.buf.fail("ERR decrement would overflow")
	default:
		return planIncr(op, args[1], -delta)
	}
	return nil
}

// cmdClear deletes every key with the prefix; an empty prefix clears everything.
func (c *conn) cmdClear(args [][]byte) {
	c.flush()
	if n, err := c.srv.store.ClearPrefix(string(args[1])); c.check(err) {
		c.buf.integer(int64(n))
	}
}

// cmdBackup replies with the name once the backup is durable. Only this
// connection waits for it.
func (c *conn) cmdBackup(args [][]byte) {
	if len(args) > 2 {
		c.wrongArity("backup")
		return
	}
	name := newBackupName(time.Now())
	if len(args) == 2 {
		name = string(args[1])
	}
	c.flush()
	if c.check(c.srv.backup(name)) {
		c.buf.bulkString(name)
	}
}

// Pub/sub. Confirmations go straight to the subscriber's queue.

func (c *conn) cmdSubscribe(args [][]byte) {
	sub := c.subscriber(true)
	for _, arg := range args[1:] {
		channel := string(arg)
		c.srv.broker.subscribe(sub, channel, subscriptionReply("subscribe", channel))
	}
}

func (c *conn) cmdUnsubscribe(args [][]byte) {
	var channels []string
	for _, arg := range args[1:] {
		channels = append(channels, string(arg))
	}
	if len(args) == 1 && c.sub != nil {
		channels = c.srv.broker.subscriptions(c.sub)
	}
	if len(channels) == 0 {
		c.buf.array(3)
		c.buf.bulkString("unsubscribe")
		c.buf.null()
		c.buf.integer(0)
		return
	}
	sub := c.subscriber(true)
	for _, channel := range channels {
		c.srv.broker.unsubscribe(sub, channel, subscriptionReply("unsubscribe", channel))
	}
}

func subscriptionReply(kind, channel string) func(int) []byte {
	return func(count int) []byte {
		var b respBuf
		b.array(3)
		b.bulkString(kind)
		b.bulkString(channel)
		b.integer(int64(count))
		return b
	}
}
