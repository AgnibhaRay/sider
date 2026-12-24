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
		{"auth", -2, "noauth", 0, 0, 0, (*conn).cmdAuth},
		{"hello", -1, "noauth", 0, 0, 0, (*conn).cmdHello},
		{"ping", -1, "fast", 0, 0, 0, (*conn).cmdPing},
		{"echo", 2, "fast", 0, 0, 0, func(c *conn, a [][]byte) { c.buf.bulk(a[1]) }},
		{"quit", -1, "noauth", 0, 0, 0, func(c *conn, _ [][]byte) { c.buf.simple("OK"); c.quit = true }},
		{"select", 2, "fast", 0, 0, 0, (*conn).cmdSelect},
		{"client", -2, "admin", 0, 0, 0, (*conn).cmdClient},
		{"command", -1, "loading", 0, 0, 0, (*conn).cmdCommand},
		{"info", -1, "loading", 0, 0, 0, func(c *conn, _ [][]byte) { c.buf.bulkString(c.srv.info()) }},
		{"dbsize", 1, "readonly", 0, 0, 0, (*conn).cmdDBSize},
		{"get", 2, "readonly", 1, 1, 1, (*conn).cmdGet},
		{"set", -3, "write", 1, 1, 1, (*conn).cmdSet},
		{"setnx", 3, "write", 1, 1, 1, (*conn).cmdSetNX},
		{"setex", 4, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.setWithTTL(a, "setex", time.Second) }},
		{"psetex", 4, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.setWithTTL(a, "psetex", time.Millisecond) }},
		{"mget", -2, "readonly", 1, -1, 1, (*conn).cmdMGet},
		{"mset", -3, "write", 1, -1, 2, (*conn).cmdMSet},
		{"del", -2, "write", 1, -1, 1, (*conn).cmdDel},
		{"unlink", -2, "write", 1, -1, 1, (*conn).cmdDel},
		{"delifeq", 3, "write", 1, 1, 1, (*conn).cmdDelIfEq},
		{"exists", -2, "readonly", 1, -1, 1, (*conn).cmdExists},
		{"expire", -3, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.expire(a, "expire", time.Second, false) }},
		{"pexpire", -3, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.expire(a, "pexpire", time.Millisecond, false) }},
		{"expireat", -3, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.expire(a, "expireat", time.Second, true) }},
		{"pexpireat", -3, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.expire(a, "pexpireat", time.Millisecond, true) }},
		{"persist", 2, "write", 1, 1, 1, (*conn).cmdPersist},
		{"ttl", 2, "readonly", 1, 1, 1, func(c *conn, a [][]byte) { c.ttl(a, time.Second) }},
		{"pttl", 2, "readonly", 1, 1, 1, func(c *conn, a [][]byte) { c.ttl(a, time.Millisecond) }},
		{"incr", 2, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.incrBy(a[1], 1) }},
		{"decr", 2, "write", 1, 1, 1, func(c *conn, a [][]byte) { c.incrBy(a[1], -1) }},
		{"incrby", 3, "write", 1, 1, 1, (*conn).cmdIncrBy},
		{"decrby", 3, "write", 1, 1, 1, (*conn).cmdDecrBy},
		{"strlen", 2, "readonly", 1, 1, 1, (*conn).cmdStrlen},
		{"type", 2, "readonly", 1, 1, 1, (*conn).cmdType},
		{"keys", 2, "readonly", 0, 0, 0, (*conn).cmdKeys},
		{"scan", -2, "readonly", 0, 0, 0, (*conn).cmdScan},
		{"subscribe", -2, "pubsub", 0, 0, 0, (*conn).cmdSubscribe},
		{"unsubscribe", -1, "pubsub", 0, 0, 0, (*conn).cmdUnsubscribe},
		{"publish", 3, "pubsub", 0, 0, 0, func(c *conn, a [][]byte) {
			c.buf.integer(int64(c.srv.broker.publish(string(a[1]), string(a[2]))))
		}},
		{"clear", 2, "write", 0, 0, 0, (*conn).cmdClear},
		{"compact", 1, "admin", 0, 0, 0, func(c *conn, _ [][]byte) { c.srv.startCompaction(); c.buf.simple("OK") }},
		{"backup", -1, "admin", 0, 0, 0, (*conn).cmdBackup},
	} {
		respCommands[cmd.name] = &cmd
	}
}

// execRESP runs one command and leaves the reply in c.buf.
func (c *conn) execRESP(args [][]byte) {
	start := time.Now()
	name := ""
	if len(args[0]) <= 32 {
		name = strings.ToLower(string(args[0]))
	}
	cmd := respCommands[name]
	completed := false
	func() {
		defer c.srv.recovered("RESP command " + name)
		c.dispatch(cmd, args)
		completed = true
	}()
	if !completed {
		c.buf = c.buf[:0]
		c.buf.fail("ERR internal error")
		c.quit = true
	}

	status, key := "OK", ""
	if len(c.buf) > 0 && c.buf[0] == '-' {
		status = "ERR"
		if code, _, _ := bytes.Cut(c.buf[1:], []byte(" ")); string(code) != "ERR" {
			status = "ERR " + string(code)
		}
	}
	if cmd != nil && cmd.first == 1 && len(args) > 1 {
		key = string(args[1])
	}
	c.srv.observe(strings.ToUpper(name), c.addr(), key, status, "", time.Since(start))
}

func (c *conn) dispatch(cmd *command, args [][]byte) {
	switch {
	case cmd == nil:
		c.unknownCommand(args)
	case cmd.arity > 0 && len(args) != cmd.arity || len(args) < -cmd.arity:
		c.wrongArity(cmd.name)
	case !c.authed && cmd.flags != "noauth" && cmd.name != "ping":
		c.buf.fail(errNoAuth)
	case c.subscribed() && !slices.Contains([]string{"subscribe", "unsubscribe", "ping", "quit"}, cmd.name):
		c.buf.fail("ERR Can't execute '" + cmd.name + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")
	default:
		cmd.run(c, args)
	}
}

func (c *conn) subscribed() bool { return c.sub != nil && c.srv.subscriptionCount(c.sub) > 0 }

func (c *conn) wrongArity(name string) {
	c.buf.fail("ERR wrong number of arguments for '" + name + "' command")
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
	if err != nil {
		c.buf.fail("ERR " + c.srv.errText(err))
		return false
	}
	return true
}

// lookup is Get with missing keys reported as found == false. A real failure has
// been replied to when ok is false.
func (c *conn) lookup(key []byte) (entry engine.Entry, found, ok bool) {
	entry, err := c.srv.store.Get(string(key))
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
	c.buf.bulkString("master")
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
			c.id, c.addr(), c.raw.LocalAddr(), c.name))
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

func (c *conn) cmdGet(args [][]byte) {
	if entry, found, ok := c.lookup(args[1]); ok {
		c.bulkOrNull(entry.Value, found)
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
		entry, err := c.srv.store.Get(string(key))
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

func (c *conn) cmdStrlen(args [][]byte) {
	if entry, _, ok := c.lookup(args[1]); ok {
		c.buf.integer(int64(len(entry.Value)))
	}
}

func (c *conn) cmdType(args [][]byte) {
	if _, found, ok := c.lookup(args[1]); ok {
		if found {
			c.buf.simple("string")
		} else {
			c.buf.simple("none")
		}
	}
}

func (c *conn) ttl(args [][]byte, unit time.Duration) {
	entry, found, ok := c.lookup(args[1])
	switch {
	case !ok:
	case !found:
		c.buf.integer(-2)
	case entry.ExpiresAt.IsZero():
		c.buf.integer(-1)
	default:
		left := max(0, time.Until(entry.ExpiresAt).Milliseconds())
		if unit == time.Second {
			left = (left + 500) / 1000 // rounded like Redis
		}
		c.buf.integer(left)
	}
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

// Writes.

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
			req.opts.IfEqual = &args[i]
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

func (c *conn) cmdSet(args [][]byte) {
	req, problem := parseSet(args[3:])
	if problem != "" {
		c.buf.fail(problem)
		return
	}
	if req.get {
		c.setAndGet(string(args[1]), args[2], req.opts)
		return
	}
	written, err := c.srv.store.Set(string(args[1]), args[2], req.opts)
	if !c.check(err) {
		return
	}
	if written {
		c.buf.simple("OK")
	} else {
		c.buf.null()
	}
}

// setAndGet implements SET ... GET. The engine has no operation that returns the
// old value, so the write is made conditional on the value just read and retried
// if it lost a race, which makes the pair atomic.
func (c *conn) setAndGet(key string, value []byte, opts engine.SetOptions) {
	for {
		old, err := c.srv.store.Get(key)
		found := err == nil
		if err != nil && !errors.Is(err, engine.ErrNotFound) {
			c.check(err)
			return
		}
		attempt := engine.SetOptions{TTL: opts.TTL, KeepTTL: opts.KeepTTL}
		skip := false
		if found {
			attempt.IfEqual = &old.Value
			skip = opts.NX || opts.IfEqual != nil && !bytes.Equal(*opts.IfEqual, old.Value)
		} else {
			attempt.NX = true
			skip = opts.XX || opts.IfEqual != nil
		}
		if !skip {
			written, err := c.srv.store.Set(key, value, attempt)
			if !c.check(err) {
				return
			}
			if !written {
				continue
			}
		}
		c.bulkOrNull(old.Value, found)
		return
	}
}

func (c *conn) cmdSetNX(args [][]byte) {
	written, err := c.srv.store.Set(string(args[1]), args[2], engine.SetOptions{NX: true})
	if c.check(err) {
		c.buf.boolean(written)
	}
}

func (c *conn) setWithTTL(args [][]byte, cmd string, unit time.Duration) {
	ttl, problem := parseTTL(args[2], cmd, unit, false)
	if problem != "" {
		c.buf.fail(problem)
		return
	}
	if c.check(c.srv.store.Put(string(args[1]), args[3], ttl)) {
		c.buf.simple("OK")
	}
}

func (c *conn) cmdMSet(args [][]byte) {
	if len(args)%2 == 0 {
		c.wrongArity("mset")
		return
	}
	pairs := make([]engine.KeyValue, 0, len(args)/2)
	for i := 1; i < len(args); i += 2 {
		pairs = append(pairs, engine.KeyValue{Key: string(args[i]), Value: args[i+1]})
	}
	if c.check(c.srv.store.PutAll(pairs)) {
		c.buf.simple("OK")
	}
}

func (c *conn) cmdDel(args [][]byte) {
	seen := make(map[string]bool, len(args)-1)
	keys := make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		key := string(arg)
		// A key that cannot exist must not fail the deletion of the others.
		if key == "" || len(key) > c.srv.cfg.MaxKeyBytes || seen[key] {
			continue
		}
		seen[key] = true
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		c.buf.integer(0)
		return
	}
	n, err := c.srv.store.Delete(keys...)
	if c.check(err) {
		c.buf.integer(int64(n))
	}
}

func (c *conn) cmdDelIfEq(args [][]byte) {
	deleted, err := c.srv.store.DeleteIfEqual(string(args[1]), args[2])
	if absent(err) || c.check(err) {
		c.buf.boolean(deleted)
	}
}

func (c *conn) expire(args [][]byte, cmd string, unit time.Duration, absolute bool) {
	n, ok := parseInt(string(args[2]))
	if !ok {
		c.buf.fail(errNotInt)
		return
	}
	if len(args) > 3 {
		c.buf.fail(fmt.Sprintf("ERR Unsupported option %.128s", args[3]))
		return
	}
	at, ok := expiresAt(n, unit, absolute, time.Now())
	if !ok {
		c.buf.fail("ERR invalid expire time in '" + cmd + "' command")
		return
	}
	found, err := c.srv.store.Expire(string(args[1]), at)
	if absent(err) || c.check(err) {
		c.buf.boolean(found)
	}
}

func (c *conn) cmdPersist(args [][]byte) {
	changed, err := c.srv.store.Persist(string(args[1]))
	if absent(err) || c.check(err) {
		c.buf.boolean(changed)
	}
}

func (c *conn) cmdIncrBy(args [][]byte) {
	if delta, ok := parseInt(string(args[2])); ok {
		c.incrBy(args[1], delta)
	} else {
		c.buf.fail(errNotInt)
	}
}

func (c *conn) cmdDecrBy(args [][]byte) {
	delta, ok := parseInt(string(args[2]))
	switch {
	case !ok:
		c.buf.fail(errNotInt)
	case delta == -delta && delta != 0: // the smallest int64 has no negation
		c.buf.fail("ERR decrement would overflow")
	default:
		c.incrBy(args[1], -delta)
	}
}

func (c *conn) incrBy(key []byte, delta int64) {
	if n, err := c.srv.store.IncrBy(string(key), delta); c.check(err) {
		c.buf.integer(n)
	}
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
