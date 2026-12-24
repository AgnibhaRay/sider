package client

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/internal/testport"
)

// Fake is a small in-process RESP2 server. intercept may answer a command
// itself, in any way it likes, by returning true.
type Fake struct {
	Addr      string
	token     string
	tls       *tls.Config
	intercept func(fc *fakeConn, args []string) bool

	mu       sync.Mutex
	ln       net.Listener
	data     map[string]fakeItem
	conns    map[*fakeConn]struct{}
	accepted int
	commands []string // names, in arrival order
	wg       sync.WaitGroup
}

type fakeItem struct {
	val string
	exp time.Time
}

type fakeConn struct {
	net.Conn
	wmu  sync.Mutex
	subs map[string]bool // guarded by Fake.mu
}

func (fc *fakeConn) send(s string) {
	fc.wmu.Lock()
	defer fc.wmu.Unlock()
	fc.Write([]byte(s))
}

func StartFake(t testing.TB) *Fake { return startFake(t, nil) }

func startFake(t testing.TB, configure func(*Fake)) *Fake {
	t.Helper()
	f := &Fake{data: map[string]fakeItem{}, conns: map[*fakeConn]struct{}{}, Addr: fmt.Sprintf("127.0.0.1:%d", testport.Free(t))}
	if configure != nil {
		configure(f)
	}
	f.Start(t)
	t.Cleanup(f.Stop)
	return f
}

func (f *Fake) Start(t testing.TB) {
	t.Helper()
	ln, err := net.Listen("tcp", f.Addr)
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.Addr, f.ln = ln.Addr().String(), ln
	f.mu.Unlock()
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			if f.tls != nil {
				nc = tls.Server(nc, f.tls)
			}
			fc := &fakeConn{Conn: nc, subs: map[string]bool{}}
			f.mu.Lock()
			f.conns[fc] = struct{}{}
			f.accepted++
			f.mu.Unlock()
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				f.serve(fc)
			}()
		}
	}()
}

// Stop closes the listener and every connection and waits for all goroutines.
func (f *Fake) Stop() {
	f.mu.Lock()
	f.ln.Close()
	f.mu.Unlock()
	f.DropConnections()
	f.wg.Wait()
}

func (f *Fake) DropConnections() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for fc := range f.conns {
		if tc, ok := fc.Conn.(*tls.Conn); ok {
			tc.NetConn().Close()
		} else {
			fc.Close()
		}
	}
}

func (f *Fake) count(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.commands {
		if c == name {
			n++
		}
	}
	return n
}

func (f *Fake) acceptedConns() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accepted
}

func (f *Fake) openConns() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.conns)
}

func (f *Fake) serve(fc *fakeConn) {
	defer func() {
		fc.Close()
		f.mu.Lock()
		delete(f.conns, fc)
		f.mu.Unlock()
	}()
	br := bufio.NewReader(fc)
	authed := f.token == ""
	for {
		req, err := readReply(br, 0)
		if err != nil || req.kind != '*' || len(req.arr) == 0 {
			return
		}
		args := make([]string, len(req.arr))
		for i, a := range req.arr {
			args[i] = string(a.str)
		}
		f.mu.Lock()
		f.commands = append(f.commands, args[0])
		f.mu.Unlock()
		if f.intercept != nil && f.intercept(fc, args) {
			continue
		}
		if args[0] == "AUTH" {
			if authed = args[1] == f.token; authed {
				fc.send("+OK\r\n")
			} else {
				fc.send("-WRONGPASS invalid token\r\n")
			}
			continue
		}
		if !authed && args[0] != "PING" {
			fc.send("-NOAUTH Authentication required\r\n")
			continue
		}
		f.handle(fc, args)
	}
}

func bulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

func (f *Fake) handle(fc *fakeConn, args []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	get := func(k string) (fakeItem, bool) {
		it, ok := f.data[k]
		if ok && !it.exp.IsZero() && !time.Now().Before(it.exp) {
			delete(f.data, k)
			return fakeItem{}, false
		}
		return it, ok
	}
	integer := func(n int64) { fc.send(fmt.Sprintf(":%d\r\n", n)) }
	boolean := func(b bool) {
		if b {
			integer(1)
		} else {
			integer(0)
		}
	}
	value := func(k string) string {
		if it, ok := get(k); ok {
			return bulk(it.val)
		}
		return "$-1\r\n"
	}
	switch args[0] {
	case "PING":
		if len(fc.subs) > 0 {
			fc.send("*2\r\n$4\r\npong\r\n$0\r\n\r\n")
		} else {
			fc.send("+PONG\r\n")
		}
	case "ECHO":
		fc.send(bulk(args[1]))
	case "GET":
		fc.send(value(args[1]))
	case "MGET":
		out := fmt.Sprintf("*%d\r\n", len(args)-1)
		for _, k := range args[1:] {
			out += value(k)
		}
		fc.send(out)
	case "MSET":
		for i := 1; i < len(args); i += 2 {
			f.data[args[i]] = fakeItem{val: args[i+1]}
		}
		fc.send("+OK\r\n")
	case "SET":
		old, exists := get(args[1])
		it, write := fakeItem{val: args[2]}, true
		for i := 3; i < len(args); i++ {
			switch args[i] {
			case "NX":
				write = !exists
			case "XX":
				write = exists
			case "KEEPTTL":
				it.exp = old.exp
			case "IFEQ":
				i++
				write = exists && old.val == args[i]
			case "PX":
				i++
				ms, err := strconv.Atoi(args[i])
				if err != nil || ms <= 0 {
					fc.send("-ERR invalid expire time in 'set' command\r\n")
					return
				}
				it.exp = time.Now().Add(time.Duration(ms) * time.Millisecond)
			default:
				fc.send("-ERR syntax error\r\n")
				return
			}
		}
		if !write {
			fc.send("$-1\r\n")
			return
		}
		f.data[args[1]] = it
		fc.send("+OK\r\n")
	case "DELIFEQ":
		it, ok := get(args[1])
		if ok = ok && it.val == args[2]; ok {
			delete(f.data, args[1])
		}
		boolean(ok)
	case "DEL", "EXISTS":
		n := int64(0)
		for _, k := range args[1:] {
			if _, ok := get(k); ok {
				n++
				if args[0] == "DEL" {
					delete(f.data, k)
				}
			}
		}
		integer(n)
	case "INCRBY":
		it, ok := get(args[1])
		if !ok {
			it.val = "0"
		}
		cur, err := strconv.ParseInt(it.val, 10, 64)
		if err != nil {
			fc.send("-ERR value is not an integer or out of range\r\n")
			return
		}
		delta, _ := strconv.ParseInt(args[2], 10, 64)
		it.val = strconv.FormatInt(cur+delta, 10)
		f.data[args[1]] = it
		integer(cur + delta)
	case "PEXPIRE":
		it, ok := get(args[1])
		if ok {
			ms, _ := strconv.Atoi(args[2])
			it.exp = time.Now().Add(time.Duration(ms) * time.Millisecond)
			f.data[args[1]] = it
		}
		boolean(ok)
	case "PERSIST":
		it, ok := get(args[1])
		had := ok && !it.exp.IsZero()
		if had {
			it.exp = time.Time{}
			f.data[args[1]] = it
		}
		boolean(had)
	case "PTTL":
		it, ok := get(args[1])
		switch {
		case !ok:
			integer(-2)
		case it.exp.IsZero():
			integer(-1)
		default:
			integer(time.Until(it.exp).Milliseconds())
		}
	case "CLEAR":
		n := int64(0)
		for k := range f.data {
			if strings.HasPrefix(k, args[1]) {
				delete(f.data, k)
				n++
			}
		}
		integer(n)
	case "SCAN": // pages of two keys; the cursor is an offset
		escaped := strings.TrimSuffix(args[3], "*")
		prefix := ""
		for i := 0; i < len(escaped); i++ {
			if escaped[i] == '\\' {
				i++
			}
			prefix += escaped[i : i+1]
		}
		var keys []string
		for k := range f.data {
			if strings.HasPrefix(k, prefix) {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		from, _ := strconv.Atoi(args[1])
		to, next := from+2, strconv.Itoa(from+2)
		if to >= len(keys) {
			to, next = len(keys), "0"
		}
		out := fmt.Sprintf("*2\r\n%s*%d\r\n", bulk(next), to-from)
		for _, k := range keys[from:to] {
			out += bulk(k)
		}
		fc.send(out)
	case "SUBSCRIBE":
		for _, ch := range args[1:] {
			fc.subs[ch] = true
			fc.send(fmt.Sprintf("*3\r\n%s%s:%d\r\n", bulk("subscribe"), bulk(ch), len(fc.subs)))
		}
	case "PUBLISH":
		n := int64(0)
		for other := range f.conns {
			if other.subs[args[1]] {
				other.send("*3\r\n" + bulk("message") + bulk(args[1]) + bulk(args[2]))
				n++
			}
		}
		integer(n)
	default:
		fc.send("-ERR unknown command\r\n")
	}
}

// checkLeaks fails the test if goroutines of this package outlive it. Call it
// first: cleanups run in reverse order.
func checkLeaks(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		var leaked []string
		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			buf := make([]byte, 1<<20)
			stacks := strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n")
			leaked = slices.DeleteFunc(stacks, func(s string) bool {
				return !strings.Contains(s, "sider/v2/client.") || strings.Contains(s, "testing.tRunner(")
			})
			if len(leaked) == 0 {
				return
			}
		}
		t.Errorf("%d goroutines leaked:\n%s", len(leaked), strings.Join(leaked, "\n\n"))
	})
}
