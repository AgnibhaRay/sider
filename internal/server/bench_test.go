package server

import (
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AgnibhaRay/sider/v2/engine"
)

const benchKeys = 20000

func benchKey(i int) string { return fmt.Sprintf("bench:%06d", i*7919%benchKeys) }

// benchCommands have replies of the same length whatever the key.
var benchCommands = []struct {
	name    string
	command func(i int) string
	reply   int // bytes
}{
	{"get", func(i int) string { return encode("GET", benchKey(i)) }, len("$128\r\n") + 128 + 2},
	{"set", func(i int) string { return encode("SET", benchKey(i), strings.Repeat("v", 128)) }, len("+OK\r\n")},
}

// benchStore leaves syncing to the background, to measure the cost of a command
// without that of the disk.
func benchStore(b *testing.B) *engine.DB {
	b.Helper()
	db, err := engine.Open(engine.Options{
		Dir: filepath.Join(b.TempDir(), "db"), Sync: engine.SyncInterval, Logger: quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { db.Close() })
	for i := range benchKeys {
		if err := db.Put(benchKey(i), []byte(strings.Repeat("v", 128)), 0); err != nil {
			b.Fatal(err)
		}
	}
	return db
}

func BenchmarkOneConnection(b *testing.B) {
	for _, bc := range benchCommands {
		for _, depth := range []int{1, 50, 1000} {
			b.Run(fmt.Sprintf("%s/pipeline=%d", bc.name, depth), func(b *testing.B) {
				nc, err := net.Dial("tcp", startServer(b, benchStore(b), Config{}).tcp)
				if err != nil {
					b.Fatal(err)
				}
				defer nc.Close()
				var rounds [][]byte
				for i := 0; i < benchKeys; i += depth {
					var round strings.Builder
					for j := range depth {
						round.WriteString(bc.command(i + j))
					}
					rounds = append(rounds, []byte(round.String()))
				}
				replies := make([]byte, depth*bc.reply)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i*depth < b.N; i++ {
					if _, err := nc.Write(rounds[i%len(rounds)]); err != nil {
						b.Fatal(err)
					}
					if _, err := io.ReadFull(nc, replies); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkCommand leaves out the network too.
func BenchmarkCommand(b *testing.B) {
	for _, bc := range benchCommands {
		b.Run(bc.name, func(b *testing.B) {
			srv := New(benchStore(b), Config{Logger: quietLogger()})
			var all strings.Builder
			for i := range benchKeys {
				all.WriteString(bc.command(i))
			}
			input := &loopConn{data: all.String(), left: all.Len() / benchKeys * b.N}
			b.ReportAllocs()
			b.ResetTimer()
			srv.startConn(input)
			srv.background.Wait()
		})
	}
}

// loopConn is a client that sends data over and over, left bytes in all, and
// ignores the replies.
type loopConn struct {
	net.Conn
	data   string
	offset int
	left   int
}

func (c *loopConn) Read(p []byte) (int, error) {
	if c.left == 0 {
		return 0, io.EOF
	}
	n := copy(p[:min(len(p), c.left)], c.data[c.offset:])
	c.offset = (c.offset + n) % len(c.data)
	c.left -= n
	return n, nil
}

func (c *loopConn) Write(p []byte) (int, error)      { return len(p), nil }
func (c *loopConn) Close() error                     { return nil }
func (c *loopConn) SetReadDeadline(time.Time) error  { return nil }
func (c *loopConn) SetWriteDeadline(time.Time) error { return nil }
func (c *loopConn) RemoteAddr() net.Addr             { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)} }
