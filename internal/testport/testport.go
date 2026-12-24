// Package testport finds ports for tests of servers that have to be told which
// port to use, or that must get the same one again after a restart.
package testport

import (
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"testing"
)

var given sync.Map // ports that Free has returned

// Free returns a loopback port that is free now. It is below the range the
// system hands out for ":0" and for outgoing connections, so other tests that
// run at the same time do not take it in the meantime. It returns a port only
// once in each process.
func Free(t testing.TB) int {
	t.Helper()
	for range 100 {
		port := 20000 + rand.IntN(12000)
		ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			continue
		}
		ln.Close()
		if _, taken := given.LoadOrStore(port, true); !taken {
			return port
		}
	}
	t.Fatal("no free port found")
	return 0
}
