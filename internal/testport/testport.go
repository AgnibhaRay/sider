// Package testport finds ports for tests of servers that have to be told which
// port to use, or that must get the same one again after a restart.
package testport

import (
	"math/rand/v2"
	"net"
	"strconv"
	"testing"
)

// Free returns a loopback port that is free now. It is below the range the
// system hands out for ":0" and for outgoing connections, so other tests that
// run at the same time do not take it in the meantime.
func Free(t testing.TB) int {
	t.Helper()
	for range 100 {
		port := 20000 + rand.IntN(12000)
		ln, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err == nil {
			ln.Close()
			return port
		}
	}
	t.Fatal("no free port found")
	return 0
}
