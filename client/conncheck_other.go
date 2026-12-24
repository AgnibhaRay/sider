//go:build !unix

package client

import (
	"net"
	"time"
)

// peerClosed has no portable non-blocking read, so it waits a moment for data
// and skips the check for connections that were in use just now.
func peerClosed(nc net.Conn, idle time.Duration) bool {
	if idle < 100*time.Millisecond {
		return false
	}
	nc.SetReadDeadline(time.Now().Add(time.Millisecond))
	var b [1]byte
	_, err := nc.Read(b[:])
	return !isTimeout(err)
}
