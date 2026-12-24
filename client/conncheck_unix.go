//go:build unix

package client

import (
	"errors"
	"net"
	"syscall"
	"time"
)

// peerClosed does one non-blocking read. An idle connection has nothing to
// read, so anything but EAGAIN means it cannot be used.
func peerClosed(nc net.Conn, _ time.Duration) bool {
	sc, ok := nc.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return true
	}
	closed := true
	err = raw.Read(func(fd uintptr) bool {
		var b [1]byte
		for {
			_, rerr := syscall.Read(int(fd), b[:])
			if errors.Is(rerr, syscall.EINTR) {
				continue
			}
			closed = !errors.Is(rerr, syscall.EAGAIN) && !errors.Is(rerr, syscall.EWOULDBLOCK)
			return true
		}
	})
	return err != nil || closed
}
