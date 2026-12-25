//go:build unix

package server

import (
	"errors"
	"net"
	"syscall"
)

// socket reads and writes only what is possible at once. That spares the common
// case a deadline, and tells whether a client has sent more already.
type socket struct {
	conn syscall.RawConn // nil if the connection has none
	p    []byte
	n    int
	// The methods as values; kept, for each call not to allocate them.
	tryRead, tryWrite func(fd uintptr) bool
}

func (s *socket) init(nc net.Conn) {
	if sc, ok := nc.(syscall.Conn); ok {
		if raw, err := sc.SyscallConn(); err == nil {
			s.conn, s.tryRead, s.tryWrite = raw, s.readOnce, s.writeOnce
		}
	}
}

// read returns 0 if there is nothing to read now, for whatever reason; an
// ordinary read finds out which.
func (s *socket) read(p []byte) int {
	if s.conn == nil {
		return 0
	}
	s.p, s.n = p, 0
	err := s.conn.Read(s.tryRead)
	s.p = nil
	if err != nil {
		return 0
	}
	return s.n
}

// write returns how much of p could be written.
func (s *socket) write(p []byte) int {
	if s.conn == nil {
		return 0
	}
	s.p, s.n = p, 0
	err := s.conn.Write(s.tryWrite)
	s.p = nil
	if err != nil {
		return 0 // nothing has been tried
	}
	return s.n
}

// Both return true for not to wait.

func (s *socket) readOnce(fd uintptr) bool {
	for {
		n, err := syscall.Read(int(fd), s.p)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		s.n = max(n, 0)
		return true
	}
}

func (s *socket) writeOnce(fd uintptr) bool {
	for s.n < len(s.p) {
		n, err := syscall.Write(int(fd), s.p[s.n:])
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil || n <= 0 {
			break
		}
		s.n += n
	}
	return true
}
