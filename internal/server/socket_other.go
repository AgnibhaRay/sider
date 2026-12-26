//go:build !unix

package server

import "net"

// socket is an optimization that is missing here. A pipeline is committed in
// pieces as large as the read buffer.
type socket struct{}

func (*socket) init(net.Conn)    {}
func (*socket) read([]byte) int  { return 0 }
func (*socket) write([]byte) int { return 0 }
