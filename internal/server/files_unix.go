//go:build linux || darwin

package server

import "syscall"

// fileLimit is the limit on open files. The Go runtime has already raised it as
// far as it may.
func fileLimit() (uint64, bool) {
	var r syscall.Rlimit
	err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &r)
	return r.Cur, err == nil
}
