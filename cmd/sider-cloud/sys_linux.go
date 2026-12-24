package main

import "syscall"

// A supervisor that is killed must not leave children behind: they would hold
// the ports and data directories its successor needs.
func childAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
}
