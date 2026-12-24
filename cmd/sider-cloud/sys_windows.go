package main

import (
	"fmt"
	"os"
	"syscall"
)

// Windows has no SIGTERM. The engine recovers from a kill through its WAL.
func terminate(p *os.Process) error { return p.Kill() }

// lockFile opens path without sharing, which excludes every other process
// until the file is closed.
func lockFile(path string) (*os.File, error) {
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(name, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, fmt.Errorf("%s is held by another supervisor: %w", path, err)
	}
	return os.NewFile(uintptr(h), path), nil
}
