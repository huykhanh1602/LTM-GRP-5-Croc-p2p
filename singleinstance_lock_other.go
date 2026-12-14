//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"syscall"
)

// acquireInstanceLock takes an advisory flock on a lock file in the temp
// directory. It returns (release, alreadyRunning).
func acquireInstanceLock() (func(), bool) {
	path := filepath.Join(os.TempDir(), "croc-p2p-single-instance.lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return func() {}, false
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return func() {}, true
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, false
}
