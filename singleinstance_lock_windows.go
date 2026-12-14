//go:build windows

package main

import (
	"golang.org/x/sys/windows"
)

const singleInstanceMutexName = `Local\croc-p2p-single-instance`

// acquireInstanceLock takes a named Windows mutex scoped to the current logon
// session. It returns (release, alreadyRunning). The mutex is released when
// the process exits, so a crash never leaves a stale lock behind.
func acquireInstanceLock() (func(), bool) {
	name, err := windows.UTF16PtrFromString(singleInstanceMutexName)
	if err != nil {
		return func() {}, false
	}
	handle, err := windows.CreateMutex(nil, false, name)
	if handle == 0 {
		// Could not create the mutex at all; fall back to the IPC port check.
		return func() {}, false
	}
	if err == windows.ERROR_ALREADY_EXISTS {
		_ = windows.CloseHandle(handle)
		return func() {}, true
	}
	return func() {
		_ = windows.ReleaseMutex(handle)
		_ = windows.CloseHandle(handle)
	}, false
}
