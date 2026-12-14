//go:build !windows

package main

func startSystemTray(_, _ func()) func() {
	return func() {}
}
