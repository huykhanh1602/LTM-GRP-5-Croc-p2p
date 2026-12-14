//go:build windows

package main

import "testing"

func TestHiconFromEmbeddedPNG(t *testing.T) {
	if len(appIconPNG) == 0 {
		t.Fatal("appIconPNG is empty; //go:embed failed")
	}
	h := hiconFromPNG(appIconPNG, 32)
	if h == 0 {
		t.Fatal("hiconFromPNG returned 0; could not build a tray HICON")
	}
	procDestroyIcon.Call(h)
}
