package main

import (
	"context"
	"sync/atomic"
	"testing"
)

func TestAppOnBeforeCloseHidesUntilQuit(t *testing.T) {
	var hidden atomic.Int32
	var shown atomic.Int32
	var quitCalled atomic.Int32

	app := NewApp()
	app.ctx = context.Background()
	app.hideWindow = func(context.Context) { hidden.Add(1) }
	app.showWindow = func(context.Context) { shown.Add(1) }
	app.quitApp = func(context.Context) { quitCalled.Add(1) }

	// Clicking the window close button (X) must hide to tray and prevent exit.
	if prevent := app.OnBeforeClose(app.ctx); !prevent {
		t.Fatal("OnBeforeClose returned false; want true to hide window to tray")
	}
	if hidden.Load() != 1 {
		t.Fatalf("hideWindow calls = %d; want 1", hidden.Load())
	}

	// Clicking "Mở croc-p2p" in tray restores the window.
	app.ShowWindow()
	if shown.Load() != 1 {
		t.Fatalf("showWindow calls = %d; want 1", shown.Load())
	}

	// Clicking "Thoát hẳn" in tray marks quitting, calls runtime quit, and allows close.
	app.QuitApp()
	if quitCalled.Load() != 1 {
		t.Fatalf("quitApp calls = %d; want 1", quitCalled.Load())
	}
	if prevent := app.OnBeforeClose(app.ctx); prevent {
		t.Fatal("OnBeforeClose returned true after QuitApp; want false to allow exit")
	}
}
