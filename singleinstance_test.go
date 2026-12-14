package main

import (
	"testing"
	"time"
)

func TestSingleInstanceIPCDeliversShow(t *testing.T) {
	inst, primary := startSingleInstance()
	if !primary {
		t.Skip("single-instance lock or IPC port already held by another process")
	}
	defer inst.Release()

	got := make(chan struct{}, 1)
	inst.Serve(func() { got <- struct{}{} })

	if err := notifyExistingInstance(); err != nil {
		t.Fatalf("notifyExistingInstance: %v", err)
	}
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("primary instance did not receive SHOW")
	}

	// A second acquisition must report that another instance is already running.
	if second, secondPrimary := startSingleInstance(); secondPrimary {
		second.Release()
		t.Fatal("second startSingleInstance returned primary=true")
	}
}
