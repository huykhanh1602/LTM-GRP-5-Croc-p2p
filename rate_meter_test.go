package main

import (
	"testing"
	"time"
)

func TestEMAStepAndSmoothDecay(t *testing.T) {
	// alpha=0.2: one sample of 100 with prev=0 yields 20.
	if got := emaStep(0, 100); got < 19.999 || got > 20.001 {
		t.Fatalf("emaStep(0,100) = %v; want 20", got)
	}

	active := make(map[string]time.Time)
	now := time.Unix(0, 0)

	// First sample starts the activity clock and moves the average.
	v := smooth(0, 100, now, active, "f")
	if v < 19.999 || v > 20.001 {
		t.Fatalf("first smooth = %v; want 20", v)
	}

	// Six 150ms ticks of silence (< 1s) decay but do not reset instantly.
	for i := 1; i <= 6; i++ {
		now = now.Add(150 * time.Millisecond)
		v = smooth(v, 0, now, active, "f")
	}
	if v <= 0 {
		t.Fatalf("value decayed to %v in under 1s; want > 0", v)
	}

	// Once a full second has passed with no new data, the rate snaps to 0.
	now = now.Add(300 * time.Millisecond) // total idle now 1.2s
	if got := smooth(v, 0, now, active, "f"); got != 0 {
		t.Fatalf("idle reset = %v; want 0", got)
	}
	if _, ok := active["f"]; ok {
		t.Fatal("active timestamp should be deleted after idle reset")
	}
}
