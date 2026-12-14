package transport

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// TestGetPeerConnLanePinsRelayForSession verifies that once a peer falls back to
// the relay, later lanes reuse the relay directly. The observable signal is the
// number of PUNCH_SYN control messages: a stop-and-wait re-probe would send one
// per lane, whereas session pinning sends it only while the transport is still
// unknown (lane 0).
func TestGetPeerConnLanePinsRelayForSession(t *testing.T) {
	key := newRoomKey(t)
	relay := newPairRelay()

	newTr := func(id string) *Transport {
		tr := New()
		tr.Security = newTestSecurity(t, key)
		tr.SelfID = id
		tr.RoomID = "pinning-test"
		tr.ListenAddr = "127.0.0.1:0"
		tr.LANTimeout = 30 * time.Millisecond
		tr.HolePunchTimeout = 80 * time.Millisecond
		tr.RelayAddr = "fake-relay:9009"
		tr.RelayDial = relay.dial
		tr.SelfInfo = protocol.PeerInfo{ID: id}
		return tr
	}

	a := newTr("peer-a")
	defer func() { _ = a.Close() }()
	b := newTr("peer-b")
	defer func() { _ = b.Close() }()

	var punchSyn atomic.Int64
	a.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if msg.Type == protocol.MsgPunchSyn {
			punchSyn.Add(1)
		}
		if peerID == b.SelfID {
			b.HandleControl(msg)
		}
		return nil
	}
	b.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if peerID == a.SelfID {
			a.HandleControl(msg)
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	peerB := protocol.PeerInfo{
		ID:        "peer-b",
		LocalAddr: "127.0.0.1:1",
		Addr:      "127.0.0.1:2",
	}

	for lane := 0; lane < protocol.StreamsPerPeer; lane++ {
		conn, err := a.GetPeerConnLane(ctx, peerB, lane)
		if err != nil {
			t.Fatalf("GetPeerConnLane(lane=%d): %v", lane, err)
		}
		if !conn.Relayed() {
			t.Fatalf("lane %d: expected relayed connection", lane)
		}
		_ = conn.Close()
	}

	// Lane 0 probes direct once and sends one PUNCH_SYN; pinned lanes 1..3 must
	// go straight to the relay and send none.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && punchSyn.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // let any stray goroutine settle
	if got := punchSyn.Load(); got != 1 {
		t.Fatalf("PUNCH_SYN control messages = %d, want 1 (relay pinned after lane 0)", got)
	}

	// All four lanes must still have paired distinct relay data rooms.
	dialed := relay.dialed()
	for lane := 0; lane < protocol.StreamsPerPeer; lane++ {
		want := "pinning-test#data-peer-a-peer-b-" + itoa(lane)
		found := false
		for _, room := range dialed {
			if room == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("relay dialed rooms = %v; missing %q", dialed, want)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
