package room

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// TestJoinRoomRunsPAKEHandshake is the integration test for the waiting-room
// PAKE flow: a newcomer with the right secret joins, and both ends end up with
// the same room key installed in their SecurityProvider.
func TestJoinRoomRunsPAKEHandshake(t *testing.T) {
	net, coord, _ := newTestRoom(t, "room-1")

	joiner, _, _ := joinTestRoom(t, net, "room-1")

	coordSec := coord.SecurityProvider()
	joinSec := joiner.SecurityProvider()
	if coordSec == nil || joinSec == nil {
		t.Fatal("a manager finished the join without a security provider")
	}
	if coordSec.Fingerprint() == "" || joinSec.Fingerprint() == "" {
		t.Fatal("room key fingerprint is empty after the handshake")
	}
	if coordSec.Fingerprint() != joinSec.Fingerprint() {
		t.Fatalf("room key fingerprints differ: coordinator=%q joiner=%q",
			coordSec.Fingerprint(), joinSec.Fingerprint())
	}
}

// TestJoinRoomRejectsWrongSecret proves a bad password is refused with an
// authentication error and that the waiting-room slot is freed for the next
// peer.
func TestJoinRoomRejectsWrongSecret(t *testing.T) {
	net, _, _ := newTestRoom(t, "room-1")

	bad := NewWithSignaler(net.Signaler())
	bad.heartbeatInterval = time.Hour
	bad.joinTimeout = 2 * time.Second
	bad.retryBase, bad.retryMax = time.Millisecond, 2*time.Millisecond
	t.Cleanup(func() { _ = bad.Close() })

	_, _, err := bad.JoinRoom(context.Background(), "room-1", "definitely-wrong")
	if !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("JoinRoom with wrong secret = %v; want protocol.ErrUnauthorized", err)
	}
	if got := roomIDOf(bad); got != "" {
		t.Fatalf("failed join left roomID = %q", got)
	}
	if bad.SecurityProvider() != nil {
		t.Fatal("failed join installed a security provider")
	}

	// The slot must be free: a correct join still succeeds afterwards.
	good, _, _ := joinTestRoom(t, net, "room-1")
	if good.SecurityProvider() == nil {
		t.Fatal("correct join did not install a security provider")
	}
}

// TestLobbyControlFramesStayPlaintextUntilAuthenticated checks that pre-PAKE
// lobby traffic is explicitly tagged plaintext while no room key is installed.
// Once the provider has a key, the codec encrypts lobby frames and rejects
// plaintext downgrade frames.
func TestLobbyControlFramesStayPlaintextUntilAuthenticated(t *testing.T) {
	msg := *protocol.NewControlMessage(protocol.MsgJoin, "room-1", "peer-a")
	msg.Peer = &protocol.PeerInfo{ID: "peer-a", Name: "peer-a"}

	frame, err := marshalControlFrame(msg, nil, lobbyRoomID("room-1"))
	if err != nil {
		t.Fatalf("marshalControlFrame: %v", err)
	}
	if len(frame) == 0 || frame[0] != controlFramePlain {
		t.Fatalf("lobby frame tag = %v; want plaintext", frame)
	}

	decoded, err := unmarshalControlFrame(frame, nil, lobbyRoomID("room-1"))
	if err != nil {
		t.Fatalf("unmarshalControlFrame: %v", err)
	}
	if decoded.Type != protocol.MsgJoin || decoded.SenderID != "peer-a" {
		t.Fatalf("decoded message = %+v; want JOIN from peer-a", decoded)
	}
}
