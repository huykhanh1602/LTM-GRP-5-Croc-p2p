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

// TestCoordinatorRejectsUnauthenticatedJoin proves that a JOIN injected straight
// into the waiting room, without the PAKE-derived AuthToken, is refused by the
// coordinator with protocol.ErrUnauthorized: the intruder is never added to the
// roster and never receives a PEER_LIST.
func TestCoordinatorRejectsUnauthenticatedJoin(t *testing.T) {
	net, coord, _ := newTestRoom(t, "room-1")

	// An intruder takes the second waiting-room slot but skips the PAKE
	// handshake, so it never learns the room key.
	intruder := NewWithSignaler(net.Signaler())
	intruder.heartbeatInterval = time.Hour
	t.Cleanup(func() { _ = intruder.Close() })

	peer := testPeer("intruder")
	if err := intruder.signaler.Join(context.Background(), lobbyRoomID("room-1"), peer); err != nil {
		t.Fatalf("intruder join waiting room: %v", err)
	}

	// Forge a JOIN with a token the intruder cannot compute without the room key.
	join := *protocol.NewControlMessage(protocol.MsgJoin, "room-1", peer.ID)
	join.Peer = &peer
	join.Join = &protocol.JoinPayload{Peer: &peer, AuthToken: []byte("forged-token")}
	if err := intruder.signaler.SendRoom(context.Background(), lobbyRoomID("room-1"), join); err != nil {
		t.Fatalf("intruder send JOIN: %v", err)
	}

	// The coordinator must answer with an ERROR that maps to ErrUnauthorized.
	if _, err := intruder.waitForPeerList(context.Background(), 2*time.Second); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("waitForPeerList after forged JOIN = %v; want protocol.ErrUnauthorized", err)
	}

	// The intruder must not appear in the coordinator's roster.
	for _, p := range coord.Peers() {
		if p.ID == peer.ID {
			t.Fatalf("unauthenticated peer %q was added to the roster", peer.ID)
		}
	}
}

// TestLobbyControlFramesStayPlaintextUntilAuthenticated checks the frame codec
// rule from requirement 1: lobby traffic is never sealed, so a peer that has no
// room key yet can always decode it.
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
