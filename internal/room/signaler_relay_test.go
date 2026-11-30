package room

import (
	"bytes"
	"crypto/rand"
	"testing"

	"github.com/huykhanh1602/croc-p2p/internal/security"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

func testRoomSecurity(t *testing.T) *security.PAKESecurityProvider {
	t.Helper()
	key := make([]byte, protocol.RoomKeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate room key: %v", err)
	}
	provider := security.NewPAKESecurityProvider()
	if err := provider.SetRoomKey(key); err != nil {
		t.Fatalf("SetRoomKey: %v", err)
	}
	return provider
}

// TestPairRoomFramesAreEncrypted verifies authenticated pair traffic is sealed
// and round-trips through the correct room key.
func TestPairRoomFramesAreEncrypted(t *testing.T) {
	provider := testRoomSecurity(t)
	room := pairRoomID("room-1", "peer-b", "peer-a")
	if room != "room-1#peer-a-peer-b" {
		t.Fatalf("pairRoomID = %q; want deterministic ordering", room)
	}
	if !isPairRoom(room) {
		t.Fatalf("isPairRoom(%q) = false; want true", room)
	}

	msg := *protocol.NewControlMessage(protocol.MsgFileAnnounce, "room-1", "peer-a")
	msg.File = &protocol.FileMeta{ID: "file-1", Name: "secret.bin"}

	frame, err := marshalControlFrame(msg, provider, room)
	if err != nil {
		t.Fatalf("marshalControlFrame: %v", err)
	}
	if frame[0] != controlFrameEncrypted {
		t.Fatal("pair-room frame was not encrypted")
	}
	// The plaintext file name must not leak into the ciphertext.
	if bytes.Contains(frame, []byte("secret.bin")) {
		t.Fatal("plaintext payload leaked into an encrypted frame")
	}

	decoded, err := unmarshalControlFrame(frame, provider, room)
	if err != nil {
		t.Fatalf("unmarshalControlFrame: %v", err)
	}
	if decoded.Type != protocol.MsgFileAnnounce || decoded.File == nil || decoded.File.ID != "file-1" {
		t.Fatalf("decoded message = %+v; want FILE_ANNOUNCE for file-1", decoded)
	}
}

// TestPairRoomFrameRequiresRoomKey makes sure an encrypted frame cannot be
// opened by an unauthenticated peer or the wrong key, and that tampering is
// detected.
func TestPairRoomFrameRequiresRoomKey(t *testing.T) {
	provider := testRoomSecurity(t)
	room := pairRoomID("room-1", "peer-a", "peer-b")

	msg := *protocol.NewControlMessage(protocol.MsgPing, "room-1", "peer-a")
	frame, err := marshalControlFrame(msg, provider, room)
	if err != nil {
		t.Fatalf("marshalControlFrame: %v", err)
	}

	if _, err := unmarshalControlFrame(frame, nil, room); err == nil {
		t.Fatal("encrypted frame decoded without a security provider")
	}
	if _, err := unmarshalControlFrame(frame, testRoomSecurity(t), room); err == nil {
		t.Fatal("encrypted frame decoded with the wrong room key")
	}

	tampered := append([]byte(nil), frame...)
	tampered[len(tampered)-1] ^= 0xFF
	if _, err := unmarshalControlFrame(tampered, provider, room); err == nil {
		t.Fatal("tampered encrypted frame decoded successfully")
	}
}

// TestFramedControlRoundTrip exercises the length-prefixed stream helpers.
func TestFramedControlRoundTrip(t *testing.T) {
	provider := testRoomSecurity(t)
	room := pairRoomID("room-1", "peer-a", "peer-b")
	msg := *protocol.NewControlMessage(protocol.MsgPeerList, "room-1", "peer-a")
	msg.Peers = []protocol.PeerInfo{{ID: "peer-a"}, {ID: "peer-b"}}

	var buf bytes.Buffer
	if err := writeControlFrame(&buf, msg, provider, room); err != nil {
		t.Fatalf("writeControlFrame: %v", err)
	}

	decoded, err := readControlFrame(&buf, provider, room)
	if err != nil {
		t.Fatalf("readControlFrame: %v", err)
	}
	if decoded.Type != protocol.MsgPeerList || len(decoded.Peers) != 2 {
		t.Fatalf("decoded message = %+v; want PEER_LIST with two peers", decoded)
	}
}
