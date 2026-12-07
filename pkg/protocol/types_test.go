package protocol

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewControlMessageFillsEnvelope(t *testing.T) {
	before := time.Now().Add(-time.Second)
	msg := NewControlMessage(MsgJoin, "room-1", "peer-1")
	after := time.Now().Add(time.Second)

	if msg.Version != ProtocolVersion {
		t.Fatalf("Version = %q; want %q", msg.Version, ProtocolVersion)
	}
	if msg.Type != MsgJoin {
		t.Fatalf("Type = %q; want %q", msg.Type, MsgJoin)
	}
	if msg.RoomID != "room-1" || msg.SenderID != "peer-1" {
		t.Fatalf("RoomID/SenderID = %q/%q; want room-1/peer-1", msg.RoomID, msg.SenderID)
	}
	if msg.Timestamp.IsZero() {
		t.Fatal("Timestamp is zero; want a UTC timestamp")
	}
	if msg.Timestamp.Location() != time.UTC {
		t.Fatalf("Timestamp location = %v; want UTC", msg.Timestamp.Location())
	}
	if msg.Timestamp.Before(before) || msg.Timestamp.After(after) {
		t.Fatalf("Timestamp %v not within expected window", msg.Timestamp)
	}
}

func TestProtocolConstants(t *testing.T) {
	if ProtocolVersion == "" {
		t.Fatal("ProtocolVersion is empty")
	}
	if DefaultRelay != "croc.schollz.com:9009" {
		t.Fatalf("DefaultRelay = %q; want croc.schollz.com:9009", DefaultRelay)
	}
	if ChunkSize != 512*1024 {
		t.Fatalf("ChunkSize = %d; want 524288", ChunkSize)
	}
	if RoomKeySize != 32 {
		t.Fatalf("RoomKeySize = %d; want 32 (AES-256)", RoomKeySize)
	}
	if DefaultHeartbeatInterval <= 0 || DefaultPeerTimeout <= DefaultHeartbeatInterval {
		t.Fatalf("liveness defaults invalid: heartbeat=%v timeout=%v",
			DefaultHeartbeatInterval, DefaultPeerTimeout)
	}
}

func TestSentinelErrorsDistinctAndMatchable(t *testing.T) {
	sentinels := map[string]error{
		"ErrNotImplemented":    ErrNotImplemented,
		"ErrInvalidMessage":    ErrInvalidMessage,
		"ErrUnauthorized":      ErrUnauthorized,
		"ErrRoomNotFound":      ErrRoomNotFound,
		"ErrPeerOffline":       ErrPeerOffline,
		"ErrP2PUnavailable":    ErrP2PUnavailable,
		"ErrFileNotFound":      ErrFileNotFound,
		"ErrChunkUnavailable":  ErrChunkUnavailable,
		"ErrChunkHashMismatch": ErrChunkHashMismatch,
		"ErrFileIncomplete":    ErrFileIncomplete,
	}

	seen := make(map[error]string, len(sentinels))
	for name, err := range sentinels {
		if err == nil {
			t.Fatalf("%s is nil", name)
		}
		if !strings.HasPrefix(err.Error(), "protocol: ") {
			t.Fatalf("%s message = %q; want 'protocol: ' prefix", name, err.Error())
		}
		if other, dup := seen[err]; dup {
			t.Fatalf("%s and %s are the same sentinel", name, other)
		}
		seen[err] = name
	}

	// Sentinels must be matchable through %w wrapping.
	wrapped := errors.Join(ErrUnauthorized, errors.New("context"))
	if !errors.Is(wrapped, ErrUnauthorized) {
		t.Fatal("errors.Is(wrapped, ErrUnauthorized) = false; want true")
	}
	if errors.Is(wrapped, ErrFileNotFound) {
		t.Fatal("errors.Is(wrapped, ErrFileNotFound) = true; want false")
	}
}

func TestHandshakeRolesOpposite(t *testing.T) {
	if HandshakeInitiator == HandshakeResponder {
		t.Fatal("HandshakeInitiator == HandshakeResponder; roles must differ")
	}
}

func TestPeerInfoJSONRoundTrip(t *testing.T) {
	in := PeerInfo{
		ID:          "peer-1",
		Name:        "alice",
		Addr:        "203.0.113.7:4433",
		LocalAddr:   "192.168.1.7:4433",
		NAT:         NATSTUN,
		JoinOrder:   3,
		Coordinator: true,
		Status:      PeerOnline,
		JoinedAt:    time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal PeerInfo: %v", err)
	}
	var out PeerInfo
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal PeerInfo: %v", err)
	}
	if !out.JoinedAt.Equal(in.JoinedAt) {
		t.Fatalf("JoinedAt = %v; want %v", out.JoinedAt, in.JoinedAt)
	}
	// Compare the remaining fields via a normalised copy (time already checked).
	in.JoinedAt, out.JoinedAt = time.Time{}, time.Time{}
	if out != in {
		t.Fatalf("PeerInfo round trip = %+v; want %+v", out, in)
	}
}

func TestPeerInfoOmitEmptyAddr(t *testing.T) {
	data, err := json.Marshal(PeerInfo{ID: "peer-1"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(data)
	// "addr" must be omitted when empty; "local_addr" must likewise.
	if strings.Contains(s, `"addr":`) {
		t.Fatalf("empty Addr not omitted: %s", s)
	}
	if strings.Contains(s, `"local_addr":`) {
		t.Fatalf("empty LocalAddr not omitted: %s", s)
	}
}

func TestControlMessageJSONRoundTrip(t *testing.T) {
	msg := NewControlMessage(MsgFileAnnounce, "room-1", "peer-1")
	msg.Term = 4
	msg.Seq = 9
	msg.File = &FileMeta{
		ID:        "file-1",
		Name:      "movie.bin",
		Size:      1024,
		ChunkSize: ChunkSize,
		NumChunks: 1,
		SHA256:    "deadbeef",
		OwnerID:   "peer-1",
	}
	msg.Peers = []PeerInfo{{ID: "peer-1"}, {ID: "peer-2"}}

	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal ControlMessage: %v", err)
	}
	var out ControlMessage
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal ControlMessage: %v", err)
	}
	if out.Type != msg.Type || out.Term != msg.Term || out.Seq != msg.Seq {
		t.Fatalf("envelope fields mismatch: %+v", out)
	}
	if out.File == nil || out.File.ID != "file-1" || out.File.NumChunks != 1 {
		t.Fatalf("File = %+v; want file-1 with 1 chunk", out.File)
	}
	if len(out.Peers) != 2 {
		t.Fatalf("Peers len = %d; want 2", len(out.Peers))
	}
}

func TestJoinPayloadAuthTokenRoundTrip(t *testing.T) {
	in := JoinPayload{
		Peer:      &PeerInfo{ID: "peer-1", Name: "alice"},
		AuthToken: []byte("hmac-token"),
	}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal JoinPayload: %v", err)
	}
	var out JoinPayload
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal JoinPayload: %v", err)
	}
	if out.Peer == nil || out.Peer.ID != "peer-1" {
		t.Fatalf("Peer = %+v; want peer-1", out.Peer)
	}
	if string(out.AuthToken) != "hmac-token" {
		t.Fatalf("AuthToken = %q; want hmac-token", out.AuthToken)
	}
}

func TestFileMetaChunkHashesMarshal(t *testing.T) {
	meta := FileMeta{
		ID:          "file-1",
		NumChunks:   2,
		ChunkHashes: make([]byte, 2*32),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatalf("marshal FileMeta: %v", err)
	}
	var out FileMeta
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal FileMeta: %v", err)
	}
	if len(out.ChunkHashes) != 64 {
		t.Fatalf("ChunkHashes len = %d; want 64", len(out.ChunkHashes))
	}
}
