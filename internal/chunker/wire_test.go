package chunker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

func TestWireRoundTrip(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	req := protocol.ChunkRequest{
		RoomID:      "test-room",
		FileID:      "test-file",
		Index:       42,
		RequesterID: "peer-1",
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- WriteChunkRequest(c1, req)
	}()

	msgType, _, err := ReadChunkMessage(c2)
	if err != nil {
		t.Fatalf("ReadChunkMessage: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("WriteChunkRequest: %v", err)
	}

	if msgType != wireTypeRequest {
		t.Fatalf("got msgType %d, want %d", msgType, wireTypeRequest)
	}

	// Verify Data round trip
	dataPayload := []byte("hello chunk world")
	sum := sha256.Sum256(dataPayload)
	dataResp := protocol.ChunkData{
		RoomID:   "test-room",
		FileID:   "test-file",
		Index:    42,
		Data:     dataPayload,
		SHA256:   hex.EncodeToString(sum[:]),
		SenderID: "peer-2",
	}

	go func() {
		errCh <- WriteChunkData(c2, dataResp)
	}()

	msgType, respPayload, err := ReadChunkMessage(c1)
	if err != nil {
		t.Fatalf("ReadChunkMessage (resp): %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("WriteChunkData: %v", err)
	}
	if msgType != wireTypeData {
		t.Fatalf("got resp msgType %d, want %d", msgType, wireTypeData)
	}
	if len(respPayload) == 0 {
		t.Fatal("empty resp payload")
	}
}

func TestWireServePeer(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "sample.txt")
	content := []byte("croc-p2p chunk wire testing payload")
	if err := os.WriteFile(filePath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	m := New()
	m.SetIdentity("test-room", "seeder-1")
	meta, err := m.PrepareFile(filePath)
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	defer m.Close()

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	go func() {
		_ = ServePeer(ctx, c2, m)
	}()

	// Request chunk 0
	req := protocol.ChunkRequest{
		RoomID:      "test-room",
		FileID:      meta.ID,
		Index:       0,
		RequesterID: "leecher-1",
	}
	if err := WriteChunkRequest(c1, req); err != nil {
		t.Fatalf("WriteChunkRequest: %v", err)
	}

	msgType, payload, err := ReadChunkMessage(c1)
	if err != nil {
		t.Fatalf("ReadChunkMessage: %v", err)
	}
	if msgType != wireTypeData {
		t.Fatalf("expected wireTypeData (%d), got %d: %s", wireTypeData, msgType, string(payload))
	}

	// Request chunk out of bounds
	reqBad := protocol.ChunkRequest{
		RoomID:      "test-room",
		FileID:      meta.ID,
		Index:       999,
		RequesterID: "leecher-1",
	}
	if err := WriteChunkRequest(c1, reqBad); err != nil {
		t.Fatalf("WriteChunkRequest bad: %v", err)
	}

	msgTypeBad, payloadBad, err := ReadChunkMessage(c1)
	if err != nil {
		t.Fatalf("ReadChunkMessage bad: %v", err)
	}
	if msgTypeBad != wireTypeError {
		t.Fatalf("expected wireTypeError (%d), got %d: %s", wireTypeError, msgTypeBad, string(payloadBad))
	}
}
