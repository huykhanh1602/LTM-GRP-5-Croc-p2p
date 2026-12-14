package chunker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"strings"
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

	if msgType != WireTypeRequest {
		t.Fatalf("got msgType %d, want %d", msgType, WireTypeRequest)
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
	if msgType != WireTypeData {
		t.Fatalf("got resp msgType %d, want %d", msgType, WireTypeData)
	}
	decoded, err := DecodeChunkData(respPayload)
	if err != nil {
		t.Fatalf("DecodeChunkData: %v", err)
	}
	if decoded.FileID != dataResp.FileID || decoded.Index != dataResp.Index {
		t.Fatalf("decoded header = %q#%d, want %q#%d", decoded.FileID, decoded.Index, dataResp.FileID, dataResp.Index)
	}
	if !bytes.Equal(decoded.Data, dataPayload) {
		t.Fatal("decoded chunk payload differs from original")
	}
	if !strings.EqualFold(decoded.SHA256, dataResp.SHA256) {
		t.Fatalf("decoded hash = %s, want %s", decoded.SHA256, dataResp.SHA256)
	}
}

// countingWriter records how many Write calls a frame uses.
type countingWriter struct {
	writes int
	buf    bytes.Buffer
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.buf.Write(p)
}

// TestWireDataFrameSingleWrite verifies the binary chunk-data framing:
//   - the whole 512 KiB frame is emitted with a single Write call (so the
//     encrypted stream produces exactly one AES-256-GCM frame),
//   - the wire size is payload + a small fixed header (no +33% base64/JSON).
func TestWireDataFrameSingleWrite(t *testing.T) {
	payload := bytes.Repeat([]byte{0xA5}, protocol.ChunkSize)
	sum := sha256.Sum256(payload)
	resp := protocol.ChunkData{
		RoomID:   "room-1",
		FileID:   "file-abc",
		Index:    7,
		Data:     payload,
		SHA256:   hex.EncodeToString(sum[:]),
		SenderID: "peer-2",
	}

	var cw countingWriter
	if err := WriteChunkData(&cw, resp); err != nil {
		t.Fatalf("WriteChunkData: %v", err)
	}
	if cw.writes != 1 {
		t.Fatalf("WriteChunkData used %d Write calls, want 1", cw.writes)
	}
	// 512 KiB + fixed header/frame length: nowhere near the ~33% base64 bloat.
	if cw.buf.Len() > len(payload)+128 {
		t.Fatalf("encoded frame is %d bytes for a %d-byte chunk (expected <= %d)", cw.buf.Len(), len(payload), len(payload)+128)
	}

	msgType, body, err := ReadChunkMessage(bytes.NewReader(cw.buf.Bytes()))
	if err != nil {
		t.Fatalf("ReadChunkMessage: %v", err)
	}
	if msgType != WireTypeData {
		t.Fatalf("msgType = %d, want WireTypeData", msgType)
	}
	got, err := DecodeChunkData(body)
	if err != nil {
		t.Fatalf("DecodeChunkData: %v", err)
	}
	if got.FileID != resp.FileID || got.Index != resp.Index {
		t.Fatalf("header = %q#%d, want %q#%d", got.FileID, got.Index, resp.FileID, resp.Index)
	}
	if !bytes.Equal(got.Data, payload) {
		t.Fatal("payload mismatch after binary frame round-trip")
	}
	if !strings.EqualFold(got.SHA256, resp.SHA256) {
		t.Fatalf("hash = %s, want %s", got.SHA256, resp.SHA256)
	}
}

func TestDecodeChunkDataRejectsTruncatedFrames(t *testing.T) {
	if _, err := DecodeChunkData([]byte{0, 1, 2}); err == nil {
		t.Fatal("expected an error for a truncated data frame")
	}
	// Declared payload longer than the body.
	body := make([]byte, chunkDataHeaderSize)
	body[0], body[1] = 0, 0 // empty file ID
	// index=0, payloadLen=10, hash=32 zero bytes, but no payload follows
	body[2+4] = 0
	body[2+4+4-1] = 10
	if _, err := DecodeChunkData(body); err == nil {
		t.Fatal("expected an error for a mismatched payload length")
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
	if msgType != WireTypeData {
		t.Fatalf("expected WireTypeData (%d), got %d: %s", WireTypeData, msgType, string(payload))
	}
	got, err := DecodeChunkData(payload)
	if err != nil {
		t.Fatalf("DecodeChunkData: %v", err)
	}
	if !bytes.Equal(got.Data, content) {
		t.Fatal("served chunk payload differs from the source file")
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
	if msgTypeBad != WireTypeError {
		t.Fatalf("expected WireTypeError (%d), got %d: %s", WireTypeError, msgTypeBad, string(payloadBad))
	}
}
