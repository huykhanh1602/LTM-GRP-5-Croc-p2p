package chunker

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const (
	// Wire message type tags for framing chunk requests and responses.
	// Exported so higher layers (internal/p2p) can drive the same wire protocol
	// instead of re-implementing framing.
	WireTypeRequest byte = 1
	WireTypeData    byte = 2
	WireTypeError   byte = 3

	// maxWireFrame caps a single wire frame (16 MiB) to guard against unbounded
	// memory allocation on malformed or malicious inputs.
	maxWireFrame = 16 << 20

	// defaultWireTimeout is the default I/O deadline for individual chunk requests.
	defaultWireTimeout = 15 * time.Second
	// WireBufferSize reduces small read/write calls on persistent chunk streams.
	WireBufferSize = 64 * 1024
)

// WriteChunkRequest serializes and writes a ChunkRequest frame to w.
func WriteChunkRequest(w io.Writer, req protocol.ChunkRequest) error {
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("chunker wire: marshal request: %w", err)
	}
	return writeFrame(w, WireTypeRequest, payload)
}

// WriteChunkData serializes and writes a ChunkData frame to w.
func WriteChunkData(w io.Writer, data protocol.ChunkData) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("chunker wire: marshal data: %w", err)
	}
	return writeFrame(w, WireTypeData, payload)
}

// WriteChunkError serializes and writes an error message frame to w.
func WriteChunkError(w io.Writer, errMsg string) error {
	return writeFrame(w, WireTypeError, []byte(errMsg))
}

// ReadChunkMessage reads a single framed chunk message from r.
func ReadChunkMessage(r io.Reader) (byte, []byte, error) {
	var header [5]byte // 4-byte length + 1-byte message type
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, err
	}
	length := binary.BigEndian.Uint32(header[:4])
	if length == 0 || length > maxWireFrame {
		return 0, nil, fmt.Errorf("chunker wire: invalid frame length %d", length)
	}
	msgType := header[4]

	payload := make([]byte, length-1)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, fmt.Errorf("chunker wire: read frame payload: %w", err)
	}
	return msgType, payload, nil
}

func writeFrame(w io.Writer, msgType byte, payload []byte) error {
	totalLen := uint32(len(payload) + 1)
	if totalLen > maxWireFrame {
		return fmt.Errorf("chunker wire: frame too large (%d bytes)", totalLen)
	}
	var header [5]byte
	binary.BigEndian.PutUint32(header[:4], totalLen)
	header[4] = msgType

	if _, err := w.Write(header[:]); err != nil {
		return fmt.Errorf("chunker wire: write header: %w", err)
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return fmt.Errorf("chunker wire: write payload: %w", err)
		}
	}
	return nil
}

// ServePeer handles incoming chunk requests on an established data stream (e.g. PeerConn).
// It serves chunks until the client closes the connection or an unrecoverable error occurs.
func ServePeer(ctx context.Context, conn io.ReadWriteCloser, m *Manager) error {
	defer conn.Close()
	reader := bufio.NewReaderSize(conn, WireBufferSize)
	writer := bufio.NewWriterSize(conn, WireBufferSize)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		msgType, payload, err := ReadChunkMessage(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}

		if msgType != WireTypeRequest {
			if err := WriteChunkError(writer, "unexpected message type; expected chunk request"); err != nil {
				return err
			}
			if err := writer.Flush(); err != nil {
				return err
			}
			continue
		}

		var req protocol.ChunkRequest
		if err := json.Unmarshal(payload, &req); err != nil {
			if writeErr := WriteChunkError(writer, fmt.Sprintf("malformed request: %v", err)); writeErr != nil {
				return writeErr
			}
			if flushErr := writer.Flush(); flushErr != nil {
				return flushErr
			}
			continue
		}

		chunkBytes, err := m.ReadChunk(req.FileID, req.Index)
		if err != nil {
			var errMsg string
			if errors.Is(err, protocol.ErrChunkUnavailable) {
				errMsg = protocol.ErrChunkUnavailable.Error()
			} else if errors.Is(err, protocol.ErrFileNotFound) {
				errMsg = protocol.ErrFileNotFound.Error()
			} else {
				errMsg = fmt.Sprintf("failed to read chunk: %v", err)
			}
			if writeErr := WriteChunkError(writer, errMsg); writeErr != nil {
				return writeErr
			}
			if flushErr := writer.Flush(); flushErr != nil {
				return flushErr
			}
			continue
		}

		sum := sha256.Sum256(chunkBytes)
		m.mu.RLock()
		selfID := m.selfID
		m.mu.RUnlock()

		resp := protocol.ChunkData{
			RoomID:   req.RoomID,
			FileID:   req.FileID,
			Index:    req.Index,
			Data:     chunkBytes,
			SHA256:   hex.EncodeToString(sum[:]),
			SenderID: selfID,
		}

		if err := WriteChunkData(writer, resp); err != nil {
			return fmt.Errorf("chunker wire: send chunk data: %w", err)
		}
		if err := writer.Flush(); err != nil {
			return fmt.Errorf("chunker wire: flush chunk data: %w", err)
		}
	}
}

// NewTransportFetcher creates a FetchFunc that connects to source peers using
// the provided TransportProvider, sends a framed ChunkRequest, and reads the
// resulting ChunkData response.
func NewTransportFetcher(tp protocol.TransportProvider, roomID, selfID string) FetchFunc {
	return func(ctx context.Context, source protocol.PeerInfo, req protocol.ChunkRequest) (protocol.ChunkData, error) {
		req.RoomID = roomID
		req.RequesterID = selfID

		conn, err := tp.GetPeerConn(ctx, source)
		if err != nil {
			return protocol.ChunkData{}, fmt.Errorf("chunker: dial peer %s: %w", source.ID, err)
		}
		defer conn.Close()

		if err := WriteChunkRequest(conn, req); err != nil {
			return protocol.ChunkData{}, fmt.Errorf("chunker: send request to %s: %w", source.ID, err)
		}

		msgType, payload, err := ReadChunkMessage(conn)
		if err != nil {
			return protocol.ChunkData{}, fmt.Errorf("chunker: read response from %s: %w", source.ID, err)
		}

		switch msgType {
		case WireTypeData:
			var resp protocol.ChunkData
			if err := json.Unmarshal(payload, &resp); err != nil {
				return protocol.ChunkData{}, fmt.Errorf("chunker: decode chunk data from %s: %w", source.ID, err)
			}
			return resp, nil
		case WireTypeError:
			errStr := string(payload)
			if strings.Contains(errStr, protocol.ErrChunkUnavailable.Error()) {
				return protocol.ChunkData{}, protocol.ErrChunkUnavailable
			}
			if strings.Contains(errStr, protocol.ErrFileNotFound.Error()) {
				return protocol.ChunkData{}, protocol.ErrFileNotFound
			}
			return protocol.ChunkData{}, fmt.Errorf("chunker: peer %s returned error: %s", source.ID, errStr)
		default:
			return protocol.ChunkData{}, fmt.Errorf("chunker: peer %s returned unexpected message type %d", source.ID, msgType)
		}
	}
}
