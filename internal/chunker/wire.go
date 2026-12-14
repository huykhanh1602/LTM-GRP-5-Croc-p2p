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
	"sync"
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

	// WireTimeout is the default I/O deadline applied to an individual chunk
	// request or response frame. Without it a stalled peer could pin a lane
	// forever; callers set it on the connection around each frame read/write.
	WireTimeout = 15 * time.Second
	// WireBufferSize reduces small read/write calls on persistent chunk streams.
	WireBufferSize = 64 * 1024

	// chunkDataHeaderSize is the fixed part of a data frame body:
	// fileIDLen(2) + chunkIndex(4) + payloadLen(4) + hash(32) = 42 bytes,
	// followed by the raw chunk bytes. fileID itself follows the length field.
	chunkDataHeaderSize = 2 + 4 + 4 + sha256.Size
)

// WriteChunkRequest serializes and writes a ChunkRequest frame to w.
func WriteChunkRequest(w io.Writer, req protocol.ChunkRequest) error {
	payload, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("chunker wire: marshal request: %w", err)
	}
	return writeFrame(w, WireTypeRequest, payload)
}

// WriteChunkData writes a ChunkData frame in a pure binary layout:
//
//	[frameLen uint32][msgType=2][fileIDLen uint16][fileID][chunkIndex uint32]
//	[payloadLen uint32][hash 32][raw payload bytes]
//
// The whole frame is assembled into one contiguous buffer and written with a
// single Write call, so a 512 KiB chunk becomes exactly one AES-256-GCM frame
// on the encrypted stream instead of a dozen small ones.
// wireFramePool reuses the large contiguous frame buffer that WriteChunkData
// hands to a single Write call. A 512 KiB chunk is assembled once and then sent;
// returning the buffer to the pool removes one ~512 KiB allocation per served
// chunk, which matters because serveChunk runs this on every chunk of a transfer.
var wireFramePool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, protocol.ChunkSize+512)
		return &buf
	},
}

func WriteChunkData(w io.Writer, data protocol.ChunkData) error {
	fileID := []byte(data.FileID)
	if len(fileID) > 0xffff {
		return fmt.Errorf("chunker wire: file id too long (%d bytes)", len(fileID))
	}
	payloadLen := len(data.Data)
	bodyLen := 1 + chunkDataHeaderSize + len(fileID) + payloadLen
	if bodyLen > maxWireFrame {
		return fmt.Errorf("chunker wire: frame too large (%d bytes)", bodyLen)
	}
	total := 4 + bodyLen

	framePtr := wireFramePool.Get().(*[]byte)
	buf := *framePtr
	if cap(buf) < total {
		buf = make([]byte, total)
	} else {
		buf = buf[:total]
	}
	defer func() {
		*framePtr = buf[:0]
		wireFramePool.Put(framePtr)
	}()

	binary.BigEndian.PutUint32(buf[0:4], uint32(bodyLen))
	off := 4
	buf[off] = WireTypeData
	off++
	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(fileID)))
	off += 2
	copy(buf[off:], fileID)
	off += len(fileID)
	binary.BigEndian.PutUint32(buf[off:off+4], data.Index)
	off += 4
	binary.BigEndian.PutUint32(buf[off:off+4], uint32(payloadLen))
	off += 4

	var hash [sha256.Size]byte
	if decoded, err := hex.DecodeString(data.SHA256); err == nil && len(decoded) == sha256.Size {
		copy(hash[:], decoded)
	} else {
		hash = sha256.Sum256(data.Data)
	}
	copy(buf[off:off+sha256.Size], hash[:])
	off += sha256.Size
	copy(buf[off:], data.Data)

	if _, err := w.Write(buf); err != nil {
		return fmt.Errorf("chunker wire: write data frame: %w", err)
	}
	return nil
}

// DecodeChunkData decodes the binary body returned by ReadChunkMessage for a
// WireTypeData frame.
func DecodeChunkData(payload []byte) (protocol.ChunkData, error) {
	if len(payload) < chunkDataHeaderSize {
		return protocol.ChunkData{}, fmt.Errorf("chunker wire: data frame too short (%d bytes)", len(payload))
	}
	fileIDLen := int(binary.BigEndian.Uint16(payload[0:2]))
	off := 2
	if len(payload) < off+fileIDLen+chunkDataHeaderSize-2 {
		return protocol.ChunkData{}, fmt.Errorf("chunker wire: truncated data frame header")
	}
	fileID := string(payload[off : off+fileIDLen])
	off += fileIDLen
	index := binary.BigEndian.Uint32(payload[off : off+4])
	off += 4
	payloadLen := binary.BigEndian.Uint32(payload[off : off+4])
	off += 4
	hash := payload[off : off+sha256.Size]
	off += sha256.Size
	if uint64(payloadLen) > uint64(maxWireFrame) || int(payloadLen) != len(payload)-off {
		return protocol.ChunkData{}, fmt.Errorf("chunker wire: invalid data payload length %d (have %d)", payloadLen, len(payload)-off)
	}
	return protocol.ChunkData{
		FileID: fileID,
		Index:  index,
		Data:   payload[off : off+int(payloadLen)],
		SHA256: hex.EncodeToString(hash),
	}, nil
}

// WriteChunkError serializes and writes an error message frame to w.
func WriteChunkError(w io.Writer, errMsg string) error {
	return writeFrame(w, WireTypeError, []byte(errMsg))
}

// ReadChunkMessage reads a single framed chunk message from r. The returned
// payload is the frame body after the one-byte message type: JSON for requests
// and errors, and the binary layout decoded by DecodeChunkData for data frames.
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
	buf := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(buf[:4], totalLen)
	buf[4] = msgType
	copy(buf[5:], payload)
	if _, err := w.Write(buf); err != nil {
		return fmt.Errorf("chunker wire: write frame: %w", err)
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
			resp, err := DecodeChunkData(payload)
			if err != nil {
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
