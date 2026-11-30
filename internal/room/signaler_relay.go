package room

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// Control-plane frames on the croc relay are length-prefixed. The first byte
// tells the receiver whether the JSON envelope is sealed with the room key, so
// a frame can be decoded correctly regardless of when it was sent:
//
//   - lobby frames (roomID#lobby) are always plaintext: they carry the PAKE
//     handshake and the JOIN that happens before a room key exists. Marking them
//     explicitly prevents a not-yet-authenticated peer from ever attempting an
//     AES-GCM open (which would fail) on an unauthenticated frame.
//   - pair-room frames (roomID#idA-idB) are sealed with the room's
//     SecurityProvider once a RoomKey is installed, so any observer (including
//     the relay itself) only sees ciphertext.
const (
	// controlFramePlain marks a JSON envelope that was not encrypted.
	controlFramePlain byte = 0x00
	// controlFrameEncrypted marks a blob sealed by SecurityProvider.Encrypt.
	controlFrameEncrypted byte = 0x01

	// maxControlFrame caps one framed control message (64 MiB, matching the
	// data-plane secure frame limit).
	maxControlFrame = 64 << 20
)

// pairRoomID builds the deterministic two-peer relay room name shared by both
// members: "<roomID>#<minID>-<maxID>". Ordering the IDs keeps both sides on the
// same room without extra negotiation.
func pairRoomID(roomID, a, b string) string {
	small, large := a, b
	if large < small {
		small, large = large, small
	}
	return fmt.Sprintf("%s#%s-%s", roomID, small, large)
}

// isPairRoom reports whether roomID is a coordinator pair channel
// ("<roomID>#<idA>-<idB>") rather than the waiting room or a data-plane room.
func isPairRoom(roomID string) bool {
	idx := strings.LastIndex(roomID, "#")
	if idx < 0 {
		return false
	}
	suffix := roomID[idx+1:]
	if suffix == "" || suffix == "lobby" || strings.HasPrefix(suffix, "data-") {
		return false
	}
	parts := strings.SplitN(suffix, "-", 2)
	return len(parts) == 2 && parts[0] != "" && parts[1] != ""
}

// marshalControlFrame serializes msg into a tagged, optionally encrypted frame.
//
// Encryption is applied only when a SecurityProvider with an installed RoomKey
// is supplied and the message travels on a pair channel. Lobby traffic and
// pre-handshake traffic therefore stay readable, while authenticated pair
// traffic is sealed end to end.
func marshalControlFrame(msg protocol.ControlMessage, sec protocol.SecurityProvider, roomID string) ([]byte, error) {
	payload, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("room: marshal control frame: %w", err)
	}

	if sec != nil && sec.Fingerprint() != "" && isPairRoom(roomID) {
		sealed, err := sec.Encrypt(payload)
		if err != nil {
			return nil, fmt.Errorf("room: encrypt control frame for %q: %w", roomID, err)
		}
		return append([]byte{controlFrameEncrypted}, sealed...), nil
	}

	frame := make([]byte, 0, len(payload)+1)
	frame = append(frame, controlFramePlain)
	frame = append(frame, payload...)
	return frame, nil
}

// unmarshalControlFrame decodes a frame produced by marshalControlFrame. A frame
// marked encrypted must be opened with the room key; a frame marked plaintext is
// never passed to the AEAD, so lobby/handshake traffic cannot produce a
// spurious decryption error.
func unmarshalControlFrame(frame []byte, sec protocol.SecurityProvider, roomID string) (protocol.ControlMessage, error) {
	if len(frame) < 1 {
		return protocol.ControlMessage{}, fmt.Errorf("room: empty control frame: %w", protocol.ErrInvalidMessage)
	}

	payload := frame[1:]
	switch frame[0] {
	case controlFramePlain:
		// Nothing to do; the envelope is already plaintext.
	case controlFrameEncrypted:
		if sec == nil {
			return protocol.ControlMessage{}, fmt.Errorf("room: encrypted control frame but no security provider for %q: %w", roomID, protocol.ErrUnauthorized)
		}
		plaintext, err := sec.Decrypt(payload)
		if err != nil {
			return protocol.ControlMessage{}, fmt.Errorf("room: decrypt control frame for %q: %w", roomID, err)
		}
		payload = plaintext
	default:
		return protocol.ControlMessage{}, fmt.Errorf("room: unknown control frame tag 0x%02x: %w", frame[0], protocol.ErrInvalidMessage)
	}

	var msg protocol.ControlMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return protocol.ControlMessage{}, fmt.Errorf("room: decode control frame: %w", err)
	}
	return msg, nil
}

// writeControlFrame writes one tagged control frame over a relay byte stream.
func writeControlFrame(w io.Writer, msg protocol.ControlMessage, sec protocol.SecurityProvider, roomID string) error {
	frame, err := marshalControlFrame(msg, sec, roomID)
	if err != nil {
		return err
	}
	if len(frame) > maxControlFrame {
		return fmt.Errorf("room: control frame too large (%d bytes): %w", len(frame), protocol.ErrInvalidMessage)
	}

	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(frame)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err = w.Write(frame)
	return err
}

// readControlFrame reads one length-prefixed control frame and decodes it with
// the supplied room key (when the frame is encrypted).
func readControlFrame(r io.Reader, sec protocol.SecurityProvider, roomID string) (protocol.ControlMessage, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return protocol.ControlMessage{}, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxControlFrame {
		return protocol.ControlMessage{}, fmt.Errorf("room: invalid control frame size %d: %w", size, protocol.ErrInvalidMessage)
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(r, frame); err != nil {
		return protocol.ControlMessage{}, err
	}
	return unmarshalControlFrame(frame, sec, roomID)
}
