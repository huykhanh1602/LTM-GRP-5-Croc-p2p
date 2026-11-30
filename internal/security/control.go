package security

import (
	"encoding/json"
	"fmt"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const (
	controlFramePlain     byte = 0x00
	controlFrameEncrypted byte = 0x01
)

// MarshalControlFrame serializes a control message and adds a one-byte mode
// tag. A nil provider is only for pre-authentication lobby traffic. Once a
// provider has a key, control messages are sealed with AES-GCM.
func MarshalControlFrame(provider protocol.SecurityProvider, message protocol.ControlMessage) ([]byte, error) {
	if message.Version != protocol.ProtocolVersion || message.Type == "" {
		return nil, fmt.Errorf("security: invalid control message envelope: %w", protocol.ErrInvalidMessage)
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("security: marshal control message: %w", err)
	}

	if provider == nil {
		return append([]byte{controlFramePlain}, payload...), nil
	}
	if provider.Fingerprint() == "" {
		return nil, fmt.Errorf("security: control provider has no room key: %w", protocol.ErrUnauthorized)
	}
	ciphertext, err := provider.Encrypt(payload)
	if err != nil {
		return nil, fmt.Errorf("security: encrypt control message: %w", err)
	}
	return append([]byte{controlFrameEncrypted}, ciphertext...), nil
}

// UnmarshalControlFrame decodes a tagged control frame. It rejects plaintext
// after a key has been installed, preventing an attacker from downgrading an
// authenticated control channel.
func UnmarshalControlFrame(provider protocol.SecurityProvider, frame []byte) (protocol.ControlMessage, error) {
	if len(frame) < 2 {
		return protocol.ControlMessage{}, fmt.Errorf("security: short control frame: %w", protocol.ErrInvalidMessage)
	}

	payload := frame[1:]
	switch frame[0] {
	case controlFramePlain:
		if provider != nil && provider.Fingerprint() != "" {
			return protocol.ControlMessage{}, fmt.Errorf("security: plaintext on authenticated control channel: %w", protocol.ErrUnauthorized)
		}
	case controlFrameEncrypted:
		if provider == nil || provider.Fingerprint() == "" {
			return protocol.ControlMessage{}, fmt.Errorf("security: encrypted control frame without room key: %w", protocol.ErrUnauthorized)
		}
		plaintext, err := provider.Decrypt(payload)
		if err != nil {
			return protocol.ControlMessage{}, fmt.Errorf("security: decrypt control message: %w", err)
		}
		payload = plaintext
	default:
		return protocol.ControlMessage{}, fmt.Errorf("security: unknown control frame tag 0x%02x: %w", frame[0], protocol.ErrInvalidMessage)
	}

	var message protocol.ControlMessage
	if err := json.Unmarshal(payload, &message); err != nil {
		return protocol.ControlMessage{}, fmt.Errorf("security: unmarshal control message: %w", protocol.ErrInvalidMessage)
	}
	if message.Version != protocol.ProtocolVersion || message.Type == "" {
		return protocol.ControlMessage{}, fmt.Errorf("security: invalid control message envelope: %w", protocol.ErrInvalidMessage)
	}
	return message, nil
}
