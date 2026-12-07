// Package security implements PAKE room authentication and AES-256-GCM
// encryption for croc-p2p.
package security

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
	"github.com/schollz/pake/v3"
	"golang.org/x/crypto/hkdf"
)

const (
	KeySize          = protocol.RoomKeySize
	FingerprintBytes = 8
	maxPAKEFrameSize = 64 * 1024
	handshakeTimeout = 15 * time.Second
	paKECurve        = "p256"
)

var _ protocol.SecurityProvider = (*PAKESecurityProvider)(nil)

// PAKESecurityProvider stores the derived room key and its AEAD instance.
type PAKESecurityProvider struct {
	mu          sync.RWMutex
	handshakeMu sync.Mutex
	roomKey     []byte
	aead        cipher.AEAD
	fingerprint string
}

func NewPAKESecurityProvider() *PAKESecurityProvider {
	return &PAKESecurityProvider{}
}

// Handshake exchanges one length-prefixed PAKE message in each direction.
// The connection must be a clean, full-duplex byte stream: any relay-level
// keepalive bytes must be removed by the signaling/transport adapter before
// this method receives the stream.
func (p *PAKESecurityProvider) Handshake(ctx context.Context, conn io.ReadWriteCloser, secret, roomID string, role protocol.HandshakeRole) ([]byte, error) {
	p.handshakeMu.Lock()
	defer p.handshakeMu.Unlock()

	if secret == "" {
		return nil, fmt.Errorf("security: empty room secret: %w", protocol.ErrUnauthorized)
	}
	if roomID == "" || conn == nil {
		return nil, fmt.Errorf("security: room id and handshake connection are required: %w", protocol.ErrInvalidMessage)
	}
	if role != protocol.HandshakeInitiator && role != protocol.HandshakeResponder {
		return nil, fmt.Errorf("security: invalid handshake role %d: %w", role, protocol.ErrInvalidMessage)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	stopDeadline := applyContextDeadline(ctx, conn)
	defer stopDeadline()
	p.clearRoomKey()

	// The room ID is pair-scoped under the selected full-mesh design. Binding it
	// as a PAKE identity prevents a successful exchange from being reused in a
	// different room. The library's role values are 0 (A) and 1 (B).
	roleID := int(role)
	pakeState, err := pake.InitCurveWithIdentities(
		[]byte(secret), roleID, paKECurve,
		[]byte("croc-p2p/room/v1/"+roomID),
		[]byte("croc-p2p/pair/v1"),
	)
	if err != nil {
		return nil, fmt.Errorf("security: initialize PAKE: %w", err)
	}

	if role == protocol.HandshakeInitiator {
		// PAKE role A sends its initial public state, then consumes B's response.
		if err := writePAKEFrame(conn, pakeState.Bytes()); err != nil {
			return nil, fmt.Errorf("security: send PAKE offer: %w", err)
		}
		response, err := readPAKEFrame(conn)
		if err != nil {
			return nil, fmt.Errorf("security: receive PAKE response: %w", err)
		}
		if err := pakeState.Update(response); err != nil {
			return nil, fmt.Errorf("security: verify PAKE response: %w", protocol.ErrUnauthorized)
		}
	} else {
		// PAKE role B first consumes A's offer, then sends its response.
		offer, err := readPAKEFrame(conn)
		if err != nil {
			return nil, fmt.Errorf("security: receive PAKE offer: %w", err)
		}
		if err := pakeState.Update(offer); err != nil {
			return nil, fmt.Errorf("security: verify PAKE offer: %w", protocol.ErrUnauthorized)
		}
		if err := writePAKEFrame(conn, pakeState.Bytes()); err != nil {
			return nil, fmt.Errorf("security: send PAKE response: %w", err)
		}
	}
	if !pakeState.HaveSessionKey() {
		return nil, fmt.Errorf("security: PAKE did not establish a session key: %w", protocol.ErrUnauthorized)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	sharedSecret, err := pakeState.SessionKey()
	if err != nil {
		return nil, fmt.Errorf("security: read PAKE session key: %w", err)
	}
	key, err := deriveRoomKey(sharedSecret, roomID)
	if err != nil {
		return nil, fmt.Errorf("security: derive room key: %w", err)
	}
	if err := confirmKey(conn, key, roomID, role); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.SetRoomKey(key); err != nil {
		return nil, err
	}
	return append([]byte(nil), key...), nil
}

// SetRoomKey installs an already-derived AES-256 room key.
func (p *PAKESecurityProvider) SetRoomKey(key []byte) error {
	if len(key) != KeySize {
		return fmt.Errorf("security: room key must be %d bytes, got %d: %w", KeySize, len(key), protocol.ErrUnauthorized)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return fmt.Errorf("security: create AES cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("security: create GCM: %w", err)
	}
	sum := sha256.Sum256(key)

	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.roomKey)
	p.roomKey = append([]byte(nil), key...)
	p.aead = aead
	p.fingerprint = hex.EncodeToString(sum[:FingerprintBytes])
	return nil
}

// RoomKey returns a defensive copy of the installed key.
func (p *PAKESecurityProvider) RoomKey() []byte {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]byte(nil), p.roomKey...)
}

// SignJoin returns an HMAC-SHA256 over roomID + ":" + peerID keyed with the
// room key. Every member derives it from the same PAKE-shared RoomKey, so a
// matching token proves the sender completed the handshake and holds the key.
func (p *PAKESecurityProvider) SignJoin(roomID, peerID string) ([]byte, error) {
	key := p.RoomKey()
	if len(key) == 0 {
		return nil, fmt.Errorf("security: room key not installed: %w", protocol.ErrUnauthorized)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(roomID + ":" + peerID))
	return mac.Sum(nil), nil
}

// VerifyJoin reports whether token is the correct JOIN signature for peerID in
// roomID. Missing or forged tokens return false. The comparison is constant
// time to avoid leaking the expected MAC through timing.
func (p *PAKESecurityProvider) VerifyJoin(roomID, peerID string, token []byte) bool {
	expected, err := p.SignJoin(roomID, peerID)
	if err != nil || len(token) != len(expected) {
		return false
	}
	return hmac.Equal(expected, token)
}

func (p *PAKESecurityProvider) Fingerprint() string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.fingerprint
}

func (p *PAKESecurityProvider) clearRoomKey() {
	p.mu.Lock()
	defer p.mu.Unlock()
	clear(p.roomKey)
	p.roomKey = nil
	p.aead = nil
	p.fingerprint = ""
}

// Encrypt seals plaintext with AES-256-GCM and prefixes the random nonce.
func (p *PAKESecurityProvider) Encrypt(plaintext []byte) ([]byte, error) {
	p.mu.RLock()
	aead := p.aead
	p.mu.RUnlock()
	if aead == nil {
		return nil, fmt.Errorf("security: room key not installed: %w", protocol.ErrUnauthorized)
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("security: generate nonce: %w", err)
	}
	return aead.Seal(nonce, nonce, plaintext, nil), nil
}

// Decrypt opens a ciphertext produced by Encrypt.
func (p *PAKESecurityProvider) Decrypt(ciphertext []byte) ([]byte, error) {
	p.mu.RLock()
	aead := p.aead
	p.mu.RUnlock()
	if aead == nil {
		return nil, fmt.Errorf("security: room key not installed: %w", protocol.ErrUnauthorized)
	}
	if len(ciphertext) < aead.NonceSize()+aead.Overhead() {
		return nil, errors.New("security: ciphertext is shorter than nonce and authentication tag")
	}
	nonce := ciphertext[:aead.NonceSize()]
	plaintext, err := aead.Open(nil, nonce, ciphertext[aead.NonceSize():], nil)
	if err != nil {
		return nil, fmt.Errorf("security: decrypt payload: %w", err)
	}
	return plaintext, nil
}

func deriveRoomKey(sharedSecret []byte, roomID string) ([]byte, error) {
	if len(sharedSecret) == 0 || roomID == "" {
		return nil, protocol.ErrInvalidMessage
	}
	info := []byte("croc-p2p/aes-256-gcm/room-key/v1/" + roomID)
	key := make([]byte, KeySize)
	reader := hkdf.New(sha256.New, sharedSecret, []byte("croc-p2p/PAKE/v1"), info)
	if _, err := io.ReadFull(reader, key); err != nil {
		return nil, err
	}
	return key, nil
}

func writePAKEFrame(w io.Writer, payload []byte) error {
	if len(payload) == 0 || len(payload) > maxPAKEFrameSize {
		return fmt.Errorf("security: invalid PAKE frame size %d: %w", len(payload), protocol.ErrInvalidMessage)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if err := writeFull(w, header[:]); err != nil {
		return err
	}
	return writeFull(w, payload)
}

func readPAKEFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxPAKEFrameSize {
		return nil, fmt.Errorf("security: invalid PAKE frame size %d: %w", size, protocol.ErrInvalidMessage)
	}
	payload := make([]byte, int(size))
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// confirmKey makes an incorrect password fail during the handshake. The PAKE
// exchange derives the key on both sides, but key confirmation is still needed
// to prove they derived the same value.
func confirmKey(conn io.ReadWriteCloser, key []byte, roomID string, role protocol.HandshakeRole) error {
	localRole, remoteRole := "initiator", "responder"
	if role == protocol.HandshakeResponder {
		localRole, remoteRole = remoteRole, localRole
	}
	localTag := keyConfirmation(key, roomID, localRole)
	remoteTag := keyConfirmation(key, roomID, remoteRole)
	if role == protocol.HandshakeInitiator {
		if err := writePAKEFrame(conn, localTag); err != nil {
			return fmt.Errorf("security: send key confirmation: %w", err)
		}
		got, err := readPAKEFrame(conn)
		if err != nil {
			// A wrong password makes the responder fail before it replies; a
			// closed stream or truncated frame here therefore means the peer
			// could not confirm the key.
			return fmt.Errorf("security: receive key confirmation: %v: %w", err, protocol.ErrUnauthorized)
		}
		if !hmac.Equal(got, remoteTag) {
			return fmt.Errorf("security: peer derived a different key: %w", protocol.ErrUnauthorized)
		}
		return nil
	}

	got, err := readPAKEFrame(conn)
	if err != nil {
		return fmt.Errorf("security: receive key confirmation: %v: %w", err, protocol.ErrUnauthorized)
	}
	if !hmac.Equal(got, remoteTag) {
		return fmt.Errorf("security: peer derived a different key: %w", protocol.ErrUnauthorized)
	}
	if err := writePAKEFrame(conn, localTag); err != nil {
		return fmt.Errorf("security: send key confirmation: %w", err)
	}
	return nil
}

func keyConfirmation(key []byte, roomID, role string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("croc-p2p/PAKE-confirm/v1/" + role + "/" + roomID))
	return mac.Sum(nil)
}

// net.Conn supports deadlines; generic in-memory/test streams may not. The
// deadline callback makes a blocked network handshake return on cancellation.
func applyContextDeadline(ctx context.Context, conn io.ReadWriteCloser) func() {
	setDeadline, ok := conn.(interface{ SetDeadline(time.Time) error })
	if !ok {
		return func() {}
	}
	deadline := time.Now().Add(handshakeTimeout)
	if ctxDeadline, exists := ctx.Deadline(); exists {
		if ctxDeadline.Before(deadline) {
			deadline = ctxDeadline
		}
	}
	_ = setDeadline.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = setDeadline.SetDeadline(time.Now()) })
	return func() {
		stop()
		_ = setDeadline.SetDeadline(time.Time{})
	}
}
