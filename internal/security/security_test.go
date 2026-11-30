package security

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// duplexPipe joins two io.Pipe halves into one full-duplex ReadWriteCloser, the
// in-memory equivalent of a socket for a two-way PAKE exchange.
type duplexPipe struct {
	reader *io.PipeReader
	writer *io.PipeWriter
	once   sync.Once
}

func (d *duplexPipe) Read(p []byte) (int, error)  { return d.reader.Read(p) }
func (d *duplexPipe) Write(p []byte) (int, error) { return d.writer.Write(p) }

func (d *duplexPipe) Close() error {
	d.once.Do(func() {
		_ = d.reader.Close()
		_ = d.writer.Close()
	})
	return nil
}

// newDuplexPipe returns the two ends of a full-duplex in-memory stream.
func newDuplexPipe() (io.ReadWriteCloser, io.ReadWriteCloser) {
	ar, aw := io.Pipe()
	br, bw := io.Pipe()
	return &duplexPipe{reader: ar, writer: bw}, &duplexPipe{reader: br, writer: aw}
}

type handshakeResult struct {
	key []byte
	err error
}

// runHandshake drives both ends of a PAKE exchange and returns their results.
func runHandshake(t *testing.T, initiatorSecret, responderSecret string) (handshakeResult, handshakeResult) {
	t.Helper()

	a, b := newDuplexPipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	initiator := NewPAKESecurityProvider()
	responder := NewPAKESecurityProvider()

	initDone := make(chan handshakeResult, 1)
	respDone := make(chan handshakeResult, 1)

	go func() {
		// Closing on completion unblocks the peer when this side aborts after a
		// key-confirmation mismatch (a wrong password), which is what a real
		// transport does when it tears the stream down.
		defer a.Close()
		key, err := initiator.Handshake(ctx, a, initiatorSecret, "room-1", protocol.HandshakeInitiator)
		initDone <- handshakeResult{key: key, err: err}
	}()
	go func() {
		defer b.Close()
		key, err := responder.Handshake(ctx, b, responderSecret, "room-1", protocol.HandshakeResponder)
		respDone <- handshakeResult{key: key, err: err}
	}()

	select {
	case res := <-initDone:
		select {
		case res2 := <-respDone:
			return res, res2
		case <-ctx.Done():
			t.Fatal("responder handshake did not finish")
		}
	case <-ctx.Done():
		t.Fatal("initiator handshake did not finish")
	}
	return handshakeResult{}, handshakeResult{}
}

// TestHandshakeSucceedsWithSharedSecret checks the happy path: both sides derive
// the same session key and can decrypt each other's traffic.
func TestHandshakeSucceedsWithSharedSecret(t *testing.T) {
	initRes, respRes := runHandshake(t, "correct-horse", "correct-horse")

	if initRes.err != nil {
		t.Fatalf("initiator handshake: %v", initRes.err)
	}
	if respRes.err != nil {
		t.Fatalf("responder handshake: %v", respRes.err)
	}
	if len(initRes.key) != KeySize || len(respRes.key) != KeySize {
		t.Fatalf("session keys are %d/%d bytes; want %d", len(initRes.key), len(respRes.key), KeySize)
	}
	if !bytes.Equal(initRes.key, respRes.key) {
		t.Fatal("initiator and responder derived different session keys")
	}

	// Both providers installed the derived key, so they must interoperate.
	initiator := NewPAKESecurityProvider()
	if err := initiator.SetRoomKey(initRes.key); err != nil {
		t.Fatalf("install initiator key: %v", err)
	}
	responder := NewPAKESecurityProvider()
	if err := responder.SetRoomKey(respRes.key); err != nil {
		t.Fatalf("install responder key: %v", err)
	}
	if initiator.Fingerprint() != responder.Fingerprint() {
		t.Fatal("fingerprints differ despite a shared session key")
	}

	msg := []byte("chunk-42-payload")
	sealed, err := initiator.Encrypt(msg)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	opened, err := responder.Decrypt(sealed)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(opened, msg) {
		t.Fatalf("round-trip mismatch: got %q want %q", opened, msg)
	}
}

// TestHandshakeFailsWithWrongSecret checks that a mismatch is rejected with an
// authentication error instead of producing a usable key.
func TestHandshakeFailsWithWrongSecret(t *testing.T) {
	initRes, respRes := runHandshake(t, "wrong-secret", "right-secret")

	if initRes.err == nil && respRes.err == nil {
		t.Fatal("handshake succeeded with mismatched secrets")
	}
	if initRes.key != nil || respRes.key != nil {
		t.Fatal("a failed handshake returned a key")
	}
	if !errors.Is(initRes.err, protocol.ErrUnauthorized) && !errors.Is(respRes.err, protocol.ErrUnauthorized) {
		t.Fatalf("errors = %v / %v; want at least one to wrap protocol.ErrUnauthorized", initRes.err, respRes.err)
	}
}

// TestSetRoomKeyEncryptDecrypt covers the AES-256-GCM primitive: correct keys
// round-trip, while a wrong key or a tampered ciphertext is rejected.
func TestSetRoomKeyEncryptDecrypt(t *testing.T) {
	key := make([]byte, protocol.RoomKeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate key: %v", err)
	}

	provider := NewPAKESecurityProvider()
	if err := provider.SetRoomKey(key); err != nil {
		t.Fatalf("SetRoomKey: %v", err)
	}
	if provider.Fingerprint() == "" {
		t.Fatal("Fingerprint is empty after installing a key")
	}
	if got := provider.RoomKey(); !bytes.Equal(got, key) {
		t.Fatal("RoomKey returned a different key")
	}

	plaintext := []byte("the quick brown fox")
	sealed, err := provider.Encrypt(plaintext)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	opened, err := provider.Decrypt(sealed)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Equal(opened, plaintext) {
		t.Fatalf("round-trip mismatch: got %q want %q", opened, plaintext)
	}

	// Each Encrypt uses a fresh nonce.
	otherSealed, err := provider.Encrypt(plaintext)
	if err != nil {
		t.Fatalf("second Encrypt: %v", err)
	}
	if bytes.Equal(sealed, otherSealed) {
		t.Fatal("Encrypt reused a nonce (two identical ciphertexts)")
	}

	// A different key must not decrypt the payload.
	wrongKey := make([]byte, protocol.RoomKeySize)
	if _, err := rand.Read(wrongKey); err != nil {
		t.Fatalf("generate wrong key: %v", err)
	}
	wrong := NewPAKESecurityProvider()
	if err := wrong.SetRoomKey(wrongKey); err != nil {
		t.Fatalf("SetRoomKey(wrong): %v", err)
	}
	if _, err := wrong.Decrypt(sealed); err == nil {
		t.Fatal("decryption with the wrong key unexpectedly succeeded")
	}

	// Tampering with the ciphertext must fail authentication.
	tampered := append([]byte(nil), sealed...)
	tampered[len(tampered)-1] ^= 0xFF
	if _, err := provider.Decrypt(tampered); err == nil {
		t.Fatal("decryption of a tampered ciphertext unexpectedly succeeded")
	}

	// Truncated input must be rejected before touching the AEAD.
	if _, err := provider.Decrypt([]byte{1, 2, 3}); err == nil {
		t.Fatal("decryption of truncated ciphertext unexpectedly succeeded")
	}
}

// TestEncryptWithoutKeyFails makes sure a provider without a room key refuses to
// encrypt or decrypt.
func TestEncryptWithoutKeyFails(t *testing.T) {
	provider := NewPAKESecurityProvider()
	if _, err := provider.Encrypt([]byte("data")); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("Encrypt without key = %v; want protocol.ErrUnauthorized", err)
	}
	if _, err := provider.Decrypt([]byte("data")); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("Decrypt without key = %v; want protocol.ErrUnauthorized", err)
	}
	if provider.Fingerprint() != "" {
		t.Fatal("Fingerprint should be empty without a key")
	}
}

// TestSetRoomKeyRejectsWrongLength checks the AES-256 key-size guard.
func TestSetRoomKeyRejectsWrongLength(t *testing.T) {
	provider := NewPAKESecurityProvider()
	if err := provider.SetRoomKey([]byte("short")); err == nil {
		t.Fatal("SetRoomKey accepted a key of the wrong length")
	}
	if err := provider.SetRoomKey(make([]byte, protocol.RoomKeySize)); err != nil {
		t.Fatalf("SetRoomKey rejected a valid 32-byte key: %v", err)
	}
}
