package transport

import (
	"bytes"
	"io"
	"net"
	"sync/atomic"
	"testing"
)

// writeCountingConn wraps a net.Conn and counts the number of Write calls made
// by secureStream.
type writeCountingConn struct {
	net.Conn
	writes atomic.Int64
}

func (c *writeCountingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// TestSecureStreamSingleWriteCoalescing verifies that one Write on a
// secureStream produces exactly one write to the underlying connection: the
// 4-byte length header and the ciphertext are coalesced into a single buffer so
// a relay tunnel sends a chunk as one croc message instead of two.
func TestSecureStreamSingleWriteCoalescing(t *testing.T) {
	key := newRoomKey(t)
	sec := newTestSecurity(t, key)

	clientRaw, serverRaw := net.Pipe()
	defer clientRaw.Close()
	defer serverRaw.Close()

	counter := &writeCountingConn{Conn: clientRaw}
	writer := newSecureStream(counter, sec)
	reader := newSecureStream(serverRaw, sec)

	payload := bytes.Repeat([]byte{0x5A}, 512*1024)

	writeErr := make(chan error, 1)
	go func() {
		_, err := writer.Write(payload)
		writeErr <- err
	}()

	got := make([]byte, len(payload))
	if _, err := io.ReadFull(reader, got); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("decoded payload differs from input")
	}
	if n := counter.writes.Load(); n != 1 {
		t.Fatalf("secureStream.Write used %d underlying writes, want 1", n)
	}
}
