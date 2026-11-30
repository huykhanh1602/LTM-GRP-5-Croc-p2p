package transport

import (
	"context"
	"fmt"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/room"
	"github.com/schollz/croc/v10/src/comm"
	"github.com/schollz/croc/v10/src/tcp"
)

// crocRelayDialer opens 2-peer relay rooms with croc's TCP relay client and
// adapts the message-framed *comm.Comm to a room.FrameConn.
type crocRelayDialer struct{}

// NewCrocRelayDialer returns a room.RelayDialer backed by
// tcp.ConnectToTCPServer. room.NewWithRelayDialer uses it in production so the
// control plane can run between separate machines via croc.schollz.com.
//
// The returned FrameConn (room.NewCommFrameConn) transparently discards the croc
// relay's periodic 1-byte {0x01} keepalive frames, so they never corrupt the
// PAKE handshake or the framed control decoder.
func NewCrocRelayDialer() room.RelayDialer {
	return crocRelayDialer{}
}

// Dial implements room.RelayDialer.
func (crocRelayDialer) Dial(ctx context.Context, addr, roomName string) (room.FrameConn, error) {
	if addr == "" {
		return nil, fmt.Errorf("transport: relay address is required")
	}

	timeout := defaultDialTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining > 0 && remaining < timeout {
			timeout = remaining
		}
	}

	type dialResult struct {
		conn *comm.Comm
		err  error
	}
	results := make(chan dialResult, 1)
	go func() {
		conn, _, _, err := tcp.ConnectToTCPServer(addr, defaultRelayPassword, roomName, timeout)
		results <- dialResult{conn: conn, err: err}
	}()

	select {
	case <-ctx.Done():
		go func() {
			if res := <-results; res.conn != nil {
				res.conn.Close()
			}
		}()
		return nil, ctx.Err()
	case res := <-results:
		if res.err != nil {
			return nil, res.err
		}
		return room.NewCommFrameConn(res.conn), nil
	}
}
