package room

import (
	"context"
	"fmt"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/schollz/croc/v10/src/comm"
	"github.com/schollz/croc/v10/src/tcp"
)

const (
	// crocRelayDialTimeout is the default timeout for opening a control-plane
	// room on the croc relay.
	crocRelayDialTimeout = 10 * time.Second

	// defaultRelayPassword matches the croc public relay passphrase.
	defaultRelayPassword = "pass123"
)

// crocRelayDialer opens 2-peer relay rooms with croc's TCP relay client and
// adapts the message-framed *comm.Comm to a FrameConn.
type crocRelayDialer struct{}

// NewCrocRelayDialer returns a RelayDialer backed by tcp.ConnectToTCPServer.
// NewWithRelayDialer uses it in production so the control plane can run between
// separate machines via croc.schollz.com.
//
// The returned FrameConn (NewCommFrameConn) transparently discards the croc
// relay's periodic 1-byte {0x01} keepalive frames, so they never corrupt the
// PAKE handshake or the framed control decoder.
func NewCrocRelayDialer() RelayDialer {
	return crocRelayDialer{}
}

// Dial implements RelayDialer.
func (crocRelayDialer) Dial(ctx context.Context, addr, roomName string) (FrameConn, error) {
	if addr == "" {
		return nil, fmt.Errorf("room: relay address is required")
	}

	timeout := crocRelayDialTimeout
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
		logging.Warnf("relay: control dial room=%q timed out: %v", roomName, ctx.Err())
		return nil, ctx.Err()
	case res := <-results:
		if res.err != nil {
			logging.Errorf("relay: control dial room=%q failed: %v", roomName, res.err)
			return nil, res.err
		}
		return NewCommFrameConn(res.conn), nil
	}
}
