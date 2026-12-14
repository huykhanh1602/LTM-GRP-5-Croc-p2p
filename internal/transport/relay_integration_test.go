package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// pairRelay is an in-memory croc-relay stand-in for the data plane. It models
// the real relay's 2-peer room semantics: the first peer that dials a room gets
// one end of a full-duplex pipe and the second peer that dials the same room
// gets the other end, so their bytes flow to each other.
type pairRelay struct {
	mu    sync.Mutex
	rooms map[string]*pairRoom
	dials []string
}

type pairRoom struct {
	shared chan net.Conn // buffered(1): remote end handed from the 1st dialer to the 2nd
}

func newPairRelay() *pairRelay {
	return &pairRelay{rooms: make(map[string]*pairRoom)}
}

// dial implements RelayDialFunc.
func (r *pairRelay) dial(ctx context.Context, _ string, room string) (io.ReadWriteCloser, error) {
	r.mu.Lock()
	r.dials = append(r.dials, room)
	rm, ok := r.rooms[room]
	if !ok {
		rm = &pairRoom{shared: make(chan net.Conn, 1)}
		r.rooms[room] = rm
		r.mu.Unlock()

		// First endpoint: create the pipe, hand the remote end to the second
		// dialer and return our own end immediately (like croc's room ack).
		local, remote := net.Pipe()
		rm.shared <- remote
		return local, nil
	}
	r.mu.Unlock()

	// Second endpoint: take the other end of the first dialer's pipe.
	select {
	case conn := <-rm.shared:
		return conn, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *pairRelay) dialed() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.dials))
	copy(out, r.dials)
	return out
}

// TestGetPeerConnRelayFallbackBetweenTransports wires two independent
// transports through the control-plane signaling path and verifies that
// GetPeerConn opens a relayed E2EE tunnel when direct strategies fail, and that
// chunk-sized data flows in both directions intact.
func TestGetPeerConnRelayFallbackBetweenTransports(t *testing.T) {
	key := newRoomKey(t)
	relay := newPairRelay()

	newTr := func(id string) *Transport {
		tr := New()
		tr.Security = newTestSecurity(t, key)
		tr.SelfID = id
		tr.RoomID = "relay-int"
		tr.ListenAddr = "127.0.0.1:0"
		tr.LANTimeout = 50 * time.Millisecond
		tr.HolePunchTimeout = 150 * time.Millisecond
		tr.RelayAddr = "fake-relay:9009"
		tr.RelayDial = relay.dial
		tr.SelfInfo = protocol.PeerInfo{ID: id}
		return tr
	}

	a := newTr("peer-a")
	defer func() { _ = a.Close() }()
	b := newTr("peer-b")
	defer func() { _ = b.Close() }()

	// In-process control plane: a signal sent by one side is delivered to the
	// peer's HandleControl, which is exactly what the p2p Node wires up.
	a.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if peerID == b.SelfID {
			b.HandleControl(msg)
		}
		return nil
	}
	b.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if peerID == a.SelfID {
			a.HandleControl(msg)
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	type acceptResult struct {
		conn protocol.PeerConn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := b.AcceptPeerConn(ctx)
		accepted <- acceptResult{conn: conn, err: err}
	}()

	// Unroutable/closed ports force LAN + hole punching to fail so the relay
	// fallback (and its RELAY_DATA_READY signal) is exercised.
	peerB := protocol.PeerInfo{
		ID:        "peer-b",
		LocalAddr: "127.0.0.1:1",
		Addr:      "127.0.0.1:2",
	}

	aConn, err := a.GetPeerConn(ctx, peerB)
	if err != nil {
		t.Fatalf("GetPeerConn relay fallback: %v", err)
	}
	defer func() { _ = aConn.Close() }()
	if !aConn.Relayed() {
		t.Fatal("expected a relayed connection, got direct")
	}

	res := <-accepted
	if res.err != nil {
		t.Fatalf("B AcceptPeerConn: %v", res.err)
	}
	bConn := res.conn
	defer func() { _ = bConn.Close() }()
	if !bConn.Relayed() {
		t.Fatal("expected B's accepted connection to be relayed")
	}

	// A -> B: a chunk-sized payload must arrive byte-identical.
	payload := make([]byte, 128*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("generate payload: %v", err)
	}
	writeErr := make(chan error, 1)
	go func() {
		_, werr := aConn.Write(payload)
		writeErr <- werr
	}()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(bConn, got); err != nil {
		t.Fatalf("B read: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("A write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("A->B payload integrity check failed")
	}

	// B -> A: the channel is full-duplex and E2EE, so a reply works too.
	reply := make([]byte, 64*1024)
	if _, err := rand.Read(reply); err != nil {
		t.Fatalf("generate reply: %v", err)
	}
	replyErr := make(chan error, 1)
	go func() {
		_, werr := bConn.Write(reply)
		replyErr <- werr
	}()
	gotReply := make([]byte, len(reply))
	if _, err := io.ReadFull(aConn, gotReply); err != nil {
		t.Fatalf("A read reply: %v", err)
	}
	if err := <-replyErr; err != nil {
		t.Fatalf("B write reply: %v", err)
	}
	if !bytes.Equal(gotReply, reply) {
		t.Fatal("B->A reply integrity check failed")
	}

	wantRoom := "relay-int#data-peer-a-peer-b-0"
	dialed := relay.dialed()
	found := false
	for _, room := range dialed {
		if room == wantRoom {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("relay dialed rooms = %v; want %q", dialed, wantRoom)
	}
}

// TestMultiLaneRelay verifies that lanes 0..StreamsPerPeer-1 each pair their
// own distinct croc relay data room "<room>#data-...-<lane>" and carry data.
func TestMultiLaneRelay(t *testing.T) {
	key := newRoomKey(t)
	relay := newPairRelay()

	newTr := func(id string) *Transport {
		tr := New()
		tr.Security = newTestSecurity(t, key)
		tr.SelfID = id
		tr.RoomID = "relay-lanes"
		tr.ListenAddr = "127.0.0.1:0"
		tr.LANTimeout = 50 * time.Millisecond
		tr.HolePunchTimeout = 150 * time.Millisecond
		tr.RelayAddr = "fake-relay:9009"
		tr.RelayDial = relay.dial
		tr.SelfInfo = protocol.PeerInfo{ID: id}
		return tr
	}

	a := newTr("peer-a")
	defer func() { _ = a.Close() }()
	b := newTr("peer-b")
	defer func() { _ = b.Close() }()

	a.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if peerID == b.SelfID {
			b.HandleControl(msg)
		}
		return nil
	}
	b.SendControl = func(_ context.Context, peerID string, msg protocol.ControlMessage) error {
		if peerID == a.SelfID {
			a.HandleControl(msg)
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for lane := 0; lane < protocol.StreamsPerPeer; lane++ {
		lane := lane
		t.Run(fmt.Sprintf("lane-%d", lane), func(t *testing.T) {
			type acceptResult struct {
				conn protocol.PeerConn
				err  error
			}
			accepted := make(chan acceptResult, 1)
			go func() {
				conn, err := b.AcceptPeerConn(ctx)
				accepted <- acceptResult{conn: conn, err: err}
			}()

			peerB := protocol.PeerInfo{
				ID:        "peer-b",
				LocalAddr: "127.0.0.1:1",
				Addr:      "127.0.0.1:2",
			}
			aConn, err := a.GetPeerConnLane(ctx, peerB, lane)
			if err != nil {
				t.Fatalf("GetPeerConnLane(lane=%d): %v", lane, err)
			}
			defer func() { _ = aConn.Close() }()
			if !aConn.Relayed() {
				t.Fatalf("lane %d: expected relayed connection", lane)
			}

			res := <-accepted
			if res.err != nil {
				t.Fatalf("lane %d: AcceptPeerConn: %v", lane, res.err)
			}
			bConn := res.conn
			defer func() { _ = bConn.Close() }()
			if !bConn.Relayed() {
				t.Fatalf("lane %d: expected B accepted connection to be relayed", lane)
			}

			msg := []byte(fmt.Sprintf("lane-%d-payload", lane))
			writeErr := make(chan error, 1)
			go func() {
				_, werr := aConn.Write(msg)
				writeErr <- werr
			}()
			got := make([]byte, len(msg))
			if _, err := io.ReadFull(bConn, got); err != nil {
				t.Fatalf("lane %d: B read: %v", lane, err)
			}
			if err := <-writeErr; err != nil {
				t.Fatalf("lane %d: A write: %v", lane, err)
			}
			if !bytes.Equal(got, msg) {
				t.Fatalf("lane %d: payload mismatch: got %q want %q", lane, got, msg)
			}
		})
	}

	dialed := relay.dialed()
	for lane := 0; lane < protocol.StreamsPerPeer; lane++ {
		want := fmt.Sprintf("relay-lanes#data-peer-a-peer-b-%d", lane)
		found := false
		for _, room := range dialed {
			if room == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("relay dialed rooms = %v; missing lane room %q", dialed, want)
		}
	}
}
