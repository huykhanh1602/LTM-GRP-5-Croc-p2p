package room

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/security"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
	"github.com/schollz/croc/v10/src/comm"
)

// fakeRelayServer is an in-memory 2-peer-per-room relay implementing
// RelayDialer. It models the croc relay constraints:
//   - each named room holds at most 2 endpoints; a 3rd dial fails with a raw
//     "relay: room full" error string (to verify classifyRelayError);
//   - frames sent by one endpoint in a room are delivered to the other endpoint
//     in the same room;
//   - tests can inject 1-byte {0x01} keepalive frames or transient "rate limit"
//     errors.
type fakeRelayServer struct {
	mu          sync.Mutex
	rooms       map[string]*fakeRelayRoom
	dialedRooms []string
	dialHook    func(roomName string, call int) error
	dialCalls   map[string]int
}

type fakeRelayRoom struct {
	name  string
	srv   *fakeRelayServer
	slots [2]*fakeFrameEndpoint
	inbox [2]chan []byte
}

type fakeFrameEndpoint struct {
	room      *fakeRelayRoom
	slot      int
	recvCh    chan []byte
	peerCh    chan []byte
	closeOnce sync.Once
	closedCh  chan struct{}
}

func newFakeRelayServer() *fakeRelayServer {
	return &fakeRelayServer{
		rooms:     make(map[string]*fakeRelayRoom),
		dialCalls: make(map[string]int),
	}
}

func (s *fakeRelayServer) Dial(ctx context.Context, _ string, roomName string) (FrameConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.dialCalls[roomName]++
	call := s.dialCalls[roomName]
	s.dialedRooms = append(s.dialedRooms, roomName)

	if s.dialHook != nil {
		if err := s.dialHook(roomName, call); err != nil {
			return nil, err
		}
	}

	r, ok := s.rooms[roomName]
	if !ok {
		r = &fakeRelayRoom{
			name: roomName,
			srv:  s,
			inbox: [2]chan []byte{
				make(chan []byte, 64),
				make(chan []byte, 64),
			},
		}
		s.rooms[roomName] = r
	}

	slot := -1
	for i := 0; i < 2; i++ {
		if r.slots[i] == nil {
			slot = i
			break
		}
	}
	if slot == -1 {
		// Return a raw string error (not pre-wrapped in ErrRoomFull) so tests
		// prove that relaySignaler maps "room full" to ErrRoomFull.
		return nil, errors.New("croc relay: room full")
	}

	other := 1 - slot
	ep := &fakeFrameEndpoint{
		room:     r,
		slot:     slot,
		recvCh:   r.inbox[slot],
		peerCh:   r.inbox[other],
		closedCh: make(chan struct{}),
	}
	r.slots[slot] = ep
	return ep, nil
}

// InjectRawFrame pushes a raw frame (such as a 1-byte {0x01} keepalive) into
// every occupied slot of roomName as if the croc relay had emitted it.
func (s *fakeRelayServer) InjectRawFrame(roomName string, frame []byte) {
	s.mu.Lock()
	r, ok := s.rooms[roomName]
	s.mu.Unlock()
	if !ok {
		return
	}
	for i := 0; i < 2; i++ {
		cp := append([]byte(nil), frame...)
		r.inbox[i] <- cp
	}
}

// Reserve occupies one slot in roomName and returns a release function.
func (s *fakeRelayServer) Reserve(t *testing.T, roomName string) func() {
	t.Helper()
	conn, err := s.Dial(context.Background(), "fake:9009", roomName)
	if err != nil {
		t.Fatalf("Reserve(%q): %v", roomName, err)
	}
	return func() { _ = conn.Close() }
}

// HasDialed reports whether roomName was ever dialed on this server.
func (s *fakeRelayServer) HasDialed(roomName string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dialCalls[roomName] > 0
}

func (e *fakeFrameEndpoint) Send(payload []byte) error {
	select {
	case <-e.closedCh:
		return io.ErrClosedPipe
	default:
	}
	cp := append([]byte(nil), payload...)
	select {
	case e.peerCh <- cp:
		return nil
	case <-e.closedCh:
		return io.ErrClosedPipe
	}
}

func (e *fakeFrameEndpoint) Receive() ([]byte, error) {
	select {
	case <-e.closedCh:
		return nil, io.EOF
	case frame, ok := <-e.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return frame, nil
	}
}

func (e *fakeFrameEndpoint) Close() error {
	e.closeOnce.Do(func() {
		close(e.closedCh)
		s := e.room.srv
		s.mu.Lock()
		if e.room.slots[e.slot] == e {
			e.room.slots[e.slot] = nil
		}
		if e.room.slots[0] == nil && e.room.slots[1] == nil {
			delete(s.rooms, e.room.name)
		}
		s.mu.Unlock()
	})
	return nil
}

// TestRelaySignalerPairRoomNamingAndTwoSidedMatch checks that both peers derive
// the exact same sub-room name "<roomID>#<min(idA,idB)>-<max(idA,idB)>"
// regardless of which peer dials first, and exchange ControlMessages over it.
func TestRelaySignalerPairRoomNamingAndTwoSidedMatch(t *testing.T) {
	if got, want := LobbyRoomName("int3304"), "int3304#lobby"; got != want {
		t.Fatalf("LobbyRoomName = %q; want %q", got, want)
	}
	if got, want := PairRoomName("int3304", "peer-z", "peer-a"), "int3304#peer-a-peer-z"; got != want {
		t.Fatalf("PairRoomName(z, a) = %q; want %q", got, want)
	}
	if got, want := PairRoomName("int3304", "peer-a", "peer-z"), "int3304#peer-a-peer-z"; got != want {
		t.Fatalf("PairRoomName(a, z) = %q; want %q", got, want)
	}

	ctx := context.Background()
	relay := newFakeRelayServer()

	sigZ := NewRelaySignaler("fake:9009", relay)
	sigA := NewRelaySignaler("fake:9009", relay)
	t.Cleanup(func() {
		_ = sigZ.Close()
		_ = sigA.Close()
	})

	// Initialize both signalers with their peer IDs via the pair room from
	// opposite directions: Z opens pair with A, A opens pair with Z.
	sigZ.self = testPeer("peer-z")
	sigZ.baseRoomID = "int3304"
	sigA.self = testPeer("peer-a")
	sigA.baseRoomID = "int3304"

	if err := sigZ.OpenPair(ctx, "peer-a"); err != nil {
		t.Fatalf("sigZ.OpenPair(peer-a): %v", err)
	}
	if err := sigA.OpenPair(ctx, "peer-z"); err != nil {
		t.Fatalf("sigA.OpenPair(peer-z): %v", err)
	}

	wantRoom := "int3304#peer-a-peer-z"
	if !relay.HasDialed(wantRoom) {
		t.Fatalf("expected pair room %q to be dialed on the relay", wantRoom)
	}

	// Send from Z to A and from A to Z.
	ping := *protocol.NewControlMessage(protocol.MsgPing, "int3304", "peer-z")
	if err := sigZ.Send(ctx, "peer-a", ping); err != nil {
		t.Fatalf("sigZ.Send: %v", err)
	}
	select {
	case got := <-sigA.Recv():
		if got.Type != protocol.MsgPing || got.SenderID != "peer-z" {
			t.Fatalf("sigA received %+v; want PING from peer-z", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sigA did not receive PING from sigZ")
	}

	pong := *protocol.NewControlMessage(protocol.MsgPong, "int3304", "peer-a")
	if err := sigA.Send(ctx, "peer-z", pong); err != nil {
		t.Fatalf("sigA.Send: %v", err)
	}
	select {
	case got := <-sigZ.Recv():
		if got.Type != protocol.MsgPong || got.SenderID != "peer-a" {
			t.Fatalf("sigZ received %+v; want PONG from peer-a", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sigZ did not receive PONG from sigA")
	}
}

// TestRelaySignalerSkipsKeepaliveFrames verifies that 1-byte {0x01} keepalive
// frames from the croc relay are silently discarded and do not block or corrupt
// subsequent JSON ControlMessages.
func TestRelaySignalerSkipsKeepaliveFrames(t *testing.T) {
	ctx := context.Background()
	relay := newFakeRelayServer()

	sigA := NewRelaySignaler("fake:9009", relay)
	sigB := NewRelaySignaler("fake:9009", relay)
	t.Cleanup(func() {
		_ = sigA.Close()
		_ = sigB.Close()
	})

	if err := sigA.Join(ctx, "room-ka#lobby", testPeer("peer-a")); err != nil {
		t.Fatalf("sigA.Join: %v", err)
	}
	if err := sigB.Join(ctx, "room-ka#lobby", testPeer("peer-b")); err != nil {
		t.Fatalf("sigB.Join: %v", err)
	}

	// Inject several 1-byte {0x01} keepalive frames before and after a real message.
	relay.InjectRawFrame("room-ka#lobby", []byte{0x01})
	relay.InjectRawFrame("room-ka#lobby", []byte{0x01})

	joinMsg := *protocol.NewControlMessage(protocol.MsgJoin, "room-ka", "peer-b")
	p := testPeer("peer-b")
	joinMsg.Peer = &p
	if err := sigB.SendRoom(ctx, "room-ka#lobby", joinMsg); err != nil {
		t.Fatalf("sigB.SendRoom: %v", err)
	}
	relay.InjectRawFrame("room-ka#lobby", []byte{0x01})

	select {
	case got := <-sigA.Recv():
		if got.Type != protocol.MsgJoin || got.SenderID != "peer-b" {
			t.Fatalf("sigA received %+v; want JOIN from peer-b", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sigA did not receive JOIN after keepalive frames")
	}

	// No extra messages should be queued from the keepalive frames.
	select {
	case extra := <-sigA.Recv():
		t.Fatalf("unexpected message from keepalive frame: %+v", extra)
	case <-time.After(20 * time.Millisecond):
	}
}

// TestRelaySignalerRetriesOnRoomFullAndRateLimit checks that "room full" and
// "rate limited" relay errors are mapped to ErrRoomFull / ErrRateLimited and
// retried automatically until a slot opens.
func TestRelaySignalerRetriesOnRoomFullAndRateLimit(t *testing.T) {
	ctx := context.Background()
	relay := newFakeRelayServer()

	// Occupy both slots in "room-full#lobby".
	release1 := relay.Reserve(t, "room-full#lobby")
	defer release1()
	release2 := relay.Reserve(t, "room-full#lobby")

	var releaseOnce sync.Once
	var attempts atomic.Int32
	relay.dialHook = func(roomName string, _ int) error {
		if roomName != "room-full#lobby" {
			return nil
		}
		n := attempts.Add(1)
		if n == 1 {
			return errors.New("croc relay: rate limit exceeded")
		}
		if n == 2 {
			// Free the second slot right after the 2nd attempt sees room full.
			releaseOnce.Do(func() { time.AfterFunc(5*time.Millisecond, release2) })
		}
		return nil
	}

	sig := NewRelaySignaler("fake:9009", relay)
	sig.SetRetryPolicy(6, 5*time.Millisecond, 20*time.Millisecond)
	t.Cleanup(func() { _ = sig.Close() })

	if err := sig.Join(ctx, "room-full#lobby", testPeer("newcomer")); err != nil {
		t.Fatalf("sig.Join should succeed after retry: %v", err)
	}
	if got := attempts.Load(); got < 3 {
		t.Fatalf("dial attempts = %d; want at least 3 (rate limit + room full + success)", got)
	}

	// When the lobby stays full across all attempts, Join returns an error
	// wrapping ErrRoomFull.
	blocked := NewRelaySignaler("fake:9009", relay)
	blocked.SetRetryPolicy(3, time.Millisecond, 2*time.Millisecond)
	t.Cleanup(func() { _ = blocked.Close() })

	err := blocked.Join(ctx, "room-full#lobby", testPeer("latecomer"))
	if !errors.Is(err, ErrRoomFull) {
		t.Fatalf("blocked Join error = %v; want it to wrap ErrRoomFull", err)
	}
}

// TestRelaySignalerUnicastSendRoutesToExactPairRoom verifies that Send(ctx, to, msg)
// routes messages exclusively through "<roomID>#<min(self,to)>-<max(self,to)>"
// so only the target peer receives the message and other peers do not.
func TestRelaySignalerUnicastSendRoutesToExactPairRoom(t *testing.T) {
	ctx := context.Background()
	relay := newFakeRelayServer()

	sigA := NewRelaySignaler("fake:9009", relay)
	sigB := NewRelaySignaler("fake:9009", relay)
	sigC := NewRelaySignaler("fake:9009", relay)
	t.Cleanup(func() {
		_ = sigA.Close()
		_ = sigB.Close()
		_ = sigC.Close()
	})

	sigA.self, sigA.baseRoomID = testPeer("alice"), "swarm"
	sigB.self, sigB.baseRoomID = testPeer("bob"), "swarm"
	sigC.self, sigC.baseRoomID = testPeer("carol"), "swarm"

	// Pre-open B and C's sides of their pair rooms with Alice.
	if err := sigB.OpenPair(ctx, "alice"); err != nil {
		t.Fatalf("sigB.OpenPair: %v", err)
	}
	if err := sigC.OpenPair(ctx, "alice"); err != nil {
		t.Fatalf("sigC.OpenPair: %v", err)
	}

	// Alice unicasts to Bob; Alice has not manually called OpenPair("bob"), so
	// Send must compute "swarm#alice-bob" and dial it automatically.
	msgToBob := *protocol.NewControlMessage(protocol.MsgFileAnnounce, "swarm", "alice")
	meta := sampleFileMeta("only-for-bob.bin", "alice", 1)
	msgToBob.File = &meta
	if err := sigA.Send(ctx, "bob", msgToBob); err != nil {
		t.Fatalf("sigA.Send(bob): %v", err)
	}

	if !relay.HasDialed("swarm#alice-bob") {
		t.Fatal("expected Send(bob) to dial pair room \"swarm#alice-bob\"")
	}

	select {
	case got := <-sigB.Recv():
		if got.Type != protocol.MsgFileAnnounce || got.File == nil || got.File.Name != "only-for-bob.bin" {
			t.Fatalf("Bob received unexpected message: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Bob did not receive unicast message from Alice")
	}

	// Carol must not receive the message sent to Bob.
	select {
	case got := <-sigC.Recv():
		t.Fatalf("Carol received a message intended for Bob: %+v", got)
	case <-time.After(30 * time.Millisecond):
	}
}

// TestCommFrameConnFraming verifies that NewCommFrameConn uses croc's comm.Comm
// wire format ("croc" + 4-byte little-endian length + body) over a real TCP socket.
func TestCommFrameConnFraming(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer ln.Close()

	serverCh := make(chan FrameConn, 1)
	go func() {
		raw, acceptErr := ln.Accept()
		if acceptErr == nil {
			serverCh <- NewCommFrameConn(comm.New(raw))
		}
	}()

	clientRaw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	client := NewCommFrameConn(comm.New(clientRaw))
	defer client.Close()

	server := <-serverCh
	defer server.Close()

	want := []byte(`{"version":"0.1.0","type":"PING"}`)
	if err := client.Send(want); err != nil {
		t.Fatalf("client.Send: %v", err)
	}
	got, err := server.Receive()
	if err != nil {
		t.Fatalf("server.Receive: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("received %q; want %q", got, want)
	}
}

// TestManagerEndToEndWithRelaySignaler runs CreateRoom, multiple sequential
// JoinRooms (proving the lobby frees up after each newcomer), AnnounceFile and
// Heartbeat across Managers wired with NewWithRelayDialer.
func TestManagerEndToEndWithRelaySignaler(t *testing.T) {
	ctx := context.Background()
	relay := newFakeRelayServer()

	newManager := func() *Manager {
		m := NewWithRelayDialer("fake:9009", relay)
		m.heartbeatInterval = time.Hour
		m.retryBase, m.retryMax = 2*time.Millisecond, 10*time.Millisecond
		t.Cleanup(func() { _ = m.Close() })
		return m
	}

	coord := newManager()
	coordSelf, err := coord.CreateRoom(ctx, "room-e2e", "secret")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}

	peer1 := newManager()
	p1Self, roster1, err := peer1.JoinRoom(ctx, "room-e2e", "secret")
	if err != nil {
		t.Fatalf("peer1 JoinRoom: %v", err)
	}
	if len(roster1) != 2 {
		t.Fatalf("peer1 roster = %d; want 2", len(roster1))
	}

	// Because peer1 left "room-e2e#lobby" after receiving PEER_LIST, peer2 can
	// join the same 2-peer waiting room on the relay.
	peer2 := newManager()
	p2Self, roster2, err := peer2.JoinRoom(ctx, "room-e2e", "secret")
	if err != nil {
		t.Fatalf("peer2 JoinRoom: %v", err)
	}
	if len(roster2) != 3 {
		t.Fatalf("peer2 roster = %d; want 3", len(roster2))
	}

	waitForRosterSize(t, coord, 3)
	waitForRosterSize(t, peer1, 3)
	waitForRosterSize(t, peer2, 3)

	// Pair rooms must have been established using deterministic names.
	for _, pair := range []string{
		PairRoomName("room-e2e", coordSelf.ID, p1Self.ID),
		PairRoomName("room-e2e", coordSelf.ID, p2Self.ID),
		PairRoomName("room-e2e", p1Self.ID, p2Self.ID),
	} {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && !relay.HasDialed(pair) {
			time.Sleep(2 * time.Millisecond)
		}
		if !relay.HasDialed(pair) {
			t.Fatalf("pair room %q was not dialed", pair)
		}
	}

	// AnnounceFile and Heartbeat travel over the pair rooms.
	meta := sampleFileMeta(fmt.Sprintf("shared-by-%s.zip", p1Self.ID), p1Self.ID, 2)
	if err := peer1.AnnounceFile(ctx, meta); err != nil {
		t.Fatalf("peer1 AnnounceFile: %v", err)
	}
	waitForFileCount(t, coord, 1)
	waitForFileCount(t, peer2, 1)

	if _, err := coord.Heartbeat(ctx, p2Self.ID); err != nil {
		t.Fatalf("coord Heartbeat(peer2): %v", err)
	}
}

// TestRelaySignalerPAKEStreamSkipsKeepaliveFrames reproduces the
// "invalid PAKE frame size 16843009" (0x01010101) regression: the croc relay
// injects 1-byte {0x01} keepalive frames into every room, including the
// "<roomID>#pake" byte-stream room. Four consecutive keepalives read as a
// 4-byte big-endian length prefix 0x01010101 = 16843009 and abort the PAKE
// handshake. This test injects keepalives before and continuously during
// OpenStream/AcceptStream and asserts the PAKE handshake still succeeds and
// both ends derive the same room key.
func TestRelaySignalerPAKEStreamSkipsKeepaliveFrames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	relay := newFakeRelayServer()
	initiator := NewRelaySignaler("fake:9009", relay)
	responder := NewRelaySignaler("fake:9009", relay)
	t.Cleanup(func() {
		_ = initiator.Close()
		_ = responder.Close()
	})

	const (
		roomID = "room-pake"
		secret = "shared-secret"
	)
	pakeRoom := pakeStreamRoomID(roomID)

	type handshakeResult struct {
		key []byte
		err error
	}

	responderResult := make(chan handshakeResult, 1)
	go func() {
		stream, err := responder.AcceptStream(ctx, roomID)
		if err != nil {
			responderResult <- handshakeResult{err: err}
			return
		}
		sec := security.NewPAKESecurityProvider()
		key, err := sec.Handshake(ctx, stream, secret, roomID, protocol.HandshakeResponder)
		_ = stream.Close()
		responderResult <- handshakeResult{key: key, err: err}
	}()

	initiatorStream, err := initiator.OpenStream(ctx, roomID)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	// Inject four consecutive {0x01} keepalives BEFORE the PAKE offer is written
	// so the responder's prime() must skip them before seeing the real frame.
	for i := 0; i < 4; i++ {
		relay.InjectRawFrame(pakeRoom, []byte{relayKeepaliveByte})
	}

	// Keep injecting keepalives in the middle of the handshake as the real relay
	// does every few seconds. Bounded by stopInject so the inbox never fills.
	stopInject := make(chan struct{})
	var injectWG sync.WaitGroup
	injectWG.Add(1)
	go func() {
		defer injectWG.Done()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopInject:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				relay.InjectRawFrame(pakeRoom, []byte{relayKeepaliveByte})
			}
		}
	}()

	initSec := security.NewPAKESecurityProvider()
	initKey, initErr := initSec.Handshake(ctx, initiatorStream, secret, roomID, protocol.HandshakeInitiator)
	_ = initiatorStream.Close()

	close(stopInject)
	injectWG.Wait()

	if initErr != nil {
		t.Fatalf("initiator PAKE handshake failed: %v", initErr)
	}

	select {
	case res := <-responderResult:
		if res.err != nil {
			t.Fatalf("responder PAKE handshake failed: %v", res.err)
		}
		if len(res.key) == 0 || !bytes.Equal(res.key, initKey) {
			t.Fatalf("PAKE-derived room keys differ: responder=%x initiator=%x", res.key, initKey)
		}
	case <-ctx.Done():
		t.Fatal("responder did not finish the PAKE handshake")
	}
}
