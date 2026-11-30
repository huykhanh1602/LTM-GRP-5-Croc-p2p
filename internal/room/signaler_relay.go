package room

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
	"github.com/schollz/croc/v10/src/comm"
)

// relayKeepaliveByte is the single-byte heartbeat frame ({0x01}) periodically
// emitted by the croc relay. It carries no control-plane payload and must be
// discarded by the receiver.
const relayKeepaliveByte = 0x01

// FrameConn abstracts a message-framed connection to one 2-peer room on the
// croc relay. On the real wire each frame is formatted by croc's comm.Comm as:
//
//	"croc" (4 bytes) + uint32 little-endian length (4 bytes) + payload
//
// Separating FrameConn from the control-plane logic lets internal/room own room
// naming, retries, keepalive filtering and JSON serialization while
// internal/transport (Khanh) supplies the underlying TCP/croc connection.
type FrameConn interface {
	Send(payload []byte) error
	Receive() ([]byte, error)
	Close() error
}

// RelayDialer opens a framed connection to roomName on the croc relay at addr.
type RelayDialer interface {
	Dial(ctx context.Context, addr, roomName string) (FrameConn, error)
}

// RelayDialerFunc adapts a function to the RelayDialer interface.
type RelayDialerFunc func(ctx context.Context, addr, roomName string) (FrameConn, error)

// Dial implements RelayDialer.
func (f RelayDialerFunc) Dial(ctx context.Context, addr, roomName string) (FrameConn, error) {
	return f(ctx, addr, roomName)
}

// commFrameConn adapts croc's *comm.Comm (which already frames messages with
// "croc" + 4-byte little-endian length + body) to FrameConn.
type commFrameConn struct {
	c *comm.Comm
}

// NewCommFrameConn wraps a croc *comm.Comm as a FrameConn without re-implementing
// croc's wire framing.
func NewCommFrameConn(c *comm.Comm) FrameConn {
	return &commFrameConn{c: c}
}

func (c *commFrameConn) Send(payload []byte) error {
	return c.c.Send(payload)
}

func (c *commFrameConn) Receive() ([]byte, error) {
	return c.c.Receive()
}

func (c *commFrameConn) Close() error {
	c.c.Close()
	return nil
}

// LobbyRoomName returns the waiting-room name kept open by the coordinator on
// the relay: "<roomID>#lobby".
func LobbyRoomName(roomID string) string {
	return lobbyRoomID(baseRoomName(roomID))
}

// PairRoomName returns the deterministic 2-peer relay sub-room shared by peerA
// and peerB inside roomID: "<roomID>#<min(idA,idB)>-<max(idA,idB)>".
func PairRoomName(roomID, peerA, peerB string) string {
	base := baseRoomName(roomID)
	small, large := peerA, peerB
	if large < small {
		small, large = large, small
	}
	return fmt.Sprintf("%s#%s-%s", base, small, large)
}

func baseRoomName(roomID string) string {
	if idx := strings.IndexByte(roomID, '#'); idx >= 0 {
		return roomID[:idx]
	}
	return roomID
}

func normalizeRelayRoomName(roomID string) string {
	if strings.Contains(roomID, "#") {
		return roomID
	}
	return LobbyRoomName(roomID)
}

func isKeepaliveFrame(payload []byte) bool {
	return len(payload) == 1 && payload[0] == relayKeepaliveByte
}

// classifyRelayError maps raw relay error strings ("room full", "rate limited")
// onto sentinel errors (ErrRoomFull, ErrRateLimited) so retry loops can detect
// transient relay contention with errors.Is.
func classifyRelayError(roomName string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrRoomFull) || errors.Is(err, ErrRateLimited) {
		return err
	}
	lower := strings.ToLower(err.Error())
	switch {
	case strings.Contains(lower, "room full"), strings.Contains(lower, "room is full"):
		return fmt.Errorf("room: relay room %q full: %w", roomName, ErrRoomFull)
	case strings.Contains(lower, "rate limit"), strings.Contains(lower, "too many requests"):
		return fmt.Errorf("room: relay room %q rate limited: %w", roomName, ErrRateLimited)
	default:
		return err
	}
}

// TODO(Hoang, internal/security): control messages (including JOIN — "JOIN chưa
// xác thực") are currently serialized as plaintext JSON frames. Once Hoang
// exposes the control-plane PAKE / AES-256-GCM hook, wrap marshalControlFrame
// and unmarshalControlFrame so every frame on the relay is authenticated and
// encrypted without changing the Signaler contract.
func marshalControlFrame(msg protocol.ControlMessage) ([]byte, error) {
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("room: marshal control message: %w", err)
	}
	return data, nil
}

func unmarshalControlFrame(payload []byte) (protocol.ControlMessage, error) {
	var msg protocol.ControlMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return protocol.ControlMessage{}, fmt.Errorf("room: unmarshal control message: %w", err)
	}
	return msg, nil
}

// relaySignaler implements Signaler over 2-peer croc relay rooms (one "#lobby"
// waiting room plus per-pair "<roomID>#<minID>-<maxID>" sub-rooms).
type relaySignaler struct {
	relayAddr string
	dialer    RelayDialer

	retryAttempts int
	retryBase     time.Duration
	retryMax      time.Duration

	inbox    chan protocol.ControlMessage
	bgCtx    context.Context
	bgCancel context.CancelFunc
	wg       sync.WaitGroup

	mu         sync.Mutex
	closed     bool
	self       protocol.PeerInfo
	baseRoomID string
	conns      map[string]FrameConn     // relay roomName -> active FrameConn
	dialing    map[string]chan struct{} // relay roomName -> in-flight dial barrier
	keepLobby  map[string]bool          // lobby roomName -> auto-reopen on EOF
}

var _ Signaler = (*relaySignaler)(nil)

// NewRelaySignaler creates a Signaler that speaks JSON-framed ControlMessages
// over 2-peer relay rooms opened through dialer.
func NewRelaySignaler(relayAddr string, dialer RelayDialer) *relaySignaler {
	if relayAddr == "" {
		relayAddr = protocol.DefaultRelay
	}
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &relaySignaler{
		relayAddr:     relayAddr,
		dialer:        dialer,
		retryAttempts: DefaultJoinAttempts,
		retryBase:     DefaultRetryBase,
		retryMax:      DefaultRetryMax,
		inbox:         make(chan protocol.ControlMessage, localInboxSize),
		bgCtx:         bgCtx,
		bgCancel:      bgCancel,
		conns:         make(map[string]FrameConn),
		dialing:       make(map[string]chan struct{}),
		keepLobby:     make(map[string]bool),
	}
}

// SetRetryPolicy overrides the retry budget used when the relay reports
// "room full" or "rate limited".
func (s *relaySignaler) SetRetryPolicy(attempts int, base, max time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if attempts < 1 {
		attempts = 1
	}
	s.retryAttempts = attempts
	s.retryBase = base
	s.retryMax = max
}

// Join enters a relay room (defaults to "<roomID>#lobby" when roomID has no
// '#' suffix) as self. Note: JOIN chưa xác thực (TODO Hoang, internal/security).
func (s *relaySignaler) Join(ctx context.Context, roomID string, self protocol.PeerInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if roomID == "" {
		return fmt.Errorf("room: relay signaler: empty room id: %w", protocol.ErrInvalidMessage)
	}
	if self.ID == "" {
		return fmt.Errorf("room: relay signaler: empty peer id: %w", protocol.ErrInvalidMessage)
	}
	if s.dialer == nil {
		return fmt.Errorf("room: relay signaler: nil dialer: %w", protocol.ErrPeerOffline)
	}

	base := baseRoomName(roomID)
	targetRoom := normalizeRelayRoomName(roomID)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
	}
	s.self = self
	if base != "" {
		s.baseRoomID = base
	}
	if targetRoom == LobbyRoomName(base) && self.Coordinator {
		s.keepLobby[targetRoom] = true
	}
	s.mu.Unlock()

	_, err := s.ensureConn(ctx, targetRoom)
	return err
}

// OpenPair dials (or reuses) the deterministic pair sub-room
// "<roomID>#<min(self,peerID)>-<max(self,peerID)>" for peerID.
func (s *relaySignaler) OpenPair(ctx context.Context, peerID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if peerID == "" {
		return fmt.Errorf("room: relay signaler: empty target peer id: %w", protocol.ErrInvalidMessage)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
	}
	selfID := s.self.ID
	baseRoom := s.baseRoomID
	s.mu.Unlock()

	if selfID == "" || baseRoom == "" {
		return fmt.Errorf("room: relay signaler: peer not initialized before opening pair room: %w", protocol.ErrInvalidMessage)
	}
	pairRoom := PairRoomName(baseRoom, selfID, peerID)
	_, err := s.ensureConn(ctx, pairRoom)
	return err
}

// Leave closes this peer's connection to roomID and stops auto-reopening it.
func (s *relaySignaler) Leave(ctx context.Context, roomID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	targetRoom := normalizeRelayRoomName(roomID)

	s.mu.Lock()
	delete(s.keepLobby, targetRoom)
	conn, ok := s.conns[targetRoom]
	if ok {
		delete(s.conns, targetRoom)
	}
	s.mu.Unlock()

	if ok && conn != nil {
		return conn.Close()
	}
	return nil
}

// SendRoom sends msg over a previously joined room (typically "<roomID>#lobby").
func (s *relaySignaler) SendRoom(ctx context.Context, roomID string, msg protocol.ControlMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	targetRoom := normalizeRelayRoomName(roomID)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
	}
	if s.baseRoomID == "" && msg.RoomID != "" {
		s.baseRoomID = baseRoomName(msg.RoomID)
	}
	conn, ok := s.conns[targetRoom]
	s.mu.Unlock()

	if !ok || conn == nil {
		return fmt.Errorf("room: relay signaler: not in room %q: %w", targetRoom, protocol.ErrPeerOffline)
	}

	payload, err := marshalControlFrame(msg)
	if err != nil {
		return err
	}
	if err := conn.Send(payload); err != nil {
		s.dropConn(targetRoom, conn)
		return fmt.Errorf("room: relay signaler: send to room %q: %w", targetRoom, protocol.ErrPeerOffline)
	}

	if msg.Type == protocol.MsgPeerList {
		s.prewarmPairsFromRoster(msg)
	}
	return nil
}

// Send delivers msg unicast to peer "to" over the pair sub-room
// "<roomID>#<min(self,to)>-<max(self,to)>", dialing the pair sub-room first if
// it is not already open.
func (s *relaySignaler) Send(ctx context.Context, to string, msg protocol.ControlMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if to == "" {
		return fmt.Errorf("room: relay signaler: empty recipient: %w", protocol.ErrInvalidMessage)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
	}
	selfID := s.self.ID
	if selfID == "" && msg.SenderID != "" {
		selfID = msg.SenderID
		s.self.ID = selfID
	}
	baseRoom := s.baseRoomID
	if msg.RoomID != "" {
		baseRoom = baseRoomName(msg.RoomID)
		if s.baseRoomID == "" {
			s.baseRoomID = baseRoom
		}
	}
	s.mu.Unlock()

	if selfID == "" || baseRoom == "" {
		return fmt.Errorf("room: relay signaler: missing room or sender identity: %w", protocol.ErrInvalidMessage)
	}

	pairRoom := PairRoomName(baseRoom, selfID, to)
	payload, err := marshalControlFrame(msg)
	if err != nil {
		return err
	}

	conn, err := s.ensureConn(ctx, pairRoom)
	if err != nil {
		return fmt.Errorf("room: relay signaler: dial pair room %q: %w", pairRoom, err)
	}
	if err := conn.Send(payload); err != nil {
		// The cached tunnel may have gone stale; drop it and try once more.
		s.dropConn(pairRoom, conn)
		conn, err = s.ensureConn(ctx, pairRoom)
		if err != nil {
			return fmt.Errorf("room: relay signaler: redial pair room %q: %w", pairRoom, err)
		}
		if sendErr := conn.Send(payload); sendErr != nil {
			s.dropConn(pairRoom, conn)
			return fmt.Errorf("room: relay signaler: send to %q over %q: %w", to, pairRoom, protocol.ErrPeerOffline)
		}
	}

	if msg.Type == protocol.MsgPeerList {
		s.prewarmPairsFromRoster(msg)
	}
	return nil
}

// Recv returns the stream of inbound ControlMessages from all open rooms.
func (s *relaySignaler) Recv() <-chan protocol.ControlMessage {
	return s.inbox
}

// Close tears down all active relay connections and waits for reader goroutines
// to exit. Calling it more than once is safe.
func (s *relaySignaler) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.keepLobby = make(map[string]bool)
	conns := make([]FrameConn, 0, len(s.conns))
	for name, conn := range s.conns {
		delete(s.conns, name)
		if conn != nil {
			conns = append(conns, conn)
		}
	}
	s.mu.Unlock()

	s.bgCancel()
	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	s.wg.Wait()
	return firstErr
}

// ensureConn returns the cached FrameConn for roomName or dials a new one with
// retry on ErrRoomFull / ErrRateLimited. Concurrent callers for the same
// roomName wait on a single in-flight dial so one peer never consumes both
// slots of a 2-peer relay room.
func (s *relaySignaler) ensureConn(ctx context.Context, roomName string) (FrameConn, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
		}
		if conn, ok := s.conns[roomName]; ok && conn != nil {
			s.mu.Unlock()
			return conn, nil
		}
		if wait, inflight := s.dialing[roomName]; inflight {
			s.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		wait := make(chan struct{})
		s.dialing[roomName] = wait
		s.mu.Unlock()

		conn, err := s.dialRoomWithRetry(ctx, roomName)

		s.mu.Lock()
		delete(s.dialing, roomName)
		close(wait)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil, fmt.Errorf("room: relay signaler: closed: %w", protocol.ErrPeerOffline)
		}
		s.conns[roomName] = conn
		s.wg.Add(1)
		go func(name string, c FrameConn) {
			defer s.wg.Done()
			s.readLoop(name, c)
		}(roomName, conn)
		s.mu.Unlock()
		return conn, nil
	}
}

func (s *relaySignaler) dialRoomWithRetry(ctx context.Context, roomName string) (FrameConn, error) {
	s.mu.Lock()
	attempts := s.retryAttempts
	base := s.retryBase
	max := s.retryMax
	addr := s.relayAddr
	dialer := s.dialer
	s.mu.Unlock()

	if attempts < 1 {
		attempts = 1
	}

	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		conn, err := dialer.Dial(ctx, addr, roomName)
		if err == nil {
			return conn, nil
		}
		lastErr = classifyRelayError(roomName, err)
		if !errors.Is(lastErr, ErrRoomFull) && !errors.Is(lastErr, ErrRateLimited) {
			return nil, lastErr
		}
		if attempt == attempts-1 {
			break
		}
		if waitErr := sleepCtx(ctx, backoffDelay(attempt, base, max)); waitErr != nil {
			return nil, waitErr
		}
	}
	return nil, lastErr
}

// readLoop continuously reads frames from conn, ignores 1-byte {0x01} keepalive
// frames from the croc relay, decodes JSON ControlMessages and pushes them to
// s.inbox.
func (s *relaySignaler) readLoop(roomName string, conn FrameConn) {
	defer func() {
		shouldReopen := s.dropConn(roomName, conn)
		if shouldReopen {
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				_, _ = s.ensureConn(s.bgCtx, roomName)
			}()
		}
	}()

	for {
		payload, err := conn.Receive()
		if err != nil {
			return
		}
		if len(payload) == 0 || isKeepaliveFrame(payload) {
			continue
		}
		msg, err := unmarshalControlFrame(payload)
		if err != nil {
			// Ignore malformed frames so a stray non-JSON packet cannot crash
			// the control plane.
			continue
		}
		if msg.Type == protocol.MsgPeerList {
			s.prewarmPairsFromRoster(msg)
		}
		s.deliver(msg)
	}
}

// prewarmPairsFromRoster ensures background pair-room connections exist for
// online peers listed in a PEER_LIST message so both sides of each pair room
// meet on "<roomID>#<minID>-<maxID>".
func (s *relaySignaler) prewarmPairsFromRoster(msg protocol.ControlMessage) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	selfID := s.self.ID
	if selfID == "" {
		for _, p := range msg.Peers {
			if p.ID != "" && p.ID != msg.SenderID {
				// Best-effort: selfID is normally set by Join before any
				// PEER_LIST is sent or received.
				break
			}
		}
	}
	baseRoom := s.baseRoomID
	if msg.RoomID != "" {
		baseRoom = baseRoomName(msg.RoomID)
	}
	s.mu.Unlock()

	if selfID == "" || baseRoom == "" {
		return
	}
	for _, peer := range msg.Peers {
		if peer.ID == "" || peer.ID == selfID || peer.Status == protocol.PeerOffline {
			continue
		}
		pairRoom := PairRoomName(baseRoom, selfID, peer.ID)
		s.mu.Lock()
		_, exists := s.conns[pairRoom]
		_, inflight := s.dialing[pairRoom]
		closed := s.closed
		if closed || exists || inflight {
			s.mu.Unlock()
			continue
		}
		s.wg.Add(1)
		s.mu.Unlock()

		go func(room string) {
			defer s.wg.Done()
			_, _ = s.ensureConn(s.bgCtx, room)
		}(pairRoom)
	}
}

// dropConn removes conn from s.conns[roomName] if it is still the active
// connection, closes it and reports whether roomName is a coordinator lobby
// that should be automatically re-opened.
func (s *relaySignaler) dropConn(roomName string, conn FrameConn) bool {
	s.mu.Lock()
	if current, ok := s.conns[roomName]; ok && current == conn {
		delete(s.conns, roomName)
	}
	shouldReopen := !s.closed && s.keepLobby[roomName]
	s.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	return shouldReopen
}

func (s *relaySignaler) deliver(msg protocol.ControlMessage) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	select {
	case s.inbox <- msg:
	case <-s.bgCtx.Done():
	default:
	}
}
