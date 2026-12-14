package room

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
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
	// croc's relay keepalive is outbound-only and never sent by us; the
	// FrameConn layer only forwards real PAKE/control payloads.
	return c.c.Send(payload)
}

// Receive returns the next non-keepalive relay message. The croc relay
// periodically injects a 1-byte {0x01} keepalive frame into every room; those
// carry no payload and must never be surfaced to the control decoder or the
// PAKE byte stream (four of them in a row read as the bogus length 0x01010101
// = 16843009 -> "invalid PAKE frame size"). The loop discards them silently.
func (c *commFrameConn) Receive() ([]byte, error) {
	for {
		payload, err := c.c.Receive()
		if err != nil {
			return nil, err
		}
		if isKeepaliveFrame(payload) {
			continue
		}
		return payload, nil
	}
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

// Control-plane frames on the croc relay are tagged and length-prefixed. The
// first byte tells the receiver whether the JSON envelope is sealed with the
// room key:
//
//   - lobby frames (roomID#lobby) are always plaintext: they carry the PAKE
//     handshake and the JOIN that happens before a room key exists.
//   - pair-room frames (roomID#idA-idB) are sealed with the room's
//     SecurityProvider once a RoomKey is installed, so any observer (including
//     the relay itself) only sees ciphertext.
const (
	// controlFramePlain marks a JSON envelope that was not encrypted.
	controlFramePlain byte = 0x00
	// controlFrameEncrypted marks a blob sealed by SecurityProvider.Encrypt.
	controlFrameEncrypted byte = 0x01

	// maxControlFrame caps one framed control message (64 MiB).
	maxControlFrame = 64 << 20
)

// pairRoomID builds the deterministic two-peer relay room name shared by both
// members: "<roomID>#<minID>-<maxID>".
func pairRoomID(roomID, a, b string) string {
	small, large := a, b
	if large < small {
		small, large = large, small
	}
	return fmt.Sprintf("%s#%s-%s", roomID, small, large)
}

// isPairRoom reports whether roomID is a coordinator pair channel
// ("<roomID>#<idA>-<idB>") rather than the waiting room, the "#pake" stream room
// or a data-plane room.
func isPairRoom(roomID string) bool {
	idx := strings.LastIndex(roomID, "#")
	if idx < 0 {
		return false
	}
	suffix := roomID[idx+1:]
	if suffix == "" || suffix == "lobby" || suffix == "pake" || strings.HasPrefix(suffix, "data-") {
		return false
	}
	parts := strings.SplitN(suffix, "-", 2)
	return len(parts) == 2 && parts[0] != "" && parts[1] != ""
}

// pakeStreamRoomID derives the dedicated relay sub-room that carries the raw
// PAKE byte stream for the waiting room: "<roomID>#pake". A dedicated room is
// required because the croc relay is message-framed and the PAKE exchange needs
// a clean, ordered byte stream that must not interleave with JOIN/PEER_LIST
// control frames on "<roomID>#lobby".
func pakeStreamRoomID(roomID string) string {
	return baseRoomName(roomID) + "#pake"
}

// marshalControlFrame serializes msg into a tagged, optionally encrypted frame.
// Encryption is applied only for pair channels once a room key exists; lobby and
// handshake traffic stays readable.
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

// unmarshalControlFrame decodes a frame produced by marshalControlFrame.
func unmarshalControlFrame(frame []byte, sec protocol.SecurityProvider, roomID string) (protocol.ControlMessage, error) {
	if len(frame) < 1 {
		return protocol.ControlMessage{}, fmt.Errorf("room: empty control frame: %w", protocol.ErrInvalidMessage)
	}

	payload := frame[1:]
	switch frame[0] {
	case controlFramePlain:
		// Nothing to do.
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

// writeControlFrame writes one tagged control frame with a 4-byte big-endian
// length prefix to a byte stream.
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

// readControlFrame reads one length-prefixed control frame and decodes it.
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
	sec        protocol.SecurityProvider // encrypts pair-room frames once the key exists
	conns      map[string]FrameConn      // relay roomName -> active FrameConn
	dialing    map[string]chan struct{}  // relay roomName -> in-flight dial barrier
	keepLobby  map[string]bool           // lobby roomName -> auto-reopen on EOF
}

var (
	_ Signaler       = (*relaySignaler)(nil)
	_ StreamSignaler = (*relaySignaler)(nil)
)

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

// SetSecurityProvider installs the room key used to seal pair-room control
// frames. Manager calls this once the PAKE handshake has produced the key.
func (s *relaySignaler) SetSecurityProvider(sec protocol.SecurityProvider) {
	s.mu.Lock()
	s.sec = sec
	s.mu.Unlock()
}

func (s *relaySignaler) securityProvider() protocol.SecurityProvider {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sec
}

// Join enters a relay room (defaults to "<roomID>#lobby" when roomID has no
// '#' suffix) as self. The JOIN control message that follows is authenticated
// with an HMAC AuthToken (see JoinPayload) once the room key is installed.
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

	if err := s.sendControl(conn, msg, targetRoom); err != nil {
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

	conn, err := s.ensureConn(ctx, pairRoom)
	if err != nil {
		return fmt.Errorf("room: relay signaler: dial pair room %q: %w", pairRoom, err)
	}
	if err := s.sendControl(conn, msg, pairRoom); err != nil {
		// The cached tunnel may have gone stale; drop it and try once more.
		s.dropConn(pairRoom, conn)
		conn, err = s.ensureConn(ctx, pairRoom)
		if err != nil {
			return fmt.Errorf("room: relay signaler: redial pair room %q: %w", pairRoom, err)
		}
		if sendErr := s.sendControl(conn, msg, pairRoom); sendErr != nil {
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
		logging.Infof("relay: control dial room=%q addr=%s attempt=%d/%d", roomName, addr, attempt+1, attempts)
		conn, err := dialer.Dial(ctx, addr, roomName)
		if err == nil {
			logging.Infof("relay: control room=%q connected", roomName)
			return conn, nil
		}
		lastErr = classifyRelayError(roomName, err)
		logging.Warnf("relay: control dial room=%q attempt=%d failed: %v", roomName, attempt+1, lastErr)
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
		msg, err := s.recvControl(conn, roomName)
		if err != nil {
			return
		}
		if msg.Type == protocol.MsgPeerList {
			s.prewarmPairsFromRoster(msg)
		}
		s.deliver(msg)
	}
}

// sendControl serializes one length-prefixed, tagged control frame and sends it
// as a single relay message so concurrent senders never interleave.
func (s *relaySignaler) sendControl(conn FrameConn, msg protocol.ControlMessage, roomName string) error {
	var buf bytes.Buffer
	if err := writeControlFrame(&buf, msg, s.securityProvider(), roomName); err != nil {
		return err
	}
	return conn.Send(buf.Bytes())
}

// recvControl reads one relay message, skips keepalive frames and decodes the
// control frame inside it.
func (s *relaySignaler) recvControl(conn FrameConn, roomName string) (protocol.ControlMessage, error) {
	for {
		payload, err := conn.Receive()
		if err != nil {
			return protocol.ControlMessage{}, err
		}
		if len(payload) == 0 || isKeepaliveFrame(payload) {
			continue
		}
		return readControlFrame(&sliceReader{data: payload}, s.securityProvider(), roomName)
	}
}

// OpenStream dials the dedicated PAKE stream room and returns the initiator's
// end of the raw duplex byte stream.
func (s *relaySignaler) OpenStream(ctx context.Context, roomID string) (io.ReadWriteCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	room := pakeStreamRoomID(roomID)
	conn, err := s.dialRoomWithRetry(ctx, room)
	if err != nil {
		return nil, err
	}
	return newFrameStream(conn), nil
}

// AcceptStream dials the dedicated PAKE stream room as the responder and waits
// for the initiator's first frame before returning, so the coordinator's accept
// loop is only unblocked by a real peer (not by its own empty dial).
func (s *relaySignaler) AcceptStream(ctx context.Context, roomID string) (io.ReadWriteCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	room := pakeStreamRoomID(roomID)
	conn, err := s.dialRoomWithRetry(ctx, room)
	if err != nil {
		return nil, err
	}
	fs := newFrameStream(conn)

	done := make(chan error, 1)
	go func() { done <- fs.prime() }()

	timer := time.NewTimer(pakePrimeTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			_ = fs.Close()
			return nil, err
		}
		return fs, nil
	case <-ctx.Done():
		_ = fs.Close()
		return nil, ctx.Err()
	case <-timer.C:
		_ = fs.Close()
		return nil, fmt.Errorf("room: relay signaler: no PAKE peer for %q: %w", room, protocol.ErrPeerOffline)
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

// pakePrimeTimeout bounds how long the PAKE responder waits for the initiator's
// first frame after opening its side of the "#pake" stream room. It keeps the
// coordinator's accept loop from pinning a relay room forever when no newcomer
// shows up.
const pakePrimeTimeout = 30 * time.Second

// sliceReader exposes a single relay message as an io.Reader so readControlFrame
// can parse its 4-byte length prefix and body.
type sliceReader struct {
	data []byte
}

func (r *sliceReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

// frameStream adapts a message-framed FrameConn to an io.ReadWriteCloser used by
// the PAKE handshake. Each Write is sent as one relay message; Read concatenates
// inbound messages into an ordered byte stream. Relay keepalive frames are
// already discarded by FrameConn.Receive.
type frameStream struct {
	conn FrameConn

	writeMu sync.Mutex
	readMu  sync.Mutex
	buf     []byte
}

func newFrameStream(conn FrameConn) *frameStream {
	return &frameStream{conn: conn}
}

func (s *frameStream) Write(p []byte) (int, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	chunk := append([]byte(nil), p...)
	if err := s.conn.Send(chunk); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *frameStream) Read(p []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()

	for len(s.buf) == 0 {
		msg, err := s.conn.Receive()
		if err != nil {
			return 0, err
		}
		// Defensively drop relay keepalive frames even if the underlying
		// FrameConn did not filter them, so a 1-byte {0x01} can never become
		// part of the PAKE byte stream / its length prefix.
		if len(msg) == 0 || isKeepaliveFrame(msg) {
			continue
		}
		s.buf = append(s.buf, msg...)
	}
	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

// prime blocks until the first inbound message arrives and buffers it so the
// responder only proceeds once a real PAKE offer is on the wire.
func (s *frameStream) prime() error {
	s.readMu.Lock()
	defer s.readMu.Unlock()
	for len(s.buf) == 0 {
		msg, err := s.conn.Receive()
		if err != nil {
			return err
		}
		if len(msg) > 0 && !isKeepaliveFrame(msg) {
			s.buf = append(s.buf, msg...)
		}
	}
	return nil
}

func (s *frameStream) Close() error {
	return s.conn.Close()
}
