// Package room implements the croc-p2p control plane: relay signaling, room
// membership, heartbeat liveness, coordinator rotation and file/bitfield
// fan-out.
//
// The relay wire protocol and PAKE-authenticated JOIN flow are owned by the
// Control Plane module owner (Member 3). This scaffold keeps an in-memory
// membership model so the rest of the project can be wired and tested early.
package room

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/internal/security"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// Manager is the default protocol.RoomManager implementation.
var _ protocol.RoomManager = (*Manager)(nil)

// PeerEventType classifies a membership transition reported by SubscribePeers.
type PeerEventType string

const (
	PeerEventJoined  PeerEventType = "joined"
	PeerEventLeft    PeerEventType = "left"
	PeerEventOffline PeerEventType = "offline"
)

// PeerEvent describes one peer joining, leaving or becoming offline.
type PeerEvent struct {
	Type PeerEventType
	Peer protocol.PeerInfo
}

// Manager tracks the local peer, the member list, the file catalog and subscribers.
type Manager struct {
	relayAddr string
	// signaler carries the control messages. Manager never dials anything
	// directly, which keeps the roster/election logic testable.
	signaler Signaler
	// security holds the PAKE provider and the AES-256 room key shared by every
	// member. It is installed by CreateRoom (coordinator) or by the PAKE
	// handshake in JoinRoom (newcomer), and handed to the data plane so every
	// PeerConn is encrypted end to end.
	security *security.PAKESecurityProvider
	// secret is the shared room secret used to answer PAKE handshakes while this
	// peer acts as coordinator.
	secret string
	// selfLocalAddr / selfPublicAddr / selfNAT are the data-plane addresses this
	// peer advertises in JOIN/PEER_LIST so peers on other machines can attempt a
	// direct QUIC dial or fall back to the relay. They are populated by the
	// caller (internal/p2p) before CreateRoom/JoinRoom.
	selfLocalAddr  string
	selfPublicAddr string
	selfNAT        protocol.NATType

	mu              sync.RWMutex
	roomID          string
	self            protocol.PeerInfo
	peers           map[string]protocol.PeerInfo
	files           []protocol.FileMeta
	coordinatorID   string
	term            uint64
	seq             uint64
	subscribers     map[uint64]func(protocol.ControlMessage)
	peerSubscribers map[uint64]func(PeerEvent)
	fileSubscribers map[uint64]func(protocol.FileMeta)
	nextSub         uint64

	heartbeatInterval time.Duration
	peerTimeout       time.Duration
	joinTimeout       time.Duration
	retryAttempts     int
	retryBase         time.Duration
	retryMax          time.Duration
	pendingPings      map[pingKey]chan struct{}
	// nextJoinOrder is the highest JoinOrder this peer has handed out or
	// observed in a PEER_LIST.
	nextJoinOrder uint64
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

// pingKey identifies one outstanding PING. The echoed timestamp works as a
// correlation ID without adding a request ID to the wire format.
type pingKey struct {
	peerID string
	sent   time.Time
}

// defaultJoinTimeout bounds how long a newcomer waits for PEER_LIST.
const defaultJoinTimeout = 5 * time.Second

// New returns a room manager targeting relayAddr (empty uses DefaultRelay).
// It uses an isolated in-memory LocalNetwork so unit tests run offline; use
// NewWithRelayDialer for the real croc relay control plane.
func New(relayAddr string) *Manager {
	if relayAddr == "" {
		relayAddr = protocol.DefaultRelay
	}
	m := NewWithSignaler(nil)
	m.relayAddr = relayAddr
	return m
}

// NewWithRelayDialer returns a room manager whose control messages travel over
// a relaySignaler backed by dialer at relayAddr. If dialer is nil, it falls
// back to an in-memory LocalNetwork.
func NewWithRelayDialer(relayAddr string, dialer RelayDialer) *Manager {
	if relayAddr == "" {
		relayAddr = protocol.DefaultRelay
	}
	if dialer == nil {
		return New(relayAddr)
	}
	m := NewWithSignaler(NewRelaySignaler(relayAddr, dialer))
	m.relayAddr = relayAddr
	return m
}

// SetSelfAddress records the data-plane addresses this peer advertises in
// JOIN/PEER_LIST. It must be called before CreateRoom/JoinRoom so peers on other
// machines learn the real LAN and public (STUN) addresses to punch through to.
func (m *Manager) SetSelfAddress(localAddr, publicAddr string, nat protocol.NATType) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.selfLocalAddr = localAddr
	m.selfPublicAddr = publicAddr
	m.selfNAT = nat
}

// SendControl sends an arbitrary control message to a single peer over the
// signaler. The data plane uses it to coordinate simultaneous hole punching
// (MsgPunchSyn) and relay data-room joins (MsgRelayDataReady) on the encrypted
// pair channel "<roomID>#<minID>-<maxID>".
func (m *Manager) SendControl(ctx context.Context, peerID string, msg protocol.ControlMessage) error {
	if peerID == "" {
		return fmt.Errorf("room: send control: empty recipient: %w", protocol.ErrInvalidMessage)
	}
	m.mu.RLock()
	roomID, selfID := m.roomID, m.self.ID
	m.mu.RUnlock()
	if roomID == "" || selfID == "" {
		return fmt.Errorf("room: send control to %q before joining a room: %w", peerID, protocol.ErrInvalidMessage)
	}
	if msg.Version == "" {
		msg.Version = protocol.ProtocolVersion
	}
	if msg.RoomID == "" {
		msg.RoomID = roomID
	}
	if msg.SenderID == "" {
		msg.SenderID = selfID
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now().UTC()
	}
	if err := m.signaler.Send(ctx, peerID, msg); err != nil {
		return fmt.Errorf("room: send %s to %q: %w", msg.Type, peerID, err)
	}
	return nil
}

// NewWithSignaler returns a room manager whose control messages travel through
// sig. A nil sig falls back to a private in-memory network.
func NewWithSignaler(sig Signaler) *Manager {
	if sig == nil {
		sig = NewLocalNetwork().Signaler()
	}
	return &Manager{
		relayAddr:         protocol.DefaultRelay,
		signaler:          sig,
		peers:             make(map[string]protocol.PeerInfo),
		subscribers:       make(map[uint64]func(protocol.ControlMessage)),
		peerSubscribers:   make(map[uint64]func(PeerEvent)),
		fileSubscribers:   make(map[uint64]func(protocol.FileMeta)),
		heartbeatInterval: protocol.DefaultHeartbeatInterval,
		peerTimeout:       protocol.DefaultPeerTimeout,
		joinTimeout:       defaultJoinTimeout,
		retryAttempts:     DefaultJoinAttempts,
		retryBase:         DefaultRetryBase,
		retryMax:          DefaultRetryMax,
		pendingPings:      make(map[pingKey]chan struct{}),
	}
}

// CreateRoom starts a room and makes this peer the first coordinator.
//
// The coordinator keeps the waiting room open for the whole session so
// newcomers can find it (spec #1).
func (m *Manager) CreateRoom(ctx context.Context, roomID, secret string) (protocol.PeerInfo, error) {
	if roomID == "" {
		return protocol.PeerInfo{}, fmt.Errorf("room: room id is required: %w", protocol.ErrInvalidMessage)
	}
	if secret == "" {
		return protocol.PeerInfo{}, fmt.Errorf("room: room secret is required: %w", protocol.ErrUnauthorized)
	}
	if err := ctx.Err(); err != nil {
		return protocol.PeerInfo{}, err
	}

	// The coordinator owns the room key. It is generated once and handed to
	// every newcomer over a PAKE-secured session, so the whole room shares a
	// single AES-256-GCM key for the control and data planes.
	provider := security.NewPAKESecurityProvider()
	roomKey := make([]byte, protocol.RoomKeySize)
	if _, err := rand.Read(roomKey); err != nil {
		return protocol.PeerInfo{}, fmt.Errorf("room: generate room key: %w", err)
	}
	if err := provider.SetRoomKey(roomKey); err != nil {
		return protocol.PeerInfo{}, fmt.Errorf("room: install room key: %w", err)
	}

	self := m.newSelfPeer(true)
	self.JoinOrder = 1
	lobby := lobbyRoomID(roomID)
	logging.Infof("room: create room=%q self=%s joining relay lobby=%q", roomID, self.ID, lobby)
	if err := joinWithRetry(ctx, m.signaler, lobby, self, m.retryAttempts, m.retryBase, m.retryMax); err != nil {
		logging.Errorf("room: create room=%q failed to open lobby %q: %v", roomID, lobby, err)
		return protocol.PeerInfo{}, fmt.Errorf("room: open waiting room %q: %w", lobby, err)
	}
	logging.Infof("room: create room=%q lobby ready, coordinator=%s", roomID, self.ID)

	m.mu.Lock()
	m.roomID = roomID
	m.self = self
	m.coordinatorID = self.ID
	m.term++
	m.seq = 0
	m.peers = map[string]protocol.PeerInfo{self.ID: self}
	m.files = nil
	m.nextJoinOrder = self.JoinOrder
	m.secret = secret
	m.security = provider
	m.mu.Unlock()

	m.pushSignalerSecurity(provider)
	m.startLoops(ctx)
	return self, nil
}

// JoinRoom adds this peer to an existing room.
//
// Handshake (spec #1/#2):
//  1. join the coordinator's waiting room, retrying while it is occupied;
//  2. send JOIN and wait for PEER_LIST, which carries the roster, the priority
//     order and the roster term;
//  3. leave the waiting room so the slot is free for the next newcomer.
//
// Joining never promotes the caller to coordinator: a peer only takes the role
// over through an election once the current coordinator is gone.
func (m *Manager) JoinRoom(ctx context.Context, roomID, secret string) (protocol.PeerInfo, []protocol.PeerInfo, error) {
	if roomID == "" {
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: room id is required: %w", protocol.ErrInvalidMessage)
	}
	if err := ctx.Err(); err != nil {
		return protocol.PeerInfo{}, nil, err
	}

	m.mu.RLock()
	currentRoom, selfID := m.roomID, m.self.ID
	currentSelf, currentRoster := m.self, snapshotPeers(m.peers)
	m.mu.RUnlock()

	if currentRoom != "" && currentRoom != roomID {
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: already in room %q: %w", currentRoom, protocol.ErrInvalidMessage)
	}
	if currentRoom == roomID && selfID != "" {
		// Already a member: a repeated join keeps the identity and the roster so
		// it cannot leave a second, permanent entry behind.
		return currentSelf, currentRoster, nil
	}

	self := m.newSelfPeer(false)
	// The handshake below reads the inbound stream itself, so stop any loops
	// left over from an earlier membership; they are restarted after the join.
	m.stopLoops()

	lobby := lobbyRoomID(roomID)
	logging.Infof("room: join room=%q self=%s joining relay lobby=%q", roomID, self.ID, lobby)
	if err := joinWithRetry(ctx, m.signaler, lobby, self, m.retryAttempts, m.retryBase, m.retryMax); err != nil {
		logging.Errorf("room: join room=%q failed to join lobby %q: %v", roomID, lobby, err)
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: join waiting room %q: %w", lobby, err)
	}
	// Whatever happens next, the slot must be free for the next newcomer.
	defer func() { _ = m.signaler.Leave(context.Background(), lobby) }()

	// Authenticate before the coordinator will accept JOIN. The PAKE exchange
	// runs in the waiting room; on success the coordinator hands us the room
	// key over the freshly authenticated session. A wrong password, or a peer
	// that never answers, fails here and the deferred Leave frees the slot.
	logging.Infof("room: join room=%q starting PAKE handshake in lobby", roomID)
	if err := m.lobbyHandshake(ctx, roomID, secret); err != nil {
		logging.Errorf("room: join room=%q PAKE handshake failed: %v", roomID, err)
		return protocol.PeerInfo{}, nil, err
	}
	logging.Infof("room: join room=%q PAKE handshake succeeded, sending JOIN", roomID)

	// Sign the JOIN with the freshly installed room key so the coordinator can
	// prove we completed the PAKE handshake: AuthToken = HMAC-SHA256(RoomKey,
	// roomID + ":" + peer.ID). A peer that never ran PAKE cannot compute it.
	m.mu.RLock()
	provider := m.security
	m.mu.RUnlock()
	if provider == nil {
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: JOIN before room key was installed: %w", protocol.ErrUnauthorized)
	}
	authToken, err := provider.SignJoin(roomID, self.ID)
	if err != nil {
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: sign JOIN: %w", err)
	}
	join := protocol.NewControlMessage(protocol.MsgJoin, roomID, self.ID)
	join.Peer = &self
	join.Join = &protocol.JoinPayload{Peer: &self, AuthToken: authToken}
	if err := m.signaler.SendRoom(ctx, lobby, *join); err != nil {
		return protocol.PeerInfo{}, nil, fmt.Errorf("room: send JOIN: %w", err)
	}

	list, err := m.waitForPeerList(ctx, m.joinTimeout)
	if err != nil {
		logging.Errorf("room: join room=%q waiting for PEER_LIST failed: %v", roomID, err)
		return protocol.PeerInfo{}, nil, err
	}
	logging.Infof("room: join room=%q received PEER_LIST (term=%d peers=%d files=%d)", roomID, list.Term, len(list.Peers), len(list.Files))

	m.mu.Lock()
	m.roomID = roomID
	m.self = self
	peerEvents, addedFiles, fileHandlers := m.applyRosterLocked(list)
	joined, roster := m.self, snapshotPeers(m.peers)
	m.mu.Unlock()

	m.publishPeerEvents(peerEvents...)
	notifyFileHandlers(addedFiles, fileHandlers)

	m.startLoops(ctx)
	return joined, roster, nil
}

// LeaveRoom removes this peer from the room.
//
// The departure is announced, and a leaving coordinator hands the role to its
// successor with a new term, so the room does not have to wait for a timeout.
// When the room empties there is no coordinator left.
func (m *Manager) LeaveRoom(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	// Stop the receive/heartbeat/acceptor loops first: a coordinator that is
	// blocked in AcceptStream must release the waiting-room stream so the next
	// newcomer is served by the promoted successor instead of being stolen and
	// dropped by the departing peer.
	m.stopLoops()

	m.mu.Lock()
	if m.roomID == "" {
		m.mu.Unlock()
		return nil
	}
	roomID, self := m.roomID, m.self
	wasCoordinator := m.coordinatorID == self.ID
	next, hasNext := m.successorLocked()
	term := m.term

	others := make([]protocol.PeerInfo, 0, len(m.peers))
	for _, peer := range m.peers {
		if peer.ID != self.ID {
			others = append(others, peer)
		}
	}

	m.peers = make(map[string]protocol.PeerInfo)
	m.files = nil
	m.self = protocol.PeerInfo{}
	m.roomID = ""
	m.coordinatorID = ""
	m.seq = 0
	m.nextJoinOrder = 0
	m.mu.Unlock()

	leave := *protocol.NewControlMessage(protocol.MsgLeave, roomID, self.ID)
	var handoff protocol.ControlMessage
	if wasCoordinator && hasNext {
		handoff = *protocol.NewControlMessage(protocol.MsgElectCoordinator, roomID, self.ID)
		handoff.Election = &protocol.ElectionInfo{
			CoordinatorID: next.ID,
			Term:          term + 1,
			Reason:        "coordinator left",
		}
	}

	for _, peer := range others {
		if err := m.signaler.Send(context.Background(), peer.ID, leave); err != nil {
			// Already unreachable; its own timeout handles the rest.
			continue
		}
		if wasCoordinator && hasNext {
			_ = m.signaler.Send(context.Background(), peer.ID, handoff)
		}
	}

	m.publish(leave)
	if wasCoordinator && hasNext {
		m.publish(handoff)
	}

	// Free the waiting-room slot.
	if err := m.signaler.Leave(context.Background(), lobbyRoomID(roomID)); err != nil {
		return fmt.Errorf("room: leave waiting room %q: %w", lobbyRoomID(roomID), err)
	}
	return nil
}

// Peers returns a sorted snapshot of the member list.
func (m *Manager) Peers() []protocol.PeerInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return snapshotPeers(m.peers)
}

// Coordinator returns the current coordinator, if any.
func (m *Manager) Coordinator() (protocol.PeerInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	peer, ok := m.peers[m.coordinatorID]
	return peer, ok && m.coordinatorID != ""
}

// Files returns a snapshot of the room's announced file catalog in announcement
// order. Every FileMeta is cloned so callers cannot mutate the manager's state.
func (m *Manager) Files() []protocol.FileMeta {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.snapshotFilesLocked()
}

// AnnounceFile records meta in the room's file catalog (deduplicated by ID /
// SHA256), broadcasts a FILE_ANNOUNCE envelope to every member in the room and
// notifies local subscribers. The FileMeta value (including ChunkHashes) is
// preserved verbatim without modifying or stripping any field.
func (m *Manager) AnnounceFile(ctx context.Context, meta protocol.FileMeta) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if meta.ID == "" && meta.SHA256 == "" {
		return fmt.Errorf("room: announce file with empty id: %w", protocol.ErrInvalidMessage)
	}

	m.mu.Lock()
	roomID, selfID := m.roomID, m.self.ID
	added, fileHandlers := m.recordFilesLocked(meta)
	m.mu.Unlock()

	notifyFileHandlers(added, fileHandlers)

	cloned := cloneFileMeta(meta)
	msg := protocol.NewControlMessage(protocol.MsgFileAnnounce, roomID, selfID)
	msg.File = &cloned
	if roomID != "" {
		m.broadcast(*msg)
	}
	m.publish(*msg)
	return nil
}

// PublishBitfield broadcasts a BITFIELD_UPDATE envelope so peers can track
// which chunks this node owns, and notifies local ControlMessage subscribers.
// It is part of protocol.RoomManager and used by the p2p Node to advertise
// newly owned chunks during downloads and after sharing.
func (m *Manager) PublishBitfield(ctx context.Context, update protocol.BitfieldUpdate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if update.FileID == "" {
		return fmt.Errorf("room: bitfield update with empty file id: %w", protocol.ErrInvalidMessage)
	}

	m.mu.RLock()
	roomID, selfID := m.roomID, m.self.ID
	m.mu.RUnlock()
	if roomID == "" || selfID == "" {
		return fmt.Errorf("room: bitfield update before joining a room: %w", protocol.ErrInvalidMessage)
	}
	if update.PeerID == "" {
		update.PeerID = selfID
	}

	msg := protocol.NewControlMessage(protocol.MsgBitfieldUpdate, roomID, selfID)
	msg.Bitfield = &update
	m.broadcast(*msg)
	m.publish(*msg)
	return nil
}

// SetLiveness overrides the heartbeat interval and peer timeout. It must be
// called before CreateRoom/JoinRoom because the heartbeat loop snapshots the
// interval when it starts.
func (m *Manager) SetLiveness(interval, timeout time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if interval > 0 {
		m.heartbeatInterval = interval
	}
	if timeout > 0 {
		m.peerTimeout = timeout
	}
}

// Heartbeat pings peerID and returns the measured round-trip time, refreshing
// its LastSeen liveness timestamp.
//
// The PING carries its send timestamp and the PONG echoes it, which correlates
// the reply with its request without adding a request ID to the wire format.
func (m *Manager) Heartbeat(ctx context.Context, peerID string) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	m.mu.RLock()
	roomID, selfID := m.roomID, m.self.ID
	_, known := m.peers[peerID]
	m.mu.RUnlock()
	if roomID == "" || !known {
		return 0, fmt.Errorf("room: heartbeat %q: %w", peerID, protocol.ErrPeerOffline)
	}

	start := time.Now()
	ping := protocol.NewControlMessage(protocol.MsgPing, roomID, selfID)
	ping.Timestamp = start.UTC()

	key := pingKey{peerID: peerID, sent: ping.Timestamp}
	wait := make(chan struct{}, 1)

	m.mu.Lock()
	if m.pendingPings == nil {
		m.pendingPings = make(map[pingKey]chan struct{})
	}
	m.pendingPings[key] = wait
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.pendingPings, key)
		m.mu.Unlock()
	}()

	if err := m.signaler.Send(ctx, peerID, *ping); err != nil {
		return 0, fmt.Errorf("room: ping %q: %w", peerID, err)
	}

	timer := time.NewTimer(m.peerTimeout)
	defer timer.Stop()
	select {
	case <-wait:
		return time.Since(start), nil
	case <-timer.C:
		return 0, fmt.Errorf("room: heartbeat %q timed out: %w", peerID, protocol.ErrPeerOffline)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// Subscribe registers a handler and returns an idempotent unsubscribe func.
func (m *Manager) Subscribe(handler func(protocol.ControlMessage)) func() {
	if handler == nil {
		return func() {}
	}
	m.mu.Lock()
	if m.subscribers == nil {
		m.subscribers = make(map[uint64]func(protocol.ControlMessage))
	}
	m.nextSub++
	id := m.nextSub
	m.subscribers[id] = handler
	m.mu.Unlock()

	return func() {
		m.mu.Lock()
		delete(m.subscribers, id)
		m.mu.Unlock()
	}
}

// SubscribePeers registers a callback for peer membership changes (joined,
// left, offline) and returns an idempotent unsubscribe function.
func (m *Manager) SubscribePeers(handler func(PeerEvent)) func() {
	if handler == nil {
		return func() {}
	}
	m.mu.Lock()
	if m.peerSubscribers == nil {
		m.peerSubscribers = make(map[uint64]func(PeerEvent))
	}
	m.nextSub++
	id := m.nextSub
	m.peerSubscribers[id] = handler
	m.mu.Unlock()

	return func() {
		m.mu.Lock()
		delete(m.peerSubscribers, id)
		m.mu.Unlock()
	}
}

// SubscribeFiles registers a callback for announced files and immediately
// replays every file already in the room's catalog in announcement order. It
// returns an idempotent unsubscribe function.
func (m *Manager) SubscribeFiles(handler func(protocol.FileMeta)) func() {
	if handler == nil {
		return func() {}
	}
	m.mu.Lock()
	if m.fileSubscribers == nil {
		m.fileSubscribers = make(map[uint64]func(protocol.FileMeta))
	}
	m.nextSub++
	id := m.nextSub
	m.fileSubscribers[id] = handler
	replay := m.snapshotFilesLocked()
	m.mu.Unlock()

	for _, meta := range replay {
		handler(meta)
	}

	return func() {
		m.mu.Lock()
		delete(m.fileSubscribers, id)
		m.mu.Unlock()
	}
}

// Close stops the background loops and releases the signaler.
func (m *Manager) Close() error {
	m.stopLoops()

	if m.signaler != nil {
		if err := m.signaler.Close(); err != nil {
			return fmt.Errorf("room: close signaler: %w", err)
		}
	}
	return nil
}

// stopLoops stops the receive and heartbeat loops. Calling it twice is safe.
func (m *Manager) stopLoops() {
	m.mu.Lock()
	cancel := m.cancel
	m.cancel = nil
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	m.wg.Wait()
}

// startLoops starts the receive loop and the heartbeat loop.
func (m *Manager) startLoops(ctx context.Context) {
	m.mu.Lock()
	if m.cancel != nil {
		m.mu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.mu.Unlock()

	m.wg.Add(3)
	go func() {
		defer m.wg.Done()
		m.recvLoop(loopCtx)
	}()
	go func() {
		defer m.wg.Done()
		m.heartbeatLoop(loopCtx)
	}()
	go func() {
		defer m.wg.Done()
		m.lobbyAcceptorLoop(loopCtx)
	}()
}

func (m *Manager) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.tick(ctx)
		}
	}
}

// tick runs one liveness round.
//
// Roles (spec #4):
//   - the coordinator pings every member, so a dead member is noticed and the
//     roster is re-broadcast;
//   - the successor (the next peer in priority order) pings the coordinator, so
//     a silent coordinator is noticed;
//   - everybody else stays quiet and follows PEER_LIST updates.
func (m *Manager) tick(ctx context.Context) {
	m.mu.RLock()
	roomID := m.roomID
	m.mu.RUnlock()
	if roomID == "" {
		return
	}

	m.sweep(time.Now())

	m.mu.RLock()
	selfID, coordID := m.self.ID, m.coordinatorID
	peers := snapshotPeers(m.peers)
	m.mu.RUnlock()
	if coordID == "" {
		return
	}

	if coordID == selfID {
		for _, peer := range peers {
			if peer.ID == selfID || peer.Status == protocol.PeerOffline {
				continue
			}
			if _, err := m.Heartbeat(ctx, peer.ID); err != nil {
				m.markOffline(peer.ID)
				m.broadcastRoster("peer timed out")
			}
		}
		return
	}

	next, ok := m.successor()
	if !ok || next.ID != selfID {
		return
	}
	if _, err := m.Heartbeat(ctx, coordID); err != nil {
		m.coordinatorSilent("coordinator silent")
	}
}

// successor returns the next coordinator in priority order: the earliest-joined
// online member after the current coordinator. Every peer computes the same
// answer from the same roster, which keeps hand-overs deterministic.
func (m *Manager) successor() (protocol.PeerInfo, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.successorLocked()
}

// successorLocked is successor for callers that already hold m.mu.
func (m *Manager) successorLocked() (protocol.PeerInfo, bool) {
	coord, ok := m.peers[m.coordinatorID]
	if !ok {
		return protocol.PeerInfo{}, false
	}

	var best protocol.PeerInfo
	found := false
	for _, peer := range m.peers {
		if peer.ID == coord.ID || peer.Status == protocol.PeerOffline {
			continue
		}
		if !joinedBefore(coord, peer) {
			continue
		}
		if !found || joinedBefore(peer, best) {
			best, found = peer, true
		}
	}
	return best, found
}

// sweep marks silent peers offline and starts an election if needed.
func (m *Manager) sweep(now time.Time) {
	m.mu.Lock()
	roomID := m.roomID
	selfID := m.self.ID

	var stale []protocol.PeerInfo
	for id, peer := range m.peers {
		if id == selfID {
			continue
		}
		if now.Sub(peer.LastSeen) > m.peerTimeout && peer.Status != protocol.PeerOffline {
			peer.Status = protocol.PeerOffline
			m.peers[id] = peer
			stale = append(stale, peer)
		}
	}

	coordinatorDown := false
	if len(m.peers) > 1 {
		cur, ok := m.peers[m.coordinatorID]
		coordinatorDown = !ok || cur.Status == protocol.PeerOffline
	}
	m.mu.Unlock()

	for _, peer := range stale {
		msg := protocol.NewControlMessage(protocol.MsgPing, roomID, selfID)
		p := peer
		msg.Peer = &p
		msg.Error = "liveness timeout"
		m.publish(*msg)
		m.publishPeerEvents(PeerEvent{Type: PeerEventOffline, Peer: peer})
	}

	if coordinatorDown {
		// Only the successor takes the role over; every other peer waits for
		// its announcement (spec #4).
		m.coordinatorSilent("coordinator timeout")
	}
}

// coordinatorSilent hands the role to this peer when it is the successor and
// the coordinator stopped answering. It bumps the term and announces the result
// to everybody so the room converges on one coordinator (spec #4).
//
// A peer that is not the successor does nothing: the peer in front of it is
// still alive and reacts to the same silence.
func (m *Manager) coordinatorSilent(reason string) {
	m.mu.Lock()
	if m.roomID == "" || m.self.ID == "" || m.coordinatorID == m.self.ID {
		m.mu.Unlock()
		return
	}
	next, ok := m.successorLocked()
	if !ok || next.ID != m.self.ID {
		m.mu.Unlock()
		return
	}

	oldCoordinator := m.coordinatorID
	var offlineEvent *PeerEvent
	if peer, ok := m.peers[oldCoordinator]; ok && peer.Status != protocol.PeerOffline {
		peer.Status = protocol.PeerOffline
		m.peers[oldCoordinator] = peer
		ev := PeerEvent{Type: PeerEventOffline, Peer: peer}
		offlineEvent = &ev
	}

	m.coordinatorID = m.self.ID
	m.term++
	m.seq = 0
	term := m.term
	self := m.self
	self.Coordinator = true
	m.self = self
	m.peers[self.ID] = self
	for id, peer := range m.peers {
		if id != self.ID && peer.Coordinator {
			peer.Coordinator = false
			m.peers[id] = peer
		}
	}
	roomID := m.roomID
	m.mu.Unlock()

	if offlineEvent != nil {
		m.publishPeerEvents(*offlineEvent)
	}

	// Take over the waiting room so newcomers can reach the new coordinator.
	_ = joinWithRetry(context.Background(), m.signaler, lobbyRoomID(roomID), self, m.retryAttempts, m.retryBase, m.retryMax)

	msg := protocol.NewControlMessage(protocol.MsgElectCoordinator, roomID, self.ID)
	msg.Election = &protocol.ElectionInfo{
		CoordinatorID: self.ID,
		Term:          term,
		Reason:        reason,
	}
	m.broadcast(*msg)
	m.broadcastRoster("new coordinator")
	m.publish(*msg)
}

func (m *Manager) publish(msg protocol.ControlMessage) {
	m.mu.RLock()
	handlers := make([]func(protocol.ControlMessage), 0, len(m.subscribers))
	for _, handler := range m.subscribers {
		handlers = append(handlers, handler)
	}
	m.mu.RUnlock()

	for _, handler := range handlers {
		handler(msg)
	}
}

func (m *Manager) publishPeerEvents(events ...PeerEvent) {
	if len(events) == 0 {
		return
	}
	m.mu.RLock()
	handlers := make([]func(PeerEvent), 0, len(m.peerSubscribers))
	for _, handler := range m.peerSubscribers {
		handlers = append(handlers, handler)
	}
	m.mu.RUnlock()

	for _, ev := range events {
		for _, handler := range handlers {
			handler(ev)
		}
	}
}

func notifyFileHandlers(files []protocol.FileMeta, handlers []func(protocol.FileMeta)) {
	if len(files) == 0 || len(handlers) == 0 {
		return
	}
	for _, meta := range files {
		for _, handler := range handlers {
			handler(cloneFileMeta(meta))
		}
	}
}

// recordFilesLocked appends any files from incoming that are not yet in m.files
// (deduplicating by FileMeta.ID and non-empty SHA256). Callers must hold m.mu.
func (m *Manager) recordFilesLocked(incoming ...protocol.FileMeta) ([]protocol.FileMeta, []func(protocol.FileMeta)) {
	var added []protocol.FileMeta
	for _, meta := range incoming {
		if meta.ID == "" && meta.SHA256 == "" {
			continue
		}
		if m.hasFileLocked(meta) {
			continue
		}
		cloned := cloneFileMeta(meta)
		m.files = append(m.files, cloned)
		added = append(added, cloneFileMeta(cloned))
	}
	if len(added) == 0 || len(m.fileSubscribers) == 0 {
		return added, nil
	}
	handlers := make([]func(protocol.FileMeta), 0, len(m.fileSubscribers))
	for _, handler := range m.fileSubscribers {
		handlers = append(handlers, handler)
	}
	return added, handlers
}

func (m *Manager) hasFileLocked(meta protocol.FileMeta) bool {
	for _, existing := range m.files {
		if sameFile(existing, meta) {
			return true
		}
	}
	return false
}

func sameFile(a, b protocol.FileMeta) bool {
	if a.ID != "" && b.ID != "" && a.ID == b.ID {
		return true
	}
	if a.SHA256 != "" && b.SHA256 != "" && a.SHA256 == b.SHA256 {
		return true
	}
	return false
}

func (m *Manager) snapshotFilesLocked() []protocol.FileMeta {
	if len(m.files) == 0 {
		return nil
	}
	out := make([]protocol.FileMeta, len(m.files))
	for i, meta := range m.files {
		out[i] = cloneFileMeta(meta)
	}
	return out
}

func cloneFileMeta(meta protocol.FileMeta) protocol.FileMeta {
	if meta.Bitfield != nil {
		bf := make([]byte, len(meta.Bitfield))
		copy(bf, meta.Bitfield)
		meta.Bitfield = bf
	}
	if meta.ChunkHashes != nil {
		ch := make([]byte, len(meta.ChunkHashes))
		copy(ch, meta.ChunkHashes)
		meta.ChunkHashes = ch
	}
	return meta
}

// joinedBefore reports whether a has coordinator priority over b.
//
// Priority is arrival order: the peer that entered the room first is the
// coordinator, and the earliest surviving member takes over when that peer
// leaves or times out. Arrival order comes from PeerInfo.JoinOrder (assigned by
// the coordinator starting from 1; 0 means unknown/unassigned and is sorted
// last). Ties are broken by peer ID so every machine computes the same winner.
func joinedBefore(a, b protocol.PeerInfo) bool {
	switch {
	case a.JoinOrder == 0 && b.JoinOrder == 0:
		return a.ID < b.ID
	case a.JoinOrder == 0:
		// Unknown join order counts as "joined last": a peer must not inherit
		// the coordinator role because its JoinOrder was unset or lost.
		return false
	case b.JoinOrder == 0:
		return true
	case a.JoinOrder != b.JoinOrder:
		return a.JoinOrder < b.JoinOrder
	default:
		return a.ID < b.ID
	}
}

// snapshotPeers returns the roster in coordinator priority order: earliest
// arrival first, ties broken by peer ID (see joinedBefore).
func snapshotPeers(peers map[string]protocol.PeerInfo) []protocol.PeerInfo {
	out := make([]protocol.PeerInfo, 0, len(peers))
	for _, peer := range peers {
		out = append(out, peer)
	}
	sort.Slice(out, func(i, j int) bool { return joinedBefore(out[i], out[j]) })
	return out
}

func (m *Manager) newSelfPeer(coordinator bool) protocol.PeerInfo {
	now := time.Now().UTC()
	name, err := os.Hostname()
	if err != nil || name == "" {
		name = "unknown"
	}
	m.mu.RLock()
	localAddr, publicAddr, nat := m.selfLocalAddr, m.selfPublicAddr, m.selfNAT
	m.mu.RUnlock()
	return protocol.PeerInfo{
		ID:          newPeerID(),
		Name:        name,
		Addr:        publicAddr,
		LocalAddr:   localAddr,
		NAT:         nat,
		Coordinator: coordinator,
		Status:      protocol.PeerOnline,
		JoinedAt:    now,
		LastSeen:    now,
	}
}

func newPeerID() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("peer-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf)
}

// lobbyHandshakeTimeout bounds the coordinator side of a waiting-room PAKE
// exchange so a half-open stream cannot pin a responder goroutine forever.
const lobbyHandshakeTimeout = 15 * time.Second

// maxRoomKeyFrame caps the framed, session-encrypted room-key message.
const maxRoomKeyFrame = 4096

// SecurityProvider returns the room's PAKE provider. It is nil until the peer
// has created or joined a room. The data plane installs it on Transport.Security
// so every PeerConn is AES-256-GCM protected with the shared room key.
func (m *Manager) SecurityProvider() protocol.SecurityProvider {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.security == nil {
		return nil
	}
	return m.security
}

// lobbyHandshake runs the PAKE exchange as the initiator and downloads the room
// key from the coordinator. It must be called while this peer stands in the
// waiting room. A wrong secret yields a wrapped protocol.ErrUnauthorized; a
// silent peer yields a wrapped protocol.ErrPeerOffline.
func (m *Manager) lobbyHandshake(ctx context.Context, roomID, secret string) error {
	streams, ok := m.signaler.(StreamSignaler)
	if !ok {
		return fmt.Errorf("room: signaler cannot carry a PAKE handshake: %w", protocol.ErrNotImplemented)
	}
	if secret == "" {
		return fmt.Errorf("room: room secret is required: %w", protocol.ErrUnauthorized)
	}

	hctx, cancel := context.WithTimeout(ctx, m.joinTimeout)
	defer cancel()

	stream, err := streams.OpenStream(hctx, lobbyRoomID(roomID))
	if err != nil {
		return fmt.Errorf("room: open PAKE stream: %v: %w", err, protocol.ErrPeerOffline)
	}
	defer stream.Close()

	done := make(chan handshakeOutcome, 1)
	go func() {
		provider, err := initiatePAKE(hctx, stream, secret, roomID)
		done <- handshakeOutcome{provider: provider, err: err}
	}()

	select {
	case <-hctx.Done():
		_ = stream.Close()
		return fmt.Errorf("room: PAKE handshake timed out: %v: %w", hctx.Err(), protocol.ErrPeerOffline)
	case out := <-done:
		if out.err != nil {
			return fmt.Errorf("room: PAKE authentication failed: %v: %w", out.err, protocol.ErrUnauthorized)
		}
		m.mu.Lock()
		m.security = out.provider
		m.secret = secret
		m.mu.Unlock()
		m.pushSignalerSecurity(out.provider)
		return nil
	}
}

// pushSignalerSecurity hands the room key to signalers that encrypt pair-room
// frames (the relay signaler). In-process signalers ignore it.
func (m *Manager) pushSignalerSecurity(provider protocol.SecurityProvider) {
	if setter, ok := m.signaler.(interface {
		SetSecurityProvider(protocol.SecurityProvider)
	}); ok {
		setter.SetSecurityProvider(provider)
	}
}

// handshakeOutcome carries the result of the initiator-side PAKE exchange.
type handshakeOutcome struct {
	provider *security.PAKESecurityProvider
	err      error
}

// initiatePAKE performs the initiator half of the handshake and installs the
// room key that the coordinator sends over the authenticated session.
func initiatePAKE(ctx context.Context, stream io.ReadWriteCloser, secret, roomID string) (*security.PAKESecurityProvider, error) {
	session := security.NewPAKESecurityProvider()
	if _, err := session.Handshake(ctx, stream, secret, roomID, protocol.HandshakeInitiator); err != nil {
		return nil, err
	}
	sealed, err := readRoomKeyFrame(stream)
	if err != nil {
		return nil, fmt.Errorf("receive room key: %w", err)
	}
	roomKey, err := session.Decrypt(sealed)
	if err != nil {
		return nil, fmt.Errorf("decrypt room key: %w", err)
	}
	provider := security.NewPAKESecurityProvider()
	if err := provider.SetRoomKey(roomKey); err != nil {
		return nil, fmt.Errorf("install room key: %w", err)
	}
	return provider, nil
}

// lobbyAcceptorLoop answers inbound PAKE handshakes while this peer is the
// coordinator. It stops as soon as the peer is no longer a coordinator or the
// manager shuts down.
func (m *Manager) lobbyAcceptorLoop(ctx context.Context) {
	streams, ok := m.signaler.(StreamSignaler)
	if !ok {
		return
	}
	for {
		if ctx.Err() != nil {
			return
		}
		m.mu.RLock()
		roomID := m.roomID
		coordinator := m.self.ID != "" && m.coordinatorID == m.self.ID
		m.mu.RUnlock()

		// Wait until this peer is (or becomes) the coordinator. A successor may
		// be promoted long after startLoops, so the loop must not exit merely
		// because it is not the coordinator yet.
		if !coordinator || roomID == "" {
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		stream, err := streams.AcceptStream(ctx, lobbyRoomID(roomID))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Transient (e.g. relay room contention): retry shortly.
			select {
			case <-ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		// Serve the handshake inline: the relay "#pake" stream room holds a
		// single 2-peer pair, so the accept loop must not dial it again until
		// this handshake is finished.
		m.runLobbyResponder(ctx, stream)
	}
}

// runLobbyResponder performs the responder half of the PAKE exchange and sends
// the room key once the session is authenticated.
func (m *Manager) runLobbyResponder(ctx context.Context, stream io.ReadWriteCloser) {
	defer stream.Close()

	m.mu.RLock()
	provider := m.security
	secret, roomID := m.secret, m.roomID
	m.mu.RUnlock()
	if provider == nil || secret == "" || roomID == "" {
		return
	}

	hctx, cancel := context.WithTimeout(ctx, lobbyHandshakeTimeout)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- respondPAKE(hctx, stream, secret, roomID, provider)
	}()

	select {
	case <-hctx.Done():
		// Closing the stream unblocks a responder stuck on a dead peer.
		_ = stream.Close()
	case <-done:
	}
}

// respondPAKE runs the responder half and ships the room key, encrypted with the
// PAKE session key, over the same stream.
func respondPAKE(ctx context.Context, stream io.ReadWriteCloser, secret, roomID string, provider *security.PAKESecurityProvider) error {
	session := security.NewPAKESecurityProvider()
	if _, err := session.Handshake(ctx, stream, secret, roomID, protocol.HandshakeResponder); err != nil {
		return err
	}
	sealed, err := session.Encrypt(provider.RoomKey())
	if err != nil {
		return err
	}
	return writeRoomKeyFrame(stream, sealed)
}

// readRoomKeyFrame reads one length-prefixed, session-encrypted room-key blob.
func readRoomKeyFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxRoomKeyFrame {
		return nil, fmt.Errorf("invalid room-key frame size %d: %w", size, protocol.ErrInvalidMessage)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// writeRoomKeyFrame writes one length-prefixed, session-encrypted room-key blob.
func writeRoomKeyFrame(w io.Writer, data []byte) error {
	if len(data) == 0 || len(data) > maxRoomKeyFrame {
		return fmt.Errorf("invalid room-key frame size %d: %w", len(data), protocol.ErrInvalidMessage)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))
	if err := writeAll(w, header[:]); err != nil {
		return err
	}
	return writeAll(w, data)
}

// writeAll writes every byte, retrying short writes.
func writeAll(w io.Writer, data []byte) error {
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
