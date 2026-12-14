package room

import (
	"context"
	"fmt"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// lobbyRoomID is the relay room a coordinator keeps open so newcomers can find
// it. Pair rooms follow roomID#idA-idB; the waiting room is the special
// "#lobby" channel mapped onto a real relay room by signaler_relay.go.
func lobbyRoomID(roomID string) string {
	return roomID + "#lobby"
}

// recvLoop feeds inbound control messages to the handlers until the manager is
// closed.
func (m *Manager) recvLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-m.signaler.Recv():
			if !ok {
				return
			}
			m.handleMessage(msg)
		}
	}
}

// handleMessage routes one inbound envelope.
func (m *Manager) handleMessage(msg protocol.ControlMessage) {
	switch msg.Type {
	case protocol.MsgJoin:
		m.handleJoin(msg)
	case protocol.MsgPeerList:
		m.handlePeerList(msg)
	case protocol.MsgFileAnnounce:
		m.handleFileAnnounce(msg)
	case protocol.MsgBitfieldUpdate:
		// Swarm metadata is application state: forward it to subscribers so the
		// node integration can register peer bitfields.
		m.publish(msg)
	case protocol.MsgPing:
		m.handlePing(msg)
	case protocol.MsgPong:
		m.handlePong(msg)
	case protocol.MsgElectCoordinator:
		m.handleElection(msg)
	case protocol.MsgLeave:
		m.handleLeave(msg)
	case protocol.MsgPunchSyn, protocol.MsgRelayDataReady:
		// Data-plane coordination signals arrive on the encrypted pair channel.
		// Forward them to subscribers (the p2p Node) so the transport can react.
		logging.Infof("control: recv %s from %s", msg.Type, msg.SenderID)
		m.publish(msg)
	}
}

// handleFileAnnounce records an announced file in the local catalog and
// notifies subscribers. The FileMeta payload is kept verbatim; duplicate files
// (same ID or SHA256) are ignored so subscribers and the catalog never see
// duplicates.
func (m *Manager) handleFileAnnounce(msg protocol.ControlMessage) {
	if msg.File == nil {
		return
	}
	meta := *msg.File
	if meta.ID == "" && meta.SHA256 == "" {
		return
	}

	m.mu.Lock()
	if m.roomID == "" || msg.RoomID != m.roomID {
		m.mu.Unlock()
		return
	}
	added, fileHandlers := m.recordFilesLocked(meta)
	forward := len(added) > 0 && m.coordinatorID == m.self.ID && msg.SenderID != m.self.ID
	m.mu.Unlock()

	if len(added) == 0 {
		return
	}
	notifyFileHandlers(added, fileHandlers)
	m.publish(msg)
	if forward {
		m.broadcastExcept(msg, msg.SenderID)
	}
}

// handleElection adopts a coordinator announced by another peer.
//
// A higher term wins and makes the previous coordinator step down, which is how
// a slow-but-alive coordinator and its successor converge on one leader (split
// brain). At the same term the coordinator we already know is kept so two peers
// cannot trade the role back and forth.
func (m *Manager) handleElection(msg protocol.ControlMessage) {
	if msg.Election == nil || msg.Election.CoordinatorID == "" {
		return
	}
	coordID, term := msg.Election.CoordinatorID, msg.Election.Term

	m.mu.Lock()
	if m.roomID == "" || msg.RoomID != m.roomID {
		m.mu.Unlock()
		return
	}
	stale := term < m.term || (term == m.term && coordID == m.coordinatorID)
	// Equal term but a different name: only step down if we do not own that
	// term ourselves.
	contested := term == m.term && m.coordinatorID == m.self.ID
	if stale || contested {
		m.mu.Unlock()
		return
	}

	wasCoordinator := m.coordinatorID == m.self.ID
	for id, peer := range m.peers {
		peer.Coordinator = id == coordID
		m.peers[id] = peer
	}
	if term > m.term {
		m.seq = 0
	}
	m.term = term
	m.coordinatorID = coordID
	if self, ok := m.peers[m.self.ID]; ok {
		m.self = self
	} else {
		self := m.self
		self.Coordinator = coordID == m.self.ID
		m.self = self
	}
	roomID, self := m.roomID, m.self
	becameCoordinator := coordID == self.ID
	m.mu.Unlock()

	if wasCoordinator && !becameCoordinator {
		_ = m.signaler.Leave(context.Background(), lobbyRoomID(roomID))
	}
	if becameCoordinator {
		_ = joinWithRetry(context.Background(), m.signaler, lobbyRoomID(roomID), self, m.retryAttempts, m.retryBase, m.retryMax)
	}

	m.publish(msg)
	if becameCoordinator {
		// Announce the new role with the new term so every peer converges.
		m.broadcastRoster("new coordinator")
	}
}

// handleLeave removes a peer that announced it is going away. Only the
// coordinator has to fan the new roster out.
func (m *Manager) handleLeave(msg protocol.ControlMessage) {
	m.mu.Lock()
	if m.roomID == "" || msg.RoomID != m.roomID {
		m.mu.Unlock()
		return
	}
	leftPeer, ok := m.peers[msg.SenderID]
	if !ok {
		m.mu.Unlock()
		return
	}
	delete(m.peers, msg.SenderID)
	isCoordinator := m.coordinatorID == m.self.ID
	m.mu.Unlock()

	m.publishPeerEvents(PeerEvent{Type: PeerEventLeft, Peer: leftPeer})
	m.publish(msg)
	if isCoordinator {
		m.broadcastRoster("peer left")
	}
}

// handlePing answers with a PONG that echoes the timestamp and refreshes the
// sender's liveness.
func (m *Manager) handlePing(msg protocol.ControlMessage) {
	m.mu.Lock()
	roomID, selfID := m.roomID, m.self.ID
	if roomID == "" || msg.RoomID != roomID {
		m.mu.Unlock()
		return
	}
	if peer, ok := m.peers[msg.SenderID]; ok {
		peer.LastSeen = time.Now().UTC()
		if peer.Status == protocol.PeerOffline {
			peer.Status = protocol.PeerOnline
		}
		m.peers[msg.SenderID] = peer
	}
	m.mu.Unlock()

	pong := protocol.NewControlMessage(protocol.MsgPong, roomID, selfID)
	pong.Timestamp = msg.Timestamp // echo so the pinger can match its PING
	if err := m.signaler.Send(context.Background(), msg.SenderID, *pong); err != nil {
		m.markOffline(msg.SenderID)
	}
}

// handlePong completes the matching Heartbeat call.
func (m *Manager) handlePong(msg protocol.ControlMessage) {
	key := pingKey{peerID: msg.SenderID, sent: msg.Timestamp}

	m.mu.Lock()
	wait, pending := m.pendingPings[key]
	if pending {
		delete(m.pendingPings, key)
	}
	if peer, ok := m.peers[msg.SenderID]; ok {
		peer.LastSeen = time.Now().UTC()
		if peer.Status == protocol.PeerOffline {
			peer.Status = protocol.PeerOnline
		}
		m.peers[msg.SenderID] = peer
	}
	m.mu.Unlock()

	if pending {
		select {
		case wait <- struct{}{}:
		default:
		}
	}
}

// handleJoin accepts a newcomer. Only the coordinator answers JOIN, so the
// roster has exactly one writer.
//
// A JOIN is honored only when it carries a valid AuthToken: an HMAC-SHA256 over
// roomID + ":" + peer.ID keyed with the room's RoomKey. Since the room key is
// only disclosed over a successful PAKE exchange, a peer that injects a bare
// JOIN into the waiting room (or presents a forged token) fails this check and
// is refused before it can touch the roster or trigger a PEER_LIST.
func (m *Manager) handleJoin(msg protocol.ControlMessage) {
	if msg.Peer == nil {
		return
	}

	m.mu.RLock()
	roomID, selfID := m.roomID, m.self.ID
	isCoordinator := m.coordinatorID == m.self.ID
	provider := m.security
	m.mu.RUnlock()

	if roomID == "" || msg.RoomID != roomID || !isCoordinator {
		// Not the coordinator (or not our room): ignore.
		return
	}

	var token []byte
	if msg.Join != nil {
		token = msg.Join.AuthToken
	}
	if provider == nil || !provider.VerifyJoin(roomID, msg.Peer.ID, token) {
		// Missing or forged token: reject without adding the peer to the
		// roster and without emitting a PEER_LIST.
		reject := protocol.NewControlMessage(protocol.MsgError, roomID, selfID)
		reject.Error = "unauthorized: invalid JOIN auth token"
		_ = m.signaler.SendRoom(context.Background(), lobbyRoomID(roomID), *reject)
		return
	}

	now := time.Now().UTC()

	m.mu.Lock()
	if m.roomID == "" || msg.RoomID != m.roomID || m.coordinatorID != m.self.ID {
		// Re-check: the roster may have changed while we verified the token.
		m.mu.Unlock()
		return
	}
	peer := *msg.Peer
	peer.Status = protocol.PeerOnline
	peer.Coordinator = false
	peer.LastSeen = now
	peer.JoinedAt = now
	m.nextJoinOrder++
	peer.JoinOrder = m.nextJoinOrder
	m.peers[peer.ID] = peer
	lobby := lobbyRoomID(m.roomID)
	m.mu.Unlock()

	m.publishPeerEvents(PeerEvent{Type: PeerEventJoined, Peer: peer})
	logging.Infof("control: JOIN accepted for peer=%s name=%q", peer.ID, peer.Name)

	// Reply while the newcomer is still standing in the waiting room.
	if err := m.signaler.SendRoom(context.Background(), lobby, m.rosterMessage("join accepted")); err != nil {
		// The newcomer left before the reply; the heartbeat will drop it.
		m.markOffline(msg.Peer.ID)
	}
	// Fan the new roster out to everybody else; the newcomer just got it.
	m.broadcastRosterExcept("roster changed", msg.Peer.ID)
}

// handlePeerList adopts the coordinator's roster and file catalog.
func (m *Manager) handlePeerList(msg protocol.ControlMessage) {
	if msg.Term == 0 {
		return
	}
	logging.Infof("control: recv PEER_LIST from %s (term=%d seq=%d peers=%d files=%d)",
		msg.SenderID, msg.Term, msg.Seq, len(msg.Peers), len(msg.Files))

	m.mu.Lock()
	stale := m.roomID == "" ||
		msg.RoomID != m.roomID ||
		msg.Term < m.term ||
		(msg.Term == m.term && msg.Seq != 0 && msg.Seq <= m.seq)
	var (
		peerEvents   []PeerEvent
		addedFiles   []protocol.FileMeta
		fileHandlers []func(protocol.FileMeta)
	)
	if !stale {
		peerEvents, addedFiles, fileHandlers = m.applyRosterLocked(msg)
	}
	m.mu.Unlock()

	if stale {
		return
	}
	m.publishPeerEvents(peerEvents...)
	notifyFileHandlers(addedFiles, fileHandlers)
	m.publish(msg)
}

// applyRosterLocked replaces the roster with the coordinator's view and merges
// any announced files carried by PEER_LIST. The caller must hold m.mu.
func (m *Manager) applyRosterLocked(msg protocol.ControlMessage) ([]PeerEvent, []protocol.FileMeta, []func(protocol.FileMeta)) {
	oldPeers := m.peers
	selfID := m.self.ID

	roster := make(map[string]protocol.PeerInfo, len(msg.Peers)+1)
	coordID := msg.SenderID
	for _, peer := range msg.Peers {
		roster[peer.ID] = peer
		if peer.Coordinator {
			coordID = peer.ID
		}
	}
	if selfID != "" {
		if self, ok := roster[selfID]; ok {
			m.self = self
		} else {
			// The coordinator answered before recording us; keep our own entry
			// so we do not vanish from the roster.
			roster[selfID] = m.self
		}
	}

	var peerEvents []PeerEvent
	for _, peer := range msg.Peers {
		if peer.ID == selfID {
			continue
		}
		oldPeer, existed := oldPeers[peer.ID]
		switch {
		case !existed && peer.Status == protocol.PeerOffline:
			peerEvents = append(peerEvents, PeerEvent{Type: PeerEventOffline, Peer: peer})
		case !existed:
			peerEvents = append(peerEvents, PeerEvent{Type: PeerEventJoined, Peer: peer})
		case oldPeer.Status != protocol.PeerOffline && peer.Status == protocol.PeerOffline:
			peerEvents = append(peerEvents, PeerEvent{Type: PeerEventOffline, Peer: peer})
		case oldPeer.Status == protocol.PeerOffline && peer.Status != protocol.PeerOffline:
			peerEvents = append(peerEvents, PeerEvent{Type: PeerEventJoined, Peer: peer})
		}
	}
	for _, oldPeer := range snapshotPeers(oldPeers) {
		if oldPeer.ID == selfID {
			continue
		}
		if _, stillThere := roster[oldPeer.ID]; !stillThere {
			peerEvents = append(peerEvents, PeerEvent{Type: PeerEventLeft, Peer: oldPeer})
		}
	}

	m.peers = roster
	if msg.Term > m.term {
		m.seq = msg.Seq
	} else if msg.Seq > m.seq {
		m.seq = msg.Seq
	}
	m.term = msg.Term
	if coordID != "" {
		m.coordinatorID = coordID
	}
	if self, ok := m.peers[selfID]; ok {
		m.self = self
	}
	// Keep the join-order counter ahead of the adopted roster so a future
	// newcomer cannot sort before an existing member after a coordinator takeover.
	for _, peer := range m.peers {
		if peer.JoinOrder > m.nextJoinOrder {
			m.nextJoinOrder = peer.JoinOrder
		}
	}

	addedFiles, fileHandlers := m.recordFilesLocked(msg.Files...)
	return peerEvents, addedFiles, fileHandlers
}

// rosterMessage builds a PEER_LIST with the roster in priority order and the
// full file catalog attached so newcomers and potential successors stay in sync.
func (m *Manager) rosterMessage(_ string) protocol.ControlMessage {
	m.mu.Lock()
	m.seq++
	roomID, selfID, term, seq := m.roomID, m.self.ID, m.term, m.seq
	peers := snapshotPeers(m.peers)
	files := m.snapshotFilesLocked()
	m.mu.Unlock()

	logging.Infof("control: build PEER_LIST room=%q sender=%s term=%d seq=%d peers=%d files=%d",
		roomID, selfID, term, seq, len(peers), len(files))
	msg := protocol.NewControlMessage(protocol.MsgPeerList, roomID, selfID)
	msg.Term = term
	msg.Seq = seq
	msg.Peers = peers
	msg.Files = files
	return *msg
}

// broadcastRoster pushes the current roster to every other member.
func (m *Manager) broadcastRoster(reason string) {
	m.broadcastRosterExcept(reason, "")
}

// broadcastRosterExcept is broadcastRoster without the peer named skip. The
// newcomer that just received the roster in the JOIN reply does not need a
// second copy of it.
func (m *Manager) broadcastRosterExcept(reason, skip string) {
	m.mu.RLock()
	roomID, selfID := m.roomID, m.self.ID
	peers := snapshotPeers(m.peers)
	m.mu.RUnlock()
	if roomID == "" || len(peers) < 2 {
		return
	}

	msg := m.rosterMessage(reason)
	for _, peer := range peers {
		if peer.ID == selfID || peer.ID == skip {
			continue
		}
		if err := m.signaler.Send(context.Background(), peer.ID, msg); err != nil {
			m.markOffline(peer.ID)
		}
	}
}

// broadcast sends msg to every other member.
func (m *Manager) broadcast(msg protocol.ControlMessage) {
	m.broadcastExcept(msg, "")
}

// broadcastExcept sends msg to every other member except skip.
func (m *Manager) broadcastExcept(msg protocol.ControlMessage, skip string) {
	m.mu.RLock()
	selfID := m.self.ID
	peers := snapshotPeers(m.peers)
	m.mu.RUnlock()

	for _, peer := range peers {
		if peer.ID == selfID || peer.ID == skip {
			continue
		}
		if err := m.signaler.Send(context.Background(), peer.ID, msg); err != nil {
			m.markOffline(peer.ID)
		}
	}
}

// markOffline flips a roster entry to offline and notifies peer subscribers.
func (m *Manager) markOffline(peerID string) {
	m.mu.Lock()
	peer, ok := m.peers[peerID]
	if !ok || peer.Status == protocol.PeerOffline {
		m.mu.Unlock()
		return
	}
	peer.Status = protocol.PeerOffline
	m.peers[peerID] = peer
	m.mu.Unlock()

	m.publishPeerEvents(PeerEvent{Type: PeerEventOffline, Peer: peer})
}

// waitForPeerList blocks until the coordinator answers the JOIN.
func (m *Manager) waitForPeerList(ctx context.Context, timeout time.Duration) (protocol.ControlMessage, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case msg, ok := <-m.signaler.Recv():
			if !ok {
				return protocol.ControlMessage{}, fmt.Errorf("room: signaler closed while waiting for PEER_LIST: %w", protocol.ErrPeerOffline)
			}
			switch msg.Type {
			case protocol.MsgPeerList:
				return msg, nil
			case protocol.MsgError:
				return protocol.ControlMessage{}, fmt.Errorf("room: coordinator rejected the join: %s: %w", msg.Error, protocol.ErrUnauthorized)
			}
		case <-timer.C:
			return protocol.ControlMessage{}, fmt.Errorf("room: no PEER_LIST from the coordinator: %w", protocol.ErrPeerOffline)
		case <-ctx.Done():
			return protocol.ControlMessage{}, ctx.Err()
		}
	}
}
