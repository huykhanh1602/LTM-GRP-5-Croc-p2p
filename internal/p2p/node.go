// Package p2p wires the room control plane, the transport data plane and the
// chunker into a single Node that the CLI drives.
//
// A Node owns a room.Manager (membership + PAKE), a transport.Transport (QUIC
// direct / relay fallback, every PeerConn AES-256-GCM sealed with the room key)
// and a chunker.Manager (512 KiB chunks, bitfields, multi-source swarm).
//
// Chunk transfers use a tiny request/response protocol framed over the encrypted
// PeerConn:
//
//	requester -> [len][json chunkRequest]
//	responder -> [len][json chunkResponse]
//
// Because the PeerConn is wrapped by transport.secureStream, the ChunkData never
// appears in plaintext on the wire.
package p2p

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/chunker"
	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/internal/room"
	"github.com/huykhanh1602/croc-p2p/internal/transport"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// AddrRegistry maps peer IDs to reachable data-plane addresses. It lets peers in
// one process (and, in a real deployment, an out-of-band address exchange) find
// each other for direct QUIC dials.
type AddrRegistry struct {
	mu    sync.RWMutex
	addrs map[string]string
}

// NewAddrRegistry returns an empty registry.
func NewAddrRegistry() *AddrRegistry {
	return &AddrRegistry{addrs: make(map[string]string)}
}

// Set records the data-plane address of peerID.
func (r *AddrRegistry) Set(peerID, addr string) {
	if r == nil || peerID == "" || addr == "" {
		return
	}
	r.mu.Lock()
	r.addrs[peerID] = addr
	r.mu.Unlock()
}

// Get returns the recorded address of peerID, or "".
func (r *AddrRegistry) Get(peerID string) string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.addrs[peerID]
}

// Config configures a Node.
type Config struct {
	// RelayAddr is the croc relay used for the last-resort data plane.
	RelayAddr string
	// Signaler overrides the control-plane signalling. A nil signaler uses the
	// package default (in-process LocalNetwork).
	Signaler room.Signaler
	// ListenAddr forces the UDP bind address for the QUIC listener.
	ListenAddr string
	// Addrs is the shared peer-address registry used for direct dials.
	Addrs *AddrRegistry
	// HeartbeatInterval / PeerTimeout tune liveness (zero keeps defaults). They
	// must be set before Create/Join.
	HeartbeatInterval time.Duration
	PeerTimeout       time.Duration
}

// Node is one fully-connected croc-p2p participant.
type Node struct {
	relayAddr  string
	listenAddr string
	relayMode  bool
	partDir    string
	addrs      *AddrRegistry

	roomID string
	selfID string

	room      *room.Manager
	transport *transport.Transport
	chunks    *chunker.Manager

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	unsubscribe      func()
	unsubscribeFiles func()
	unsubscribePeers func()

	closeOnce sync.Once
	closeErr  error

	mu      sync.RWMutex
	files   map[string]protocol.FileMeta
	holders map[string]map[string]bool // fileID -> peerID -> true

	fetchMu sync.Mutex
	fetched map[string]int // source peer -> chunks fetched from it
	served  map[string]int // requester peer -> chunks served to it

	peerConnMu sync.Mutex
	peerConns  map[string]*peerChunkPool // StreamsPerPeer lanes per peer
	laneSeq    atomic.Uint64

	// haveCh feeds the debounced bitfield publisher driven by onHave.
	haveCh   chan string
	haveOnce sync.Once
}

// lanePipelineDepth is how many chunk requests may be in flight on one lane.
// The wire protocol is still strict request/response (responses arrive in
// request order), but a lane no longer stops the network after every 512 KiB
// chunk waiting for a full round trip.
const lanePipelineDepth = 4

// peerChunkConn is one persistent data-plane lane to a peer. It holds the
// session currently serving the lane and a slot semaphore that caps how many
// requests may be in flight on the lane at once.
type peerChunkConn struct {
	lane    int
	slots   chan struct{}
	dialMu  sync.Mutex
	mu      sync.Mutex
	session *laneSession
}

// peerChunkPool is the set of data-plane lanes for one peer.
type peerChunkPool struct {
	lanes [protocol.StreamsPerPeer]*peerChunkConn
}

// laneRequest is one ChunkRequest waiting for its response on a lane.
type laneRequest struct {
	req  protocol.ChunkRequest
	resp chan laneResult
}

type laneResult struct {
	resp protocol.ChunkData
	err  error
}

func (lr *laneRequest) deliver(res laneResult) {
	select {
	case lr.resp <- res:
	default:
	}
}

// laneSession owns one persistent PeerConn and pipelines request/response pairs
// over it: a writer goroutine sends requests, a reader goroutine reads the
// ordered response stream and resolves waiting requests FIFO. Responses on a
// single stream arrive in request order, so FIFO matching is exact and the
// wire frame format is unchanged.
type laneSession struct {
	lane   int
	conn   protocol.PeerConn
	reader *bufio.Reader
	writer *bufio.Writer

	sendCh chan *laneRequest
	done   chan struct{}

	mu      sync.Mutex
	cond    *sync.Cond
	pending []*laneRequest
	dead    bool
	err     error

	closeOnce sync.Once
}

func newLaneSession(lane int, conn protocol.PeerConn) *laneSession {
	s := &laneSession{
		lane:   lane,
		conn:   conn,
		reader: bufio.NewReaderSize(conn, chunker.WireBufferSize),
		writer: bufio.NewWriterSize(conn, chunker.WireBufferSize),
		sendCh: make(chan *laneRequest, lanePipelineDepth),
		done:   make(chan struct{}),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

func (s *laneSession) start() {
	go s.writeLoop()
	go s.readLoop()
}

func (s *laneSession) writeLoop() {
	for {
		select {
		case <-s.done:
			return
		case lr := <-s.sendCh:
			if lr == nil {
				return
			}
			stop := setWriteDeadline(s.conn, chunker.WireTimeout)
			err := chunker.WriteChunkRequest(s.writer, lr.req)
			if err == nil {
				err = s.writer.Flush()
			}
			stop()
			if err != nil {
				s.fail(fmt.Errorf("p2p: lane %d: send chunk request: %w", s.lane, err))
				return
			}
		}
	}
}

func (s *laneSession) readLoop() {
	for {
		s.mu.Lock()
		for len(s.pending) == 0 && !s.dead {
			s.cond.Wait()
		}
		if s.dead {
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()

		stop := setReadDeadline(s.conn, chunker.WireTimeout)
		msgType, payload, err := chunker.ReadChunkMessage(s.reader)
		stop()
		if err != nil {
			s.fail(fmt.Errorf("p2p: lane %d: read chunk response: %w", s.lane, err))
			return
		}

		s.mu.Lock()
		if len(s.pending) == 0 || s.dead {
			s.mu.Unlock()
			continue
		}
		lr := s.pending[0]
		s.pending = s.pending[1:]
		s.mu.Unlock()

		res, broken := decodeLaneResponse(s.lane, msgType, payload)
		lr.deliver(res)
		if broken {
			s.fail(res.err)
			return
		}
	}
}

// decodeLaneResponse decodes one response frame. broken reports whether the
// lane stream can no longer be trusted and must be torn down; a peer-reported
// chunk-unavailable error is a valid response and keeps the lane healthy.
func decodeLaneResponse(lane int, msgType byte, payload []byte) (res laneResult, broken bool) {
	switch msgType {
	case chunker.WireTypeData:
		resp, err := chunker.DecodeChunkData(payload)
		if err != nil {
			return laneResult{err: fmt.Errorf("p2p: lane %d: decode chunk data: %w", lane, err)}, true
		}
		return laneResult{resp: resp}, false
	case chunker.WireTypeError:
		return laneResult{err: fmt.Errorf("p2p: %s: %w", string(payload), protocol.ErrChunkUnavailable)}, false
	default:
		return laneResult{err: fmt.Errorf("p2p: peer returned unexpected message type %d: %w", msgType, protocol.ErrInvalidMessage)}, true
	}
}

func (s *laneSession) fail(err error) {
	if err == nil {
		err = fmt.Errorf("p2p: lane %d closed: %w", s.lane, protocol.ErrP2PUnavailable)
	}
	s.mu.Lock()
	if s.dead {
		s.mu.Unlock()
		return
	}
	s.dead = true
	s.err = err
	pending := s.pending
	s.pending = nil
	close(s.done)
	s.cond.Broadcast()
	s.mu.Unlock()

	s.closeOnce.Do(func() { _ = s.conn.Close() })
	for _, lr := range pending {
		lr.deliver(laneResult{err: err})
	}
}

func (s *laneSession) isDead() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead
}

func (s *laneSession) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	return fmt.Errorf("p2p: lane %d closed: %w", s.lane, protocol.ErrP2PUnavailable)
}

func (s *laneSession) roundTrip(ctx context.Context, req protocol.ChunkRequest) (protocol.ChunkData, error) {
	if err := ctx.Err(); err != nil {
		return protocol.ChunkData{}, err
	}
	lr := &laneRequest{req: req, resp: make(chan laneResult, 1)}

	s.mu.Lock()
	if s.dead {
		err := s.err
		s.mu.Unlock()
		if err == nil {
			err = fmt.Errorf("p2p: lane %d closed: %w", s.lane, protocol.ErrP2PUnavailable)
		}
		return protocol.ChunkData{}, err
	}
	s.pending = append(s.pending, lr)
	// At most lanePipelineDepth callers hold a lane slot and sendCh has the
	// same capacity, so this send cannot block.
	select {
	case s.sendCh <- lr:
	default:
		s.pending = s.pending[:len(s.pending)-1]
		s.mu.Unlock()
		return protocol.ChunkData{}, fmt.Errorf("p2p: lane %d: pipeline full: %w", s.lane, protocol.ErrP2PUnavailable)
	}
	s.cond.Broadcast()
	s.mu.Unlock()

	stopCancel := context.AfterFunc(ctx, func() { s.fail(ctx.Err()) })
	defer stopCancel()

	select {
	case res := <-lr.resp:
		return res.resp, res.err
	case <-s.done:
		select {
		case res := <-lr.resp:
			return res.resp, res.err
		default:
		}
		return protocol.ChunkData{}, s.failure()
	}
}

type readDeadliner interface {
	SetReadDeadline(time.Time) error
}

type writeDeadliner interface {
	SetWriteDeadline(time.Time) error
}

// setReadDeadline applies timeout to conn's read side and returns a function
// that clears it. It is a no-op when the PeerConn implementation does not
// expose deadlines.
func setReadDeadline(conn protocol.PeerConn, timeout time.Duration) func() {
	d, ok := conn.(readDeadliner)
	if !ok {
		return func() {}
	}
	_ = d.SetReadDeadline(time.Now().Add(timeout))
	return func() { _ = d.SetReadDeadline(time.Time{}) }
}

func setWriteDeadline(conn protocol.PeerConn, timeout time.Duration) func() {
	d, ok := conn.(writeDeadliner)
	if !ok {
		return func() {}
	}
	_ = d.SetWriteDeadline(time.Now().Add(timeout))
	return func() { _ = d.SetWriteDeadline(time.Time{}) }
}

// NewNode creates a Node. Call Create or Join to start it.
func NewNode(cfg Config) *Node {
	// A nil Signaler means relay mode: the control plane and PAKE handshake
	// travel over the croc relay (cfg.RelayAddr) via tcp.ConnectToTCPServer, so
	// peers on separate machines can form a room. An explicit Signaler keeps the
	// in-process LocalNetwork used by tests.
	relayMode := cfg.Signaler == nil
	var mgr *room.Manager
	if cfg.Signaler != nil {
		mgr = room.NewWithSignaler(cfg.Signaler)
	} else {
		mgr = room.NewWithRelayDialer(cfg.RelayAddr, room.NewCrocRelayDialer())
	}
	if cfg.HeartbeatInterval > 0 || cfg.PeerTimeout > 0 {
		mgr.SetLiveness(cfg.HeartbeatInterval, cfg.PeerTimeout)
	}

	chunks := chunker.New()
	// Each Node gets its own part directory. In production every peer is a
	// separate process with its own temp dir, but in-process E2E runs several
	// Nodes at once; the .part path is derived only from the file ID, so a
	// shared default directory would make two downloaders truncate/write the
	// same file and corrupt each other's chunks.
	partDir, _ := os.MkdirTemp("", "croc-p2p-parts-")
	if partDir != "" {
		chunks.SetPartDir(partDir)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Node{
		relayAddr:  cfg.RelayAddr,
		listenAddr: cfg.ListenAddr,
		relayMode:  relayMode,
		partDir:    partDir,
		addrs:      cfg.Addrs,
		room:       mgr,
		chunks:     chunks,
		ctx:        ctx,
		cancel:     cancel,
		files:      make(map[string]protocol.FileMeta),
		holders:    make(map[string]map[string]bool),
		fetched:    make(map[string]int),
		served:     make(map[string]int),
		peerConns:  make(map[string]*peerChunkPool),
		haveCh:     make(chan string, 64),
	}
}

// Create creates a room and becomes its first coordinator.
func (n *Node) Create(ctx context.Context, roomID, secret string) (protocol.PeerInfo, error) {
	logging.Infof("p2p: create room=%q relay=%q", roomID, n.relayAddr)
	if err := n.prepareTransport(ctx, roomID); err != nil {
		logging.Errorf("p2p: create room=%q prepare transport failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	peer, err := n.room.CreateRoom(ctx, roomID, secret)
	if err != nil {
		logging.Errorf("p2p: create room=%q failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	n.roomID, n.selfID = roomID, peer.ID
	if err := n.attachPlane(peer); err != nil {
		logging.Errorf("p2p: create room=%q attach data plane failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	logging.Infof("p2p: room=%q created, self=%s name=%q fingerprint=%s", roomID, peer.ID, peer.Name, n.SecurityFingerprint())
	return peer, nil
}

// Join joins an existing room via the PAKE handshake.
func (n *Node) Join(ctx context.Context, roomID, secret string) (protocol.PeerInfo, []protocol.PeerInfo, error) {
	logging.Infof("p2p: join room=%q relay=%q", roomID, n.relayAddr)
	if err := n.prepareTransport(ctx, roomID); err != nil {
		logging.Errorf("p2p: join room=%q prepare transport failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
	peer, roster, err := n.room.JoinRoom(ctx, roomID, secret)
	if err != nil {
		logging.Errorf("p2p: join room=%q failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
	n.roomID, n.selfID = roomID, peer.ID
	if err := n.attachPlane(peer); err != nil {
		logging.Errorf("p2p: join room=%q attach data plane failed: %v", roomID, err)
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
	logging.Infof("p2p: room=%q joined, self=%s name=%q peers=%d fingerprint=%s",
		roomID, peer.ID, peer.Name, len(roster), n.SecurityFingerprint())
	return peer, roster, nil
}

// prepareTransport binds the QUIC listener and records this peer's real LAN and
// public (STUN) addresses on the room manager, so they are included in the
// JOIN/PEER_LIST envelopes before any peer tries to reach us. It runs before
// CreateRoom/JoinRoom because the coordinator needs our addresses while it
// answers the JOIN.
func (n *Node) prepareTransport(ctx context.Context, roomID string) error {
	tr := transport.New()
	tr.RelayAddr = n.relayAddr
	tr.RoomID = roomID
	if n.listenAddr != "" {
		tr.ListenAddr = n.listenAddr
	}

	public := ""
	nat := protocol.NATLAN
	if n.relayMode {
		// Discover the STUN public mapping on the shared UDP socket BEFORE QUIC
		// claims it. Otherwise STUN samples a throw-away socket and we advertise
		// a port QUIC never listens on, which breaks hole punching.
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		addr, typ, err := tr.PublicAddr(pctx)
		cancel()
		if err == nil && addr != nil {
			public = addr.String()
			nat = typ
		}
	}

	// Bind the same shared UDP socket to the QUIC listener, so the advertised
	// local/public port is exactly the one QUIC will listen on.
	if err := tr.Listen(); err != nil {
		return fmt.Errorf("p2p: start data plane listener: %w", err)
	}
	n.transport = tr

	local := ""
	if addr := tr.LocalAddr(); addr != nil {
		local = addr.String()
	}
	if n.relayMode && local == "" && public == "" {
		nat = protocol.NATUnknown
	}
	logging.Infof("p2p: transport ready local=%q public=%q nat=%s relay=%q", local, public, nat, n.relayAddr)
	n.room.SetSelfAddress(local, public, nat)

	// Subscribe control and file handlers before CreateRoom/JoinRoom so late-joiner
	// sync messages (FILE_ANNOUNCE / BITFIELD_UPDATE) arriving immediately after
	// PEER_LIST are never missed.
	if n.unsubscribe == nil {
		n.unsubscribe = n.room.Subscribe(n.onControl)
	}
	if n.unsubscribeFiles == nil {
		n.unsubscribeFiles = n.room.SubscribeFiles(func(meta protocol.FileMeta) {
			n.storeFile(meta)
			if meta.OwnerID != "" {
				n.markHolder(meta.ID, meta.OwnerID)
			}
			_ = n.chunks.RegisterFile(meta)
		})
	}
	return nil
}

// attachPlane brings up the encrypted data plane and subscribes to swarm events
// once the room (and its room key) exists.
func (n *Node) attachPlane(peer protocol.PeerInfo) error {
	provider := n.room.SecurityProvider()
	if provider == nil {
		return fmt.Errorf("p2p: room has no security provider: %w", protocol.ErrUnauthorized)
	}

	tr := n.transport
	if tr == nil {
		return fmt.Errorf("p2p: transport not prepared: %w", protocol.ErrP2PUnavailable)
	}
	tr.SelfID = peer.ID
	tr.Security = provider
	tr.SelfInfo = peer
	tr.SendControl = func(ctx context.Context, peerID string, msg protocol.ControlMessage) error {
		return n.room.SendControl(ctx, peerID, msg)
	}
	if addr := tr.LocalAddr(); addr != nil {
		n.addrs.Set(peer.ID, addr.String())
	}
	logging.Infof("p2p: %s: data plane attached (addr=%v, security=%s)", peer.ID, tr.LocalAddr(), provider.Fingerprint())

	n.chunks.SetIdentity(n.roomID, peer.ID)
	n.chunks.SetFetcher(n.fetchChunk)
	n.chunks.SetOnHave(n.onHave)
	n.startHavePublisher()
	if n.unsubscribe == nil {
		n.unsubscribe = n.room.Subscribe(n.onControl)
	}
	if n.unsubscribeFiles == nil {
		n.unsubscribeFiles = n.room.SubscribeFiles(func(meta protocol.FileMeta) {
			n.storeFile(meta)
			if meta.OwnerID != "" {
				n.markHolder(meta.ID, meta.OwnerID)
			}
			_ = n.chunks.RegisterFile(meta)
		})
	}
	// SubscribePeers surfaces membership transitions (joined/left/offline) and
	// triggers late-joiner sync so newcomers receive existing files and bitfields.
	n.unsubscribePeers = n.room.SubscribePeers(func(ev room.PeerEvent) {
		logging.Infof("p2p: %s: peer event %s id=%s status=%s", n.selfID, ev.Type, ev.Peer.ID, ev.Peer.Status)
		if ev.Type == room.PeerEventJoined && ev.Peer.ID != "" && ev.Peer.ID != n.selfID {
			n.wg.Add(1)
			go func(peerID string) {
				defer n.wg.Done()
				n.syncFilesToPeer(peerID)
			}(ev.Peer.ID)
		}
	})

	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.acceptLoop()
	}()
	return nil
}

// onControl records swarm metadata from the control plane and forwards
// data-plane coordination signals to the transport.
func (n *Node) onControl(msg protocol.ControlMessage) {
	switch msg.Type {
	case protocol.MsgFileAnnounce:
		if msg.File == nil {
			return
		}
		// The catalog itself is filled by the SubscribeFiles handler; here we
		// only attribute the holder to the peer that announced it.
		n.markHolder(msg.File.ID, msg.SenderID)
	case protocol.MsgBitfieldUpdate:
		if msg.Bitfield == nil {
			return
		}
		n.markHolder(msg.Bitfield.FileID, msg.Bitfield.PeerID)
		_ = n.chunks.SetPeerBitfield(msg.Bitfield.FileID, msg.Bitfield.PeerID, msg.Bitfield.Bitfield)
	case protocol.MsgPunchSyn, protocol.MsgRelayDataReady:
		logging.Infof("p2p: %s: control signal %s from %s", n.selfID, msg.Type, msg.SenderID)
		if n.transport != nil {
			n.transport.HandleControl(msg)
		}
	}
}

const (
	// haveDebounceInterval and haveDebounceBatch bound how often onHave turns
	// into a full BITFIELD_UPDATE: at most every ~250ms, or as soon as 8
	// chunks have accumulated.
	haveDebounceInterval = 250 * time.Millisecond
	haveDebounceBatch    = 8
)

// onHave merely enqueues a hint that fileID gained a chunk; it never blocks the
// download worker. The background publisher coalesces hints and sends one full
// bitfield update per interval/batch instead of one per 512 KiB chunk.
func (n *Node) onHave(fileID string, _ uint32) {
	if fileID == "" {
		return
	}
	select {
	case n.haveCh <- fileID:
	default:
		// Queue busy: drop the hint. The next coalesced flush re-reads the
		// full bitfield, so nothing is lost.
	}
}

func (n *Node) startHavePublisher() {
	n.haveOnce.Do(func() {
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.havePublishLoop()
		}()
	})
}

func (n *Node) havePublishLoop() {
	var (
		timer   *time.Timer
		timerC  <-chan time.Time
		pending = make(map[string]struct{})
		count   int
	)
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerC = nil
		}
	}
	flush := func() {
		stopTimer()
		if len(pending) == 0 {
			count = 0
			return
		}
		for fileID := range pending {
			bits, err := n.chunks.Bitfield(fileID)
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
			if err := n.room.PublishBitfield(ctx, protocol.BitfieldUpdate{
				FileID:   fileID,
				PeerID:   n.selfID,
				Bitfield: bits,
			}); err != nil {
				logging.Warnf("p2p: %s: publish bitfield for %s failed: %v", n.selfID, fileID, err)
			}
			cancel()
		}
		pending = make(map[string]struct{})
		count = 0
	}
	for {
		select {
		case <-n.ctx.Done():
			stopTimer()
			return
		case fileID := <-n.haveCh:
			pending[fileID] = struct{}{}
			count++
			if count >= haveDebounceBatch {
				flush()
				continue
			}
			if timerC == nil {
				timer = time.NewTimer(haveDebounceInterval)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			flush()
		}
	}
}

// syncFilesToPeer sends FILE_ANNOUNCE and BITFIELD_UPDATE for every file this
// node currently holds chunks of directly to peerID over the encrypted pair
// channel, so late joiners discover existing files and all current seeders.
func (n *Node) syncFilesToPeer(peerID string) {
	files := n.Files()
	if len(files) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
	defer cancel()

	for _, meta := range files {
		if ctx.Err() != nil {
			return
		}
		bits, err := n.chunks.Bitfield(meta.ID)
		if err != nil {
			continue
		}
		if !n.chunks.HasAnyChunk(meta.ID) && meta.OwnerID != n.selfID {
			continue
		}

		cloned := meta
		if len(meta.ChunkHashes) > 0 {
			cloned.ChunkHashes = append([]byte(nil), meta.ChunkHashes...)
		}
		if len(meta.Bitfield) > 0 {
			cloned.Bitfield = append([]byte(nil), meta.Bitfield...)
		}

		announce := protocol.NewControlMessage(protocol.MsgFileAnnounce, n.roomID, n.selfID)
		announce.File = &cloned
		if err := n.room.SendControl(ctx, peerID, *announce); err != nil {
			logging.Warnf("p2p: %s: sync FILE_ANNOUNCE (%s) to %s failed: %v", n.selfID, meta.ID, peerID, err)
		}

		bfMsg := protocol.NewControlMessage(protocol.MsgBitfieldUpdate, n.roomID, n.selfID)
		bfMsg.Bitfield = &protocol.BitfieldUpdate{
			FileID:   meta.ID,
			PeerID:   n.selfID,
			Bitfield: bits,
		}
		if err := n.room.SendControl(ctx, peerID, *bfMsg); err != nil {
			logging.Warnf("p2p: %s: sync BITFIELD_UPDATE (%s) to %s failed: %v", n.selfID, meta.ID, peerID, err)
		}
	}
}

// Share hashes a local file, announces it to the swarm and advertises its full
// bitfield so peers can start downloading immediately.
func (n *Node) Share(ctx context.Context, path string) (protocol.FileMeta, error) {
	meta, err := n.chunks.PrepareFile(path)
	if err != nil {
		return protocol.FileMeta{}, err
	}
	n.storeFile(meta)
	n.markHolder(meta.ID, n.selfID)

	if err := n.room.AnnounceFile(ctx, meta); err != nil {
		return meta, err
	}
	if bits, err := n.chunks.Bitfield(meta.ID); err == nil {
		_ = n.room.PublishBitfield(ctx, protocol.BitfieldUpdate{
			FileID:   meta.ID,
			PeerID:   n.selfID,
			Bitfield: bits,
		})
	}
	return meta, nil
}

// Download fetches an announced file from the swarm and writes it to outputPath.
func (n *Node) Download(ctx context.Context, ref, outputPath string) (protocol.FileMeta, error) {
	meta, ok := n.findFile(ref)
	if !ok {
		return protocol.FileMeta{}, fmt.Errorf("p2p: file %q not announced in this room: %w", ref, protocol.ErrFileNotFound)
	}
	sources := n.sourcesFor(meta.ID)
	if err := n.chunks.Download(ctx, meta, sources); err != nil {
		return meta, err
	}
	if err := n.chunks.AssembleFile(meta.ID, outputPath); err != nil {
		return meta, err
	}
	return meta, nil
}

// sourcesFor returns the peers known to hold fileID. If no bitfield/announce has
// named a holder yet, it falls back to every online peer.
func (n *Node) sourcesFor(fileID string) []protocol.PeerInfo {
	n.mu.RLock()
	holders := make(map[string]bool, len(n.holders[fileID]))
	for id := range n.holders[fileID] {
		holders[id] = true
	}
	n.mu.RUnlock()

	var out []protocol.PeerInfo
	for _, peer := range n.room.Peers() {
		if peer.ID == n.selfID || peer.Status == protocol.PeerOffline {
			continue
		}
		if len(holders) > 0 && !holders[peer.ID] {
			continue
		}
		out = append(out, peer)
	}
	if len(out) == 0 {
		for _, peer := range n.room.Peers() {
			if peer.ID == n.selfID || peer.Status == protocol.PeerOffline {
				continue
			}
			out = append(out, peer)
		}
	}
	return out
}

// storeFile records an announced file.
func (n *Node) storeFile(meta protocol.FileMeta) {
	if meta.ID == "" {
		return
	}
	n.mu.Lock()
	n.files[meta.ID] = meta
	n.mu.Unlock()
}

// markHolder records that peerID has fileID.
func (n *Node) markHolder(fileID, peerID string) {
	if fileID == "" || peerID == "" {
		return
	}
	n.mu.Lock()
	if n.holders[fileID] == nil {
		n.holders[fileID] = make(map[string]bool)
	}
	n.holders[fileID][peerID] = true
	n.mu.Unlock()
}

// findFile resolves a file by ID or by name.
func (n *Node) findFile(ref string) (protocol.FileMeta, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if meta, ok := n.files[ref]; ok {
		return meta, true
	}
	for _, meta := range n.files {
		if meta.Name == ref {
			return meta, true
		}
	}
	return protocol.FileMeta{}, false
}

// Files returns the announced files, sorted by name.
func (n *Node) Files() []protocol.FileMeta {
	n.mu.RLock()
	out := make([]protocol.FileMeta, 0, len(n.files))
	for _, meta := range n.files {
		out = append(out, meta)
	}
	n.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// Holders returns the peer IDs believed to hold fileID (announced or with a
// bitfield). Tests and the CLI use it to reason about swarm membership.
func (n *Node) Holders(fileID string) []string {
	n.mu.RLock()
	out := make([]string, 0, len(n.holders[fileID]))
	for id := range n.holders[fileID] {
		out = append(out, id)
	}
	n.mu.RUnlock()
	sort.Strings(out)
	return out
}

// Leave announces a graceful departure from the room.
func (n *Node) Leave(ctx context.Context) error { return n.room.LeaveRoom(ctx) }

// Peers returns the current room roster.
func (n *Node) Peers() []protocol.PeerInfo { return n.room.Peers() }

// Coordinator returns the current coordinator.
func (n *Node) Coordinator() (protocol.PeerInfo, bool) { return n.room.Coordinator() }

// SecurityFingerprint returns the room-key fingerprint, or "".
func (n *Node) SecurityFingerprint() string {
	if provider := n.room.SecurityProvider(); provider != nil {
		return provider.Fingerprint()
	}
	return ""
}

// SelfID returns this node's peer ID.
func (n *Node) SelfID() string { return n.selfID }

// LocalAddr returns the data-plane listen address.
func (n *Node) LocalAddr() string {
	if n.transport == nil {
		return ""
	}
	if addr := n.transport.LocalAddr(); addr != nil {
		return addr.String()
	}
	return ""
}

// FetchStats returns how many chunks this node pulled from each source.
func (n *Node) FetchStats() map[string]int { return n.copyStats(n.fetched) }

// ServedStats returns how many chunks this node served to each requester.
func (n *Node) ServedStats() map[string]int { return n.copyStats(n.served) }

func (n *Node) copyStats(src map[string]int) map[string]int {
	n.fetchMu.Lock()
	defer n.fetchMu.Unlock()
	out := make(map[string]int, len(src))
	for id, count := range src {
		out[id] = count
	}
	return out
}

func (n *Node) countFetch(peerID string) {
	n.fetchMu.Lock()
	n.fetched[peerID]++
	n.fetchMu.Unlock()
}

func (n *Node) countServe(peerID string) {
	n.fetchMu.Lock()
	n.served[peerID]++
	n.fetchMu.Unlock()
}

// ---------------------------------------------------------------------------
// Encrypted chunk transfer
// ---------------------------------------------------------------------------

// fetchChunk implements chunker.FetchFunc over an encrypted PeerConn lane. The
// lane pipelines up to lanePipelineDepth requests so the network stays busy
// instead of going quiet between 512 KiB chunks. A lane that died (for example
// because the seeder closed an idle connection) is redialed once transparently.
func (n *Node) fetchChunk(ctx context.Context, source protocol.PeerInfo, req protocol.ChunkRequest) (protocol.ChunkData, error) {
	if req.RoomID == "" {
		req.RoomID = n.roomID
	}
	if req.RequesterID == "" {
		req.RequesterID = n.selfID
	}

	requestCtx, cancel := context.WithCancel(ctx)
	stopNodeCancel := context.AfterFunc(n.ctx, cancel)
	defer func() {
		stopNodeCancel()
		cancel()
	}()

	for attempt := 0; ; attempt++ {
		entry, release, err := n.acquirePeerChunkConn(requestCtx, source)
		if err != nil {
			return protocol.ChunkData{}, err
		}

		entry.mu.Lock()
		sess := entry.session
		entry.mu.Unlock()
		if sess == nil {
			release()
			return protocol.ChunkData{}, fmt.Errorf("p2p: lane %d to %s is not started: %w", entry.lane, source.ID, protocol.ErrP2PUnavailable)
		}

		logging.Infof("p2p: %s: chunk %s#%d requesting from %s (lane=%d relayed=%v addr=%v)",
			n.selfID, req.FileID, req.Index, source.ID, entry.lane, sess.conn.Relayed(), sess.conn.Addr())

		resp, err := sess.roundTrip(requestCtx, req)
		release()
		if err == nil {
			n.countFetch(source.ID)
			logging.Infof("p2p: %s: chunk %s#%d received from %s (%d bytes)", n.selfID, req.FileID, req.Index, source.ID, len(resp.Data))
			return resp, nil
		}
		if !sess.isDead() {
			// A valid protocol-level error (e.g. chunk unavailable): keep the
			// lane, the wire stream is still healthy.
			return protocol.ChunkData{}, err
		}
		n.dropLaneSession(entry, sess)
		if attempt == 0 && requestCtx.Err() == nil {
			// The lane broke (often an idle-closed seeder stream): redial once
			// so a healthy peer is never penalised for a dead connection.
			continue
		}
		return protocol.ChunkData{}, err
	}
}

func (n *Node) poolFor(peerID string) *peerChunkPool {
	n.peerConnMu.Lock()
	defer n.peerConnMu.Unlock()
	if n.peerConns == nil {
		n.peerConns = make(map[string]*peerChunkPool)
	}
	pool := n.peerConns[peerID]
	if pool == nil {
		pool = &peerChunkPool{}
		for i := range pool.lanes {
			pool.lanes[i] = &peerChunkConn{lane: i, slots: make(chan struct{}, lanePipelineDepth)}
		}
		n.peerConns[peerID] = pool
	}
	return pool
}

// acquirePeerChunkConn picks a lane with a free pipeline slot and ensures its
// session is running.
func (n *Node) acquirePeerChunkConn(ctx context.Context, source protocol.PeerInfo) (*peerChunkConn, func(), error) {
	if n.transport == nil {
		return nil, nil, fmt.Errorf("p2p: data transport is not running: %w", protocol.ErrP2PUnavailable)
	}
	if source.ID == "" {
		return nil, nil, fmt.Errorf("p2p: empty source peer id: %w", protocol.ErrInvalidMessage)
	}

	pool := n.poolFor(source.ID)
	start := int(n.laneSeq.Add(1) % uint64(protocol.StreamsPerPeer))

	// Prefer a lane with a free pipeline slot without blocking so several
	// chunks to the same peer can proceed concurrently on each lane.
	var entry *peerChunkConn
	for i := 0; i < protocol.StreamsPerPeer; i++ {
		cand := pool.lanes[(start+i)%protocol.StreamsPerPeer]
		select {
		case cand.slots <- struct{}{}:
			entry = cand
		default:
		}
		if entry != nil {
			break
		}
	}

	if entry == nil {
		// Every lane is at pipeline depth: wait for a slot on the next
		// rotating lane.
		entry = pool.lanes[start]
		select {
		case entry.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}

	release := func() { <-entry.slots }
	if err := n.ensureLane(ctx, entry, source); err != nil {
		release()
		return nil, nil, err
	}
	return entry, release, nil
}

// ensureLane dials a lane's connection on first use (or after its previous
// session died). Concurrent callers on the same lane wait for one dial.
func (n *Node) ensureLane(ctx context.Context, entry *peerChunkConn, source protocol.PeerInfo) error {
	entry.mu.Lock()
	if s := entry.session; s != nil && !s.isDead() {
		entry.mu.Unlock()
		return nil
	}
	entry.mu.Unlock()

	entry.dialMu.Lock()
	defer entry.dialMu.Unlock()

	entry.mu.Lock()
	if s := entry.session; s != nil && !s.isDead() {
		entry.mu.Unlock()
		return nil
	}
	entry.session = nil
	entry.mu.Unlock()

	conn, err := n.dialLane(ctx, source, entry.lane)
	if err != nil {
		return err
	}
	sess := newLaneSession(entry.lane, conn)
	sess.start()

	entry.mu.Lock()
	entry.session = sess
	entry.mu.Unlock()
	logging.Infof("p2p: %s: opened reusable chunk lane %d to %s (relayed=%v addr=%v)",
		n.selfID, entry.lane, source.ID, conn.Relayed(), conn.Addr())
	return nil
}

// dialLane opens a fresh encrypted PeerConn for the lane.
func (n *Node) dialLane(ctx context.Context, source protocol.PeerInfo, lane int) (protocol.PeerConn, error) {
	peer := source
	if peer.LocalAddr == "" {
		peer.LocalAddr = n.addrs.Get(source.ID)
	}
	if peer.LocalAddr == "" {
		return nil, fmt.Errorf("p2p: no data-plane address for %s: %w", source.ID, protocol.ErrP2PUnavailable)
	}
	conn, err := n.transport.GetPeerConnLane(ctx, peer, lane)
	if err != nil {
		logging.Errorf("p2p: %s: GetPeerConnLane(%s, lane=%d) failed: %v", n.selfID, source.ID, lane, err)
		return nil, err
	}
	return conn, nil
}

func (n *Node) dropLaneSession(entry *peerChunkConn, sess *laneSession) {
	sess.fail(fmt.Errorf("p2p: lane %d: session dropped after error", entry.lane))
	entry.mu.Lock()
	if entry.session == sess {
		entry.session = nil
	}
	entry.mu.Unlock()
}

// acceptLoop serves inbound encrypted PeerConns. A single aborted transfer (a
// client that disconnects during the QUIC/TLS/hello handshake) must not take
// the seeder offline for everyone, so per-connection errors are tolerated until
// the node itself is shutting down.
func (n *Node) acceptLoop() {
	for {
		conn, err := n.transport.AcceptPeerConn(n.ctx)
		if err != nil {
			if n.ctx.Err() != nil {
				return
			}
			select {
			case <-n.ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			n.serveChunk(n.ctx, conn)
		}()
	}
}

// chunkReadPool reuses the 512 KiB read buffer used by serveChunk so a long
// transfer does not allocate a fresh chunk buffer for every request.
var chunkReadPool = sync.Pool{
	New: func() any {
		buf := make([]byte, protocol.ChunkSize)
		return &buf
	},
}

// serveItem is one decoded inbound request (or a framing error to report back)
// queued from serveChunk's reader goroutine to its writer loop.
type serveItem struct {
	req    protocol.ChunkRequest
	errMsg string
}

// serveChunk processes chunk requests until the peer closes the persistent
// connection. A reader goroutine decodes framed requests continuously while the
// main loop answers them in order, so a pipelined client keeps the lane busy.
func (n *Node) serveChunk(ctx context.Context, conn protocol.PeerConn) {
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopClose()

	reader := bufio.NewReaderSize(conn, chunker.WireBufferSize)
	writer := bufio.NewWriterSize(conn, chunker.WireBufferSize)

	items := make(chan serveItem, 8)
	readDone := make(chan struct{})
	stop := make(chan struct{})

	go func() {
		defer close(readDone)
		defer close(items)
		for {
			readStop := setReadDeadline(conn, chunker.WireTimeout)
			msgType, payload, err := chunker.ReadChunkMessage(reader)
			readStop()
			if err != nil {
				if err != io.EOF && err != io.ErrUnexpectedEOF {
					logging.Warnf("p2p: %s: reading chunk request from %s (relayed=%v) failed: %v",
						n.selfID, conn.PeerID(), conn.Relayed(), err)
				}
				return
			}
			var item serveItem
			if msgType != chunker.WireTypeRequest {
				logging.Warnf("p2p: %s: unexpected wire message type %d from %s", n.selfID, msgType, conn.PeerID())
				item.errMsg = "unexpected message type; expected chunk request"
			} else if err := json.Unmarshal(payload, &item.req); err != nil {
				logging.Warnf("p2p: %s: decoding chunk request from %s failed: %v", n.selfID, conn.PeerID(), err)
				item.errMsg = fmt.Sprintf("malformed request: %v", err)
			}
			select {
			case items <- item:
			case <-stop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()

	defer func() {
		close(stop)
		_ = conn.Close()
		<-readDone
	}()

	for item := range items {
		if item.errMsg != "" {
			if !n.writeServeError(conn, writer, item.errMsg) {
				return
			}
			continue
		}
		req := item.req
		n.countServe(conn.PeerID())
		logging.Infof("p2p: %s: serve chunk %s#%d to %s (relayed=%v)",
			n.selfID, req.FileID, req.Index, conn.PeerID(), conn.Relayed())

		bufPtr := chunkReadPool.Get().(*[]byte)
		data, err := n.chunks.ReadChunkInto(req.FileID, req.Index, *bufPtr)
		if err != nil {
			chunkReadPool.Put(bufPtr)
			logging.Warnf("p2p: %s: ReadChunk %s#%d for %s failed: %v", n.selfID, req.FileID, req.Index, conn.PeerID(), err)
			if !n.writeServeError(conn, writer, err.Error()) {
				return
			}
			continue
		}
		sum := sha256.Sum256(data)
		resp := protocol.ChunkData{
			RoomID:   req.RoomID,
			FileID:   req.FileID,
			Index:    req.Index,
			Data:     data,
			SHA256:   hex.EncodeToString(sum[:]),
			SenderID: n.selfID,
		}
		ok := n.writeServeData(conn, writer, resp)
		chunkReadPool.Put(bufPtr)
		if !ok {
			return
		}
		logging.Infof("p2p: %s: served chunk %s#%d to %s (%d bytes)",
			n.selfID, req.FileID, req.Index, conn.PeerID(), len(data))
	}
}

// writeServeData sends one ChunkData frame with a bounded write deadline.
func (n *Node) writeServeData(conn protocol.PeerConn, writer *bufio.Writer, resp protocol.ChunkData) bool {
	stop := setWriteDeadline(conn, chunker.WireTimeout)
	err := chunker.WriteChunkData(writer, resp)
	if err == nil {
		err = writer.Flush()
	}
	stop()
	if err != nil {
		logging.Errorf("p2p: %s: write chunk data %s#%d to %s failed: %v",
			n.selfID, resp.FileID, resp.Index, conn.PeerID(), err)
		return false
	}
	return true
}

// writeServeError sends one WireTypeError frame with a bounded write deadline.
func (n *Node) writeServeError(conn protocol.PeerConn, writer *bufio.Writer, msg string) bool {
	stop := setWriteDeadline(conn, chunker.WireTimeout)
	err := chunker.WriteChunkError(writer, msg)
	if err == nil {
		err = writer.Flush()
	}
	stop()
	if err != nil {
		logging.Errorf("p2p: %s: write chunk error to %s failed: %v", n.selfID, conn.PeerID(), err)
		return false
	}
	return true
}

// Close tears the node down. It is safe to call twice.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		if n.unsubscribe != nil {
			n.unsubscribe()
		}
		if n.unsubscribeFiles != nil {
			n.unsubscribeFiles()
		}
		if n.unsubscribePeers != nil {
			n.unsubscribePeers()
		}
		if n.transport != nil {
			_ = n.transport.Close()
		}
		n.wg.Wait()
		n.closePeerChunkConns()
		if err := n.chunks.Close(); err != nil {
			n.closeErr = err
		}
		if n.partDir != "" {
			_ = os.RemoveAll(n.partDir)
		}
		if err := n.room.Close(); err != nil && n.closeErr == nil {
			n.closeErr = err
		}
	})
	return n.closeErr
}

func (n *Node) closePeerChunkConns() {
	n.peerConnMu.Lock()
	entries := make([]*peerChunkConn, 0, len(n.peerConns)*protocol.StreamsPerPeer)
	for _, pool := range n.peerConns {
		for _, entry := range pool.lanes {
			if entry != nil {
				entries = append(entries, entry)
			}
		}
	}
	n.peerConns = make(map[string]*peerChunkPool)
	n.peerConnMu.Unlock()

	for _, entry := range entries {
		entry.mu.Lock()
		sess := entry.session
		entry.session = nil
		entry.mu.Unlock()
		if sess != nil {
			sess.fail(fmt.Errorf("p2p: node closed"))
		}
	}
}
