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
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/chunker"
	"github.com/huykhanh1602/croc-p2p/internal/room"
	"github.com/huykhanh1602/croc-p2p/internal/transport"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const (
	// maxChunkFrame bounds one framed chunk message (64 MiB).
	maxChunkFrame = 64 << 20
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

	unsubscribe func()

	closeOnce sync.Once
	closeErr  error

	mu      sync.RWMutex
	files   map[string]protocol.FileMeta
	holders map[string]map[string]bool // fileID -> peerID -> true

	fetchMu sync.Mutex
	fetched map[string]int // source peer -> chunks fetched from it
	served  map[string]int // requester peer -> chunks served to it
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
		mgr = room.NewWithRelayDialer(cfg.RelayAddr, transport.NewCrocRelayDialer())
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
	}
}

// Create creates a room and becomes its first coordinator.
func (n *Node) Create(ctx context.Context, roomID, secret string) (protocol.PeerInfo, error) {
	if err := n.prepareTransport(ctx, roomID); err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	peer, err := n.room.CreateRoom(ctx, roomID, secret)
	if err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	n.roomID, n.selfID = roomID, peer.ID
	if err := n.attachPlane(peer); err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, err
	}
	return peer, nil
}

// Join joins an existing room via the PAKE handshake.
func (n *Node) Join(ctx context.Context, roomID, secret string) (protocol.PeerInfo, []protocol.PeerInfo, error) {
	if err := n.prepareTransport(ctx, roomID); err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
	peer, roster, err := n.room.JoinRoom(ctx, roomID, secret)
	if err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
	n.roomID, n.selfID = roomID, peer.ID
	if err := n.attachPlane(peer); err != nil {
		_ = n.room.Close()
		return protocol.PeerInfo{}, nil, err
	}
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
	if err := tr.Listen(); err != nil {
		return fmt.Errorf("p2p: start data plane listener: %w", err)
	}
	n.transport = tr

	local := ""
	if addr := tr.LocalAddr(); addr != nil {
		local = addr.String()
	}

	public := ""
	nat := protocol.NATLAN
	if n.relayMode {
		// Real multi-machine deployment: discover the STUN public mapping so
		// peers can hole-punch directly, and record the detected NAT strategy.
		pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		addr, typ, err := tr.PublicAddr(pctx)
		cancel()
		if err == nil && addr != nil {
			public = addr.String()
			nat = typ
		} else if local == "" {
			nat = protocol.NATUnknown
		}
	}
	n.room.SetSelfAddress(local, public, nat)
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
	if addr := tr.LocalAddr(); addr != nil {
		n.addrs.Set(peer.ID, addr.String())
	}

	n.chunks.SetIdentity(n.roomID, peer.ID)
	n.chunks.SetFetcher(n.fetchChunk)
	n.chunks.SetOnHave(n.onHave)
	n.unsubscribe = n.room.Subscribe(n.onControl)

	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		n.acceptLoop()
	}()
	return nil
}

// onControl records swarm metadata from the control plane.
func (n *Node) onControl(msg protocol.ControlMessage) {
	switch msg.Type {
	case protocol.MsgFileAnnounce:
		if msg.File == nil {
			return
		}
		n.storeFile(*msg.File)
		n.markHolder(msg.File.ID, msg.SenderID)
	case protocol.MsgBitfieldUpdate:
		if msg.Bitfield == nil {
			return
		}
		n.markHolder(msg.Bitfield.FileID, msg.Bitfield.PeerID)
		_ = n.chunks.SetPeerBitfield(msg.Bitfield.FileID, msg.Bitfield.PeerID, msg.Bitfield.Bitfield)
	}
}

// onHave advertises newly downloaded chunks so other peers can fetch from us
// while our own download is still running (multi-source swarm).
func (n *Node) onHave(fileID string, _ uint32) {
	bits, err := n.chunks.Bitfield(fileID)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
	defer cancel()
	_ = n.room.PublishBitfield(ctx, protocol.BitfieldUpdate{
		FileID:   fileID,
		PeerID:   n.selfID,
		Bitfield: bits,
	})
}

// Share hashes a local file, announces it to the swarm and advertises its full
// bitfield so peers can start downloading immediately.
func (n *Node) Share(ctx context.Context, path string) (protocol.FileMeta, error) {
	meta, err := n.chunks.PrepareFile(path)
	if err != nil {
		return protocol.FileMeta{}, err
	}
	n.storeFile(meta)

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

// chunkRequest asks a peer for one chunk.
type chunkRequest struct {
	FileID      string `json:"file_id"`
	Index       uint32 `json:"index"`
	RequesterID string `json:"requester_id,omitempty"`
}

// chunkResponse carries one chunk or an error string.
type chunkResponse struct {
	Data   []byte `json:"data,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
	Error  string `json:"error,omitempty"`
}

// fetchChunk implements chunker.FetchFunc over an encrypted PeerConn.
func (n *Node) fetchChunk(ctx context.Context, source protocol.PeerInfo, req protocol.ChunkRequest) (protocol.ChunkData, error) {
	peer := source
	if peer.LocalAddr == "" {
		peer.LocalAddr = n.addrs.Get(source.ID)
	}
	if peer.LocalAddr == "" {
		return protocol.ChunkData{}, fmt.Errorf("p2p: no data-plane address for %s: %w", source.ID, protocol.ErrP2PUnavailable)
	}

	conn, err := n.transport.GetPeerConn(ctx, peer)
	if err != nil {
		return protocol.ChunkData{}, err
	}
	defer conn.Close()

	if err := writeFrame(conn, chunkRequest{FileID: req.FileID, Index: req.Index, RequesterID: req.RequesterID}); err != nil {
		return protocol.ChunkData{}, fmt.Errorf("p2p: send chunk request to %s: %w", source.ID, err)
	}

	var resp chunkResponse
	if err := readFrame(conn, &resp); err != nil {
		return protocol.ChunkData{}, fmt.Errorf("p2p: read chunk response from %s: %w", source.ID, err)
	}
	if resp.Error != "" {
		return protocol.ChunkData{}, fmt.Errorf("p2p: %s: %w", resp.Error, protocol.ErrChunkUnavailable)
	}
	n.countFetch(source.ID)
	return protocol.ChunkData{
		RoomID:   req.RoomID,
		FileID:   req.FileID,
		Index:    req.Index,
		Data:     resp.Data,
		SHA256:   resp.SHA256,
		SenderID: source.ID,
	}, nil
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
			n.serveChunk(conn)
		}()
	}
}

// serveChunk answers one chunk request and closes the channel.
func (n *Node) serveChunk(conn protocol.PeerConn) {
	defer conn.Close()

	var req chunkRequest
	if err := readFrame(conn, &req); err != nil {
		return
	}
	n.countServe(conn.PeerID())

	resp := chunkResponse{}
	data, err := n.chunks.ReadChunk(req.FileID, req.Index)
	if err != nil {
		resp.Error = err.Error()
	} else {
		sum := sha256.Sum256(data)
		resp.Data = data
		resp.SHA256 = hex.EncodeToString(sum[:])
	}
	_ = writeFrame(conn, resp)

	// Wait for the peer to read the response and close its side before tearing
	// the connection down. Closing immediately (QUIC CloseWithError) would abort
	// any response bytes still in flight, surfacing to the client as
	// "Application error 0x0 (remote): closed".
	timer := time.AfterFunc(5*time.Second, func() { _ = conn.Close() })
	_, _ = io.Copy(io.Discard, conn)
	timer.Stop()
}

// writeFrame writes a length-prefixed JSON frame.
func writeFrame(w io.Writer, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(data) == 0 || len(data) > maxChunkFrame {
		return fmt.Errorf("p2p: invalid frame size %d: %w", len(data), protocol.ErrInvalidMessage)
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(data)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

// readFrame reads a length-prefixed JSON frame.
func readFrame(r io.Reader, v any) error {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxChunkFrame {
		return fmt.Errorf("p2p: invalid frame size %d: %w", size, protocol.ErrInvalidMessage)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, v)
}

// Close tears the node down. It is safe to call twice.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		if n.unsubscribe != nil {
			n.unsubscribe()
		}
		if n.transport != nil {
			_ = n.transport.Close()
		}
		n.wg.Wait()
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
