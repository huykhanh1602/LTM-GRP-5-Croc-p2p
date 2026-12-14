// Package transport implements network discovery, NAT traversal and the data
// plane for croc-p2p.
//
// Strategy order for every peer:
//
//  1. LAN: dial the peer's LocalAddr directly with a short timeout.
//  2. STUN-assisted UDP/QUIC simultaneous hole punching towards the peer's
//     public mapping (works through most cone NATs and CGNAT).
//  3. Relay fallback: open a data room on the croc relay when both direct
//     strategies fail (for example behind a symmetric NAT).
//
// Every PeerConn that leaves this package is transparently wrapped with the
// room's protocol.SecurityProvider (AES-256-GCM), so the chunker can read and
// write plaintext without caring about the underlying transport.
package transport

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
	"github.com/pion/stun"
	"github.com/quic-go/quic-go"
	"github.com/schollz/croc/v10/src/comm"
	"github.com/schollz/croc/v10/src/tcp"
)

// Default STUN servers tried in order during discovery.
var DefaultSTUNServers = []string{
	"stun.l.google.com:19302",
	"stun.cloudflare.com:3478",
	"stun.nextcloud.com:3478",
}

const (
	// alpn is the QUIC application protocol used for the data plane.
	alpn = "croc-p2p-data/1"

	defaultSTUNTimeout      = 3 * time.Second
	defaultDialTimeout      = 10 * time.Second
	defaultLANTimeout       = 500 * time.Millisecond
	defaultHolePunchTimeout = 2 * time.Second
	defaultPunchInterval    = 100 * time.Millisecond

	// natKeepaliveInterval refreshes the shared UDP socket's NAT mapping by
	// sending a tiny datagram to the STUN server that answered discovery.
	natKeepaliveInterval = 15 * time.Second

	// controlSignalTimeout bounds a best-effort control-plane signal send.
	controlSignalTimeout = 8 * time.Second

	// defaultRelayPassword matches the croc public relay passphrase.
	defaultRelayPassword = "pass123"

	// maxSecureFrame caps a single E2EE framed message (64 MiB).
	maxSecureFrame = 64 << 20
)

// RelayDialFunc opens a raw relay tunnel for the given relay address and room
// name. It is a field on Transport so tests can inject an in-process relay.
type RelayDialFunc func(ctx context.Context, relayAddr, room string) (io.ReadWriteCloser, error)

// transportChoice is the data-plane transport pinned for a peer for the whole
// session. Once a peer is reachable over direct QUIC or the relay, later lanes
// and re-dials reuse that choice instead of re-running the slow LAN +
// hole-punch probes.
type transportChoice uint8

const (
	choiceUnknown transportChoice = iota
	choiceDirect
	choiceRelay
)

// Transport is the default protocol.TransportProvider implementation.
var _ protocol.TransportProvider = (*Transport)(nil)

// Transport coordinates discovery, QUIC hole punching and relay fallback.
type Transport struct {
	// Discovery performs STUN lookups.
	Discovery *NATDiscovery
	// RelayAddr is the fallback croc relay endpoint.
	RelayAddr string
	// RoomID and SelfID are used to derive a deterministic relay data room.
	RoomID string
	SelfID string
	// Security is applied to every PeerConn for end-to-end encryption.
	Security protocol.SecurityProvider
	// RelayDial overrides the default croc relay dialer (used by tests).
	RelayDial RelayDialFunc
	// ListenAddr forces the UDP bind address (empty means 0.0.0.0:0).
	ListenAddr string

	// SendControl delivers a control-plane signal to a single peer. It is
	// injected by the p2p Node; when nil, signaling is skipped (local tests).
	SendControl func(ctx context.Context, peerID string, msg protocol.ControlMessage) error
	// SelfInfo is this peer's advertised identity and addresses, embedded in
	// PUNCH_SYN signals so the remote side knows where to send its probes.
	SelfInfo protocol.PeerInfo

	// Tuning knobs; zero values select the defaults.
	LANTimeout       time.Duration
	HolePunchTimeout time.Duration

	quicConf *quic.Config

	mu         sync.RWMutex
	localAddr  net.Addr
	publicAddr net.Addr
	natType    protocol.NATType
	// keepaliveAddr is the STUN endpoint that answered discovery; periodic
	// datagrams to it keep the shared socket's NAT pinhole alive.
	keepaliveAddr net.Addr

	setupMu       sync.Mutex
	closed        bool
	packetConn    net.PacketConn
	quicTransport *quic.Transport
	listener      *quic.Listener
	clientTLSConf *tls.Config
	serverTLSConf *tls.Config
	keepaliveOnce sync.Once

	// peerConnMu guards peerConns, the cache of direct QUIC connections keyed
	// by peer ID. Every lane opens an independent stream on the same connection.
	peerConnMu sync.Mutex
	peerConns  map[string]*quic.Conn

	acceptOnce   sync.Once
	acceptCh     chan protocol.PeerConn
	closedCh     chan struct{}
	closeChOnce  sync.Once
	acceptCtx    context.Context
	acceptCancel context.CancelFunc
	wg           sync.WaitGroup

	relayLockMu sync.Mutex
	relaySlots  map[relaySlotKey]chan struct{}
	// pinned records the transport chosen for each peer for the entire session
	// (direct or relay). It never expires, which prevents the periodic
	// relay->direct->relay re-probing that used to cost 4.5s of dead air.
	pinned map[string]transportChoice
}

// Endpoints is the result of a discovery pass.
type Endpoints struct {
	Local     []net.IP
	LocalAddr net.Addr
	Public    net.Addr
	NAT       protocol.NATType
	// Err records a STUN failure while still returning usable local data.
	Err error
}

// New returns a transport with STUN discovery and a QUIC config ready to use.
func New() *Transport {
	acceptCtx, acceptCancel := context.WithCancel(context.Background())
	return &Transport{
		Discovery:    NewNATDiscovery(),
		RelayAddr:    protocol.DefaultRelay,
		quicConf:     defaultQUICConfig(),
		natType:      protocol.NATUnknown,
		acceptCh:     make(chan protocol.PeerConn, 32),
		closedCh:     make(chan struct{}),
		acceptCtx:    acceptCtx,
		acceptCancel: acceptCancel,
	}
}

func defaultQUICConfig() *quic.Config {
	return &quic.Config{
		HandshakeIdleTimeout:           10 * time.Second,
		MaxIdleTimeout:                 30 * time.Second,
		KeepAlivePeriod:                15 * time.Second,
		MaxIncomingStreams:             128,
		InitialStreamReceiveWindow:     4 * 1024 * 1024,
		MaxStreamReceiveWindow:         16 * 1024 * 1024,
		InitialConnectionReceiveWindow: 8 * 1024 * 1024,
		MaxConnectionReceiveWindow:     32 * 1024 * 1024,
	}
}

// ---------------------------------------------------------------------------
// Socket and QUIC setup
// ---------------------------------------------------------------------------

func (t *Transport) ensurePacketConn() (net.PacketConn, error) {
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	return t.ensurePacketConnLocked()
}

func (t *Transport) ensurePacketConnLocked() (net.PacketConn, error) {
	if t.packetConn != nil {
		return t.packetConn, nil
	}
	if t.closed {
		return nil, net.ErrClosed
	}
	listen := t.ListenAddr
	if listen == "" {
		listen = "0.0.0.0:0"
	}
	udpAddr, err := net.ResolveUDPAddr("udp4", listen)
	if err != nil {
		return nil, fmt.Errorf("transport: resolve listen addr %q: %w", listen, err)
	}
	conn, err := net.ListenUDP("udp4", udpAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: bind udp %s: %w", listen, err)
	}
	t.packetConn = conn
	return conn, nil
}

// Listen binds the shared UDP socket and starts accepting QUIC connections.
func (t *Transport) Listen() error {
	return t.ensureQUIC()
}

func (t *Transport) ensureQUIC() error {
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	return t.ensureQUICLocked()
}

func (t *Transport) ensureQUICLocked() error {
	if t.quicTransport != nil {
		return nil
	}
	if t.closed {
		return net.ErrClosed
	}
	pc, err := t.ensurePacketConnLocked()
	if err != nil {
		return err
	}
	if t.serverTLSConf == nil {
		serverConf, err := generateServerTLS()
		if err != nil {
			return fmt.Errorf("transport: generate TLS config: %w", err)
		}
		t.serverTLSConf = serverConf
		t.clientTLSConf = &tls.Config{
			InsecureSkipVerify: true, // authenticity is provided by the room E2EE key
			NextProtos:         []string{alpn},
			MinVersion:         tls.VersionTLS12,
			ServerName:         "croc-p2p",
		}
	}
	// STUN may have left a read deadline on the shared socket.
	_ = pc.SetReadDeadline(time.Time{})

	tr := &quic.Transport{Conn: pc}
	listener, err := tr.Listen(t.serverTLSConf, t.quicConf)
	if err != nil {
		_ = tr.Close()
		t.packetConn = nil
		return fmt.Errorf("transport: start quic listener: %w", err)
	}
	t.quicTransport = tr
	t.listener = listener
	t.keepaliveOnce.Do(func() {
		t.wg.Add(1)
		go t.natKeepaliveLoop()
	})
	return nil
}

// natKeepaliveLoop keeps the shared UDP socket's NAT mapping alive so peers
// can still reach our advertised public port after a quiet period. It is
// started once the QUIC listener claims the socket.
func (t *Transport) natKeepaliveLoop() {
	defer t.wg.Done()
	ticker := time.NewTicker(natKeepaliveInterval)
	defer ticker.Stop()
	payload := []byte("croc-p2p/keepalive")
	for {
		select {
		case <-t.closedCh:
			return
		case <-t.acceptCtx.Done():
			return
		case <-ticker.C:
			t.mu.RLock()
			target := t.keepaliveAddr
			t.mu.RUnlock()
			if target == nil {
				continue
			}
			tr, err := t.quicTransportRef()
			if err != nil {
				return
			}
			_, _ = tr.WriteTo(payload, target)
		}
	}
}

func (t *Transport) quicTransportRef() (*quic.Transport, error) {
	if err := t.ensureQUIC(); err != nil {
		return nil, err
	}
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	if t.quicTransport == nil {
		return nil, net.ErrClosed
	}
	return t.quicTransport, nil
}

func (t *Transport) listenerRef() (*quic.Listener, error) {
	if err := t.ensureQUIC(); err != nil {
		return nil, err
	}
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	if t.listener == nil {
		return nil, net.ErrClosed
	}
	return t.listener, nil
}

func (t *Transport) clientTLS() *tls.Config {
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	return t.clientTLSConf
}

func generateServerTLS() (*tls.Config, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	template := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: [][]byte{der},
			PrivateKey:  key,
		}},
		NextProtos: []string{alpn},
		MinVersion: tls.VersionTLS12,
	}, nil
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

// LocalAddr returns the preferred LAN address of this peer, if known.
func (t *Transport) LocalAddr() net.Addr {
	t.mu.RLock()
	cached := t.localAddr
	t.mu.RUnlock()
	if cached != nil {
		return cached
	}

	pc, err := t.ensurePacketConn()
	if err != nil {
		return nil
	}

	var addr net.Addr
	if local, ok := pc.LocalAddr().(*net.UDPAddr); ok && local.IP != nil && !local.IP.IsUnspecified() {
		addr = local
	} else {
		ips, _ := LocalIPs()
		port := 0
		if local, ok := pc.LocalAddr().(*net.UDPAddr); ok {
			port = local.Port
		}
		if len(ips) > 0 {
			addr = &net.UDPAddr{IP: ips[0], Port: port}
		} else {
			addr = pc.LocalAddr()
		}
	}

	t.mu.Lock()
	t.localAddr = addr
	t.mu.Unlock()
	return addr
}

// PublicAddr performs STUN discovery and caches the result.
func (t *Transport) PublicAddr(ctx context.Context) (net.Addr, protocol.NATType, error) {
	t.mu.RLock()
	cached := t.publicAddr
	nat := t.natType
	t.mu.RUnlock()
	if cached != nil {
		return cached, nat, nil
	}

	eps, err := t.DiscoverEndpoints(ctx)
	if err != nil {
		return nil, protocol.NATUnknown, err
	}
	if eps.Public == nil {
		if eps.Err != nil {
			return nil, protocol.NATUnknown, fmt.Errorf("transport: stun discovery failed: %w", eps.Err)
		}
		return nil, protocol.NATUnknown, fmt.Errorf("transport: stun discovery returned no address: %w", protocol.ErrP2PUnavailable)
	}
	return eps.Public, eps.NAT, nil
}

// DiscoverEndpoints enumerates local interfaces, then queries STUN over the
// shared UDP socket to learn the public IP:port and a preliminary NAT type.
// A failed STUN lookup is reported in Endpoints.Err while local data remains
// valid and err is nil.
func (t *Transport) DiscoverEndpoints(ctx context.Context) (Endpoints, error) {
	var eps Endpoints

	ips, err := LocalIPs()
	if err != nil {
		return eps, err
	}
	eps.Local = ips

	pc, err := t.ensurePacketConn()
	if err != nil {
		return eps, err
	}

	port := 0
	if local, ok := pc.LocalAddr().(*net.UDPAddr); ok {
		port = local.Port
	}
	if len(ips) > 0 {
		eps.LocalAddr = &net.UDPAddr{IP: ips[0], Port: port}
	} else {
		eps.LocalAddr = pc.LocalAddr()
	}

	t.mu.Lock()
	t.localAddr = eps.LocalAddr
	t.mu.Unlock()

	timeout := defaultSTUNTimeout
	var servers []string
	if t.Discovery != nil {
		if t.Discovery.Timeout > 0 {
			timeout = t.Discovery.Timeout
		}
		servers = t.Discovery.Servers
	}

	public, nat, stunErr := t.discoverSTUN(ctx, pc, servers, timeout)
	if stunErr != nil {
		eps.Err = stunErr
		if len(ips) > 0 {
			eps.NAT = protocol.NATLAN
		} else {
			eps.NAT = protocol.NATUnknown
		}
		return eps, nil
	}

	eps.Public = public
	eps.NAT = nat
	t.mu.Lock()
	t.publicAddr = public
	t.natType = nat
	t.mu.Unlock()
	return eps, nil
}

// discoverSTUN runs the STUN binding exchange. The first sample is taken from
// the shared UDP socket (which QUIC will later own); a second sample from a
// throw-away connected socket is compared to detect symmetric NAT.
func (t *Transport) discoverSTUN(ctx context.Context, pc net.PacketConn, servers []string, timeout time.Duration) (net.Addr, protocol.NATType, error) {
	if len(servers) == 0 {
		return nil, protocol.NATUnknown, errors.New("no stun servers configured")
	}

	var (
		first       *net.UDPAddr
		firstSrv    int = -1
		firstTarget net.Addr
		lastErr     error
	)

	// First sample over the shared socket, unless QUIC has already claimed it.
	t.setupMu.Lock()
	quicActive := t.quicTransport != nil
	t.setupMu.Unlock()

	if !quicActive {
		for i, server := range servers {
			remote, err := net.ResolveUDPAddr("udp", server)
			if err != nil {
				lastErr = err
				continue
			}
			conn := &packetConnConn{pc: pc, remote: remote, deadline: timeout}
			addr, err := stunQuery(ctx, conn, timeout)
			if err != nil {
				lastErr = err
				continue
			}
			first = addr
			firstSrv = i
			firstTarget = remote
			break
		}
	} else {
		for i, server := range servers {
			addr, err := stunMappedAddr(ctx, server, timeout)
			if err != nil {
				lastErr = err
				continue
			}
			if udp, ok := addr.(*net.UDPAddr); ok {
				first = udp
				firstSrv = i
				break
			}
		}
	}

	if first == nil {
		if lastErr == nil {
			lastErr = errors.New("no stun server responded")
		}
		return nil, protocol.NATUnknown, lastErr
	}
	if firstTarget != nil {
		// Remember where to send NAT keepalives from the shared socket.
		t.mu.Lock()
		t.keepaliveAddr = firstTarget
		t.mu.Unlock()
	}

	nat := protocol.NATSTUN
	// Second sample from a separate socket, so it never fights QUIC for reads.
	for i, server := range servers {
		if i == firstSrv {
			continue
		}
		addr, err := stunMappedAddr(ctx, server, timeout)
		if err != nil {
			continue
		}
		if second, ok := addr.(*net.UDPAddr); ok {
			if second.Port != first.Port || !second.IP.Equal(first.IP) {
				nat = protocol.NATSymmetric
			}
			break
		}
	}
	return first, nat, nil
}

// stunQuery performs one STUN binding request over an arbitrary connection.
func stunQuery(ctx context.Context, conn stun.Connection, timeout time.Duration) (*net.UDPAddr, error) {
	client, err := stun.NewClient(conn)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	type result struct {
		addr *net.UDPAddr
		err  error
	}
	done := make(chan result, 1)

	message := stun.MustBuild(stun.TransactionID, stun.BindingRequest)
	if err := client.Do(message, func(event stun.Event) {
		if event.Error != nil {
			done <- result{err: event.Error}
			return
		}
		if event.Message == nil || event.Message.Type != stun.BindingSuccess {
			done <- result{err: errors.New("transport: unexpected stun response")}
			return
		}
		var xorAddr stun.XORMappedAddress
		if err := xorAddr.GetFrom(event.Message); err != nil {
			done <- result{err: err}
			return
		}
		if xorAddr.IP == nil {
			done <- result{err: errors.New("transport: stun response had no mapped address")}
			return
		}
		done <- result{addr: &net.UDPAddr{IP: xorAddr.IP, Port: xorAddr.Port}}
	}); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(timeout):
		return nil, errors.New("transport: stun query timed out")
	case res := <-done:
		return res.addr, res.err
	}
}

// packetConnConn adapts a shared net.PacketConn to the io.Reader/Writer that
// pion/stun's client expects, filtering traffic to a single remote server.
type packetConnConn struct {
	pc       net.PacketConn
	remote   net.Addr
	deadline time.Duration

	mu     sync.Mutex
	closed bool
}

func (c *packetConnConn) Read(p []byte) (int, error) {
	for {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return 0, net.ErrClosed
		}
		if c.deadline > 0 {
			_ = c.pc.SetReadDeadline(time.Now().Add(c.deadline))
		}
		n, addr, err := c.pc.ReadFrom(p)
		if err != nil {
			return 0, err
		}
		if addr.String() == c.remote.String() {
			return n, nil
		}
	}
}

func (c *packetConnConn) Write(p []byte) (int, error) {
	return c.pc.WriteTo(p, c.remote)
}

// Close unblocks the reader without closing the shared socket.
func (c *packetConnConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	_ = c.pc.SetReadDeadline(time.Now())
	return nil
}

// NATDiscovery resolves the public mapping of the local socket via STUN.
type NATDiscovery struct {
	Servers []string
	Timeout time.Duration
}

// NewNATDiscovery returns discovery using the default STUN server list.
func NewNATDiscovery() *NATDiscovery {
	return &NATDiscovery{
		Servers: append([]string(nil), DefaultSTUNServers...),
		Timeout: defaultSTUNTimeout,
	}
}

// Discover tries each STUN server and returns the first XOR-MAPPED-ADDRESS.
func (n *NATDiscovery) Discover(ctx context.Context) (net.Addr, protocol.NATType, error) {
	timeout := n.Timeout
	if timeout <= 0 {
		timeout = defaultSTUNTimeout
	}
	var lastErr error
	for _, server := range n.Servers {
		addr, err := stunMappedAddr(ctx, server, timeout)
		if err == nil {
			return addr, protocol.NATSTUN, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no stun servers configured")
	}
	return nil, protocol.NATUnknown, fmt.Errorf("transport: stun discovery failed: %w", lastErr)
}

// stunMappedAddr performs a STUN request over a dedicated connected UDP socket.
func stunMappedAddr(ctx context.Context, server string, timeout time.Duration) (net.Addr, error) {
	dialer := &net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "udp", server)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(timeout))
	}

	client, err := stun.NewClient(conn)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	var (
		xorAddr stun.XORMappedAddress
		getErr  error
	)
	message := stun.MustBuild(stun.TransactionID, stun.BindingRequest)
	if err := client.Do(message, func(res stun.Event) {
		if res.Error != nil {
			getErr = res.Error
			return
		}
		getErr = xorAddr.GetFrom(res.Message)
	}); err != nil {
		return nil, err
	}
	if getErr != nil {
		return nil, getErr
	}
	if xorAddr.IP == nil {
		return nil, errors.New("transport: stun response had no mapped address")
	}
	return &net.UDPAddr{IP: xorAddr.IP, Port: xorAddr.Port}, nil
}

// LocalIPs returns non-loopback, up IPv4 addresses in interface order.
func LocalIPs() ([]net.IP, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("transport: list interfaces: %w", err)
	}

	var ips []net.IP
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			var ip net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}
			if ip == nil || ip.IsLoopback() {
				continue
			}
			if v4 := ip.To4(); v4 != nil {
				ips = append(ips, v4)
			}
		}
	}
	return ips, nil
}

// ---------------------------------------------------------------------------
// Peer connections
// ---------------------------------------------------------------------------

// GetPeerConn opens an E2EE data channel to peer on lane 0, trying LAN, hole
// punching and finally the relay.
func (t *Transport) GetPeerConn(ctx context.Context, peer protocol.PeerInfo) (protocol.PeerConn, error) {
	return t.GetPeerConnLane(ctx, peer, 0)
}

// GetPeerConnLane is GetPeerConn for a specific data-plane lane. Each lane gets
// its own independent QUIC stream (on a shared direct QUIC connection) or its
// own relay TCP tunnel, so up to StreamsPerPeer lanes can fly to one peer at
// the same time.
func (t *Transport) GetPeerConnLane(ctx context.Context, peer protocol.PeerInfo, lane int) (protocol.PeerConn, error) {
	if peer.ID == "" {
		return nil, fmt.Errorf("transport: peer id is required: %w", protocol.ErrInvalidMessage)
	}
	if lane < 0 {
		lane = 0
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Session pinning: once a peer's transport is known, every additional lane
	// and every re-dial uses the same path. In particular a relay-pinned peer
	// never re-runs the slow LAN (0.5s) + hole-punch (2s) probe again, so the
	// periodic 4-5s dead-air gap disappears.
	switch t.pinnedChoice(peer.ID) {
	case choiceRelay:
		logging.Infof("transport: %s -> %s: relay pinned for session, using relay lane=%d", t.SelfID, peer.ID, lane)
		return t.dialRelayPeer(ctx, peer, lane)
	case choiceDirect:
		if conn, err := t.tryDirect(ctx, peer, lane); err == nil {
			return conn, nil
		} else {
			logging.Warnf("transport: %s -> %s: pinned direct failed (%v), switching session to relay", t.SelfID, peer.ID, err)
		}
		t.pinChoice(peer.ID, choiceRelay)
		return t.dialRelayPeer(ctx, peer, lane)
	}

	// Unknown peer: probe once, then pin whichever transport worked.
	if conn, err := t.tryDirect(ctx, peer, lane); err == nil {
		t.pinChoice(peer.ID, choiceDirect)
		return conn, nil
	}
	t.pinChoice(peer.ID, choiceRelay)
	logging.Infof("transport: %s -> %s: falling back to croc relay lane=%d", t.SelfID, peer.ID, lane)
	return t.dialRelayPeer(ctx, peer, lane)
}

// tryDirect attempts the direct strategies in order (LAN, then STUN-assisted
// UDP hole punching) and returns the first PeerConn that succeeds.
func (t *Transport) tryDirect(ctx context.Context, peer protocol.PeerInfo, lane int) (protocol.PeerConn, error) {
	if peer.LocalAddr != "" {
		if conn, err := t.directStream(ctx, peer, peer.LocalAddr, t.lanTimeout(), false); err == nil {
			logging.Infof("transport: %s -> %s: direct QUIC (LAN %s) lane=%d succeeded", t.SelfID, peer.ID, peer.LocalAddr, lane)
			return conn, nil
		} else {
			logging.Warnf("transport: %s -> %s: LAN direct (%s) failed: %v", t.SelfID, peer.ID, peer.LocalAddr, err)
		}
	}
	if peer.Addr != "" {
		t.sendPunchSyn(peer)
		if conn, err := t.directStream(ctx, peer, peer.Addr, t.holePunchTimeout(), true); err == nil {
			logging.Infof("transport: %s -> %s: STUN hole punching (%s) lane=%d succeeded", t.SelfID, peer.ID, peer.Addr, lane)
			return conn, nil
		} else {
			logging.Warnf("transport: %s -> %s: STUN hole punching (%s) failed: %v", t.SelfID, peer.ID, peer.Addr, err)
			return nil, err
		}
	}
	return nil, fmt.Errorf("transport: peer %s has no direct address", peer.ID)
}

// directStream opens one stream on the cached direct QUIC connection to peer,
// dialing (and caching) the connection on first use. A stale cached connection
// is evicted and dialed once more before the error is surfaced.
func (t *Transport) directStream(ctx context.Context, peer protocol.PeerInfo, addrStr string, timeout time.Duration, punch bool) (protocol.PeerConn, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		conn, cached, err := t.quicConnForPeer(ctx, peer.ID, addrStr, timeout, punch)
		if err != nil {
			return nil, err
		}
		pc, err := t.openStream(ctx, conn, peer.ID)
		if err == nil {
			return pc, nil
		}
		lastErr = err
		t.evictPeerQuicConn(peer.ID, conn)
		if !cached {
			return nil, err
		}
	}
	return nil, lastErr
}

func (t *Transport) getPeerQuicConn(peerID string) *quic.Conn {
	t.peerConnMu.Lock()
	defer t.peerConnMu.Unlock()
	conn := t.peerConns[peerID]
	if conn == nil {
		return nil
	}
	if conn.Context().Err() != nil {
		delete(t.peerConns, peerID)
		return nil
	}
	return conn
}

func (t *Transport) storePeerQuicConn(peerID string, conn *quic.Conn) *quic.Conn {
	t.peerConnMu.Lock()
	defer t.peerConnMu.Unlock()
	if t.peerConns == nil {
		t.peerConns = make(map[string]*quic.Conn)
	}
	if existing := t.peerConns[peerID]; existing != nil && existing.Context().Err() == nil {
		return existing
	}
	t.peerConns[peerID] = conn
	return conn
}

func (t *Transport) evictPeerQuicConn(peerID string, conn *quic.Conn) {
	t.peerConnMu.Lock()
	if t.peerConns[peerID] == conn {
		delete(t.peerConns, peerID)
	}
	t.peerConnMu.Unlock()
	_ = conn.CloseWithError(0, "replace")
}

// quicConnForPeer returns the cached direct connection to peerID, dialing a
// fresh one when absent. cached reports whether the winner came from the cache
// (including a concurrent dial that won the race).
func (t *Transport) quicConnForPeer(ctx context.Context, peerID, addrStr string, timeout time.Duration, punch bool) (conn *quic.Conn, cached bool, err error) {
	if existing := t.getPeerQuicConn(peerID); existing != nil {
		return existing, true, nil
	}
	fresh, err := t.dialDirect(ctx, addrStr, timeout, punch)
	if err != nil {
		return nil, false, err
	}
	winner := t.storePeerQuicConn(peerID, fresh)
	if winner != fresh {
		_ = fresh.CloseWithError(0, "duplicate direct connection")
		return winner, true, nil
	}
	return fresh, false, nil
}

func (t *Transport) lanTimeout() time.Duration {
	if t.LANTimeout > 0 {
		return t.LANTimeout
	}
	return defaultLANTimeout
}

func (t *Transport) holePunchTimeout() time.Duration {
	if t.HolePunchTimeout > 0 {
		return t.HolePunchTimeout
	}
	return defaultHolePunchTimeout
}

// writeHello sends a length-prefixed peer ID on a fresh stream. Besides
// exchanging identity it forces quic-go to emit the first STREAM frame, which
// is what makes the peer's AcceptStream return.
func writeHello(w io.Writer, peerID string) error {
	if len(peerID) > 4096 {
		peerID = peerID[:4096]
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(peerID)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(peerID) > 0 {
		if _, err := w.Write([]byte(peerID)); err != nil {
			return err
		}
	}
	return nil
}

func readHello(r io.Reader) (string, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return "", err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 {
		return "", nil
	}
	if size > 4096 {
		return "", fmt.Errorf("transport: peer hello too large (%d bytes)", size)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func (t *Transport) dialDirect(ctx context.Context, addrStr string, timeout time.Duration, punch bool) (*quic.Conn, error) {
	tr, err := t.quicTransportRef()
	if err != nil {
		return nil, err
	}
	udpAddr, err := net.ResolveUDPAddr("udp", addrStr)
	if err != nil {
		return nil, fmt.Errorf("transport: resolve peer addr %q: %w", addrStr, err)
	}

	dialCtx := ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	if punch {
		stop := make(chan struct{})
		go t.sendPunchProbes(dialCtx, udpAddr, stop)
		defer close(stop)
	}

	conn, err := tr.Dial(dialCtx, udpAddr, t.clientTLS(), t.quicConf)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// sendPunchProbes emits small UDP datagrams to the peer's public mapping while
// the QUIC handshake runs, opening the NAT pinhole in both directions.
func (t *Transport) sendPunchProbes(ctx context.Context, addr net.Addr, stop <-chan struct{}) {
	payload := []byte("croc-p2p/punch")
	ticker := time.NewTicker(defaultPunchInterval)
	defer ticker.Stop()
	for {
		tr, err := t.quicTransportRef()
		if err == nil {
			_, _ = tr.WriteTo(payload, addr)
		}
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

func (t *Transport) openStream(ctx context.Context, conn *quic.Conn, peerID string) (protocol.PeerConn, error) {
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, fmt.Errorf("transport: open quic stream to %s: %w", peerID, err)
	}
	// QUIC streams only become visible to the peer once bytes are written, and
	// this hello also lets the acceptor learn our peer ID for PeerConn.PeerID().
	if err := writeHello(stream, t.SelfID); err != nil {
		_ = stream.Close()
		return nil, fmt.Errorf("transport: send hello to %s: %w", peerID, err)
	}
	addr := conn.RemoteAddr()
	return t.wrapStream(stream, peerID, addr, false, func() error {
		// The QUIC connection is shared by all lanes; closing one lane's
		// PeerConn must only tear down its own stream.
		stream.CancelRead(0)
		stream.CancelWrite(0)
		return nil
	}), nil
}

// DialPeer connects to peer (direct when possible, relay otherwise).
func (t *Transport) DialPeer(ctx context.Context, peer protocol.PeerInfo) (io.ReadWriteCloser, error) {
	return t.GetPeerConn(ctx, peer)
}

// AcceptPeerConn waits for an inbound data channel, either a direct QUIC stream
// (accepted by the background pump) or a relay tunnel triggered by a
// RELAY_DATA_READY signal.
func (t *Transport) AcceptPeerConn(ctx context.Context) (protocol.PeerConn, error) {
	if err := t.Listen(); err != nil {
		return nil, err
	}
	t.startAcceptPump()
	select {
	case pc := <-t.acceptCh:
		return pc, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.closedCh:
		return nil, net.ErrClosed
	}
}

func (t *Transport) isClosed() bool {
	t.setupMu.Lock()
	defer t.setupMu.Unlock()
	return t.closed
}

func (t *Transport) pushAccept(pc protocol.PeerConn) {
	select {
	case t.acceptCh <- pc:
	case <-t.closedCh:
		_ = pc.Close()
	}
}

func (t *Transport) startAcceptPump() {
	t.acceptOnce.Do(func() {
		t.wg.Add(1)
		go t.acceptPump()
	})
}

// acceptPump accepts direct QUIC connections in the background and funnels
// their encrypted streams into acceptCh, so AcceptPeerConn can also return
// relay tunnels that were not produced by the QUIC listener.
func (t *Transport) acceptPump() {
	defer t.wg.Done()
	for {
		listener, err := t.listenerRef()
		if err != nil {
			if t.isClosed() {
				return
			}
			select {
			case <-t.acceptCtx.Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		conn, err := listener.Accept(t.acceptCtx)
		if err != nil {
			if t.isClosed() || t.acceptCtx.Err() != nil {
				return
			}
			continue
		}
		t.wg.Add(1)
		go func(c *quic.Conn) {
			defer t.wg.Done()
			t.acceptQUICConn(c)
		}(conn)
	}
}

// acceptQUICConn accepts every stream the peer opens on one QUIC connection.
// A direct connection is reused for all StreamsPerPeer lanes, so each lane's
// stream becomes its own PeerConn.
func (t *Transport) acceptQUICConn(conn *quic.Conn) {
	stopClose := context.AfterFunc(t.acceptCtx, func() {
		_ = conn.CloseWithError(0, "transport closed")
	})
	defer stopClose()
	for {
		stream, err := conn.AcceptStream(t.acceptCtx)
		if err != nil {
			return
		}
		t.wg.Add(1)
		go func(s *quic.Stream) {
			defer t.wg.Done()
			t.handleInboundStream(conn, s)
		}(stream)
	}
}

func (t *Transport) handleInboundStream(conn *quic.Conn, stream *quic.Stream) {
	// Bound the hello read, then clear the deadline for the long-lived stream.
	_ = stream.SetReadDeadline(time.Now().Add(30 * time.Second))
	peerID, err := readHello(stream)
	if err != nil {
		_ = stream.Close()
		return
	}
	_ = stream.SetReadDeadline(time.Time{})
	remote := conn.RemoteAddr()
	if peerID == "" {
		peerID = remote.String()
	}
	t.pushAccept(t.wrapStream(stream, peerID, remote, false, func() error {
		stream.CancelRead(0)
		stream.CancelWrite(0)
		return nil
	}))
}

// AcceptPeer waits for an inbound direct connection.
func (t *Transport) AcceptPeer(ctx context.Context) (io.ReadWriteCloser, protocol.PeerInfo, error) {
	conn, err := t.AcceptPeerConn(ctx)
	if err != nil {
		return nil, protocol.PeerInfo{}, err
	}
	info := protocol.PeerInfo{ID: conn.PeerID(), NAT: protocol.NATSTUN}
	if conn.Addr() != nil {
		info.Addr = conn.Addr().String()
	}
	if conn.Relayed() {
		info.NAT = protocol.NATRelay
	}
	return conn, info, nil
}

// ---------------------------------------------------------------------------
// Relay fallback
// ---------------------------------------------------------------------------

func (t *Transport) dialRelayPeer(ctx context.Context, peer protocol.PeerInfo, lane int) (protocol.PeerConn, error) {
	// Serialize relay usage per (peer, lane): the croc relay holds only two
	// endpoints per room, so concurrent chunk requests on the same lane must
	// queue, while different lanes use distinct rooms and proceed in parallel.
	slot, err := t.acquireRelaySlot(ctx, peer.ID, lane)
	if err != nil {
		return nil, fmt.Errorf("transport: relay fallback to %s (lane %d): acquire slot: %w", peer.ID, lane, err)
	}
	release := wrapRelease(slot)

	relay := t.RelayAddr
	if relay == "" {
		relay = protocol.DefaultRelay
	}
	room := relayRoomName(t.RoomID, t.SelfID, peer.ID, lane)

	// Tell the remote peer to join the exact same data room so both ends of
	// the 2-peer croc tunnel are present (without this the relay room holds
	// only us and no Data Plane connection is ever established).
	t.sendRelayReady(peer.ID, lane)

	var rw io.ReadWriteCloser
	if t.RelayDial != nil {
		rw, err = t.RelayDial(ctx, relay, room)
	} else {
		rw, err = defaultRelayDial(ctx, relay, room)
	}
	if err != nil {
		release()
		logging.Errorf("transport: %s -> %s: relay dial room=%q failed: %v", t.SelfID, peer.ID, room, err)
		return nil, fmt.Errorf("transport: relay fallback to %s failed: %w", peer.ID, err)
	}
	logging.Infof("transport: %s -> %s: relay data tunnel up on room=%q", t.SelfID, peer.ID, room)
	return t.wrapStream(rw, peer.ID, relayNetAddr(relay), true, func() error {
		release()
		return nil
	}), nil
}

// HandleControl reacts to data-plane coordination signals delivered by the p2p
// Node on the encrypted pair channel.
func (t *Transport) HandleControl(msg protocol.ControlMessage) {
	switch msg.Type {
	case protocol.MsgPunchSyn:
		t.handlePunchSyn(msg)
	case protocol.MsgRelayDataReady:
		t.handleRelayDataReady(msg)
	}
}

// handlePunchSyn fires UDP probes towards the initiator's public address so its
// NAT pinhole opens in both directions at the same time as the dial.
func (t *Transport) handlePunchSyn(msg protocol.ControlMessage) {
	if msg.Peer == nil || msg.Peer.Addr == "" {
		return
	}
	addr, err := net.ResolveUDPAddr("udp", msg.Peer.Addr)
	if err != nil {
		logging.Warnf("transport: %s: PUNCH_SYN from %s has invalid addr %q: %v",
			t.SelfID, msg.SenderID, msg.Peer.Addr, err)
		return
	}
	logging.Infof("transport: %s: PUNCH_SYN from %s, sending simultaneous UDP probes to %s",
		t.SelfID, msg.SenderID, addr)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), t.holePunchTimeout())
		defer cancel()
		stop := make(chan struct{})
		defer close(stop)
		t.sendPunchProbes(ctx, addr, stop)
	}()
}

// handleRelayDataReady dials the relay data room as the accepting side and
// pushes the resulting PeerConn into the accept queue for serveChunk.
func (t *Transport) handleRelayDataReady(msg protocol.ControlMessage) {
	peerID := msg.SenderID
	if peerID == "" {
		return
	}
	lane := msg.Lane
	if lane < 0 {
		lane = 0
	}
	logging.Infof("transport: %s: RELAY_DATA_READY from %s lane=%d, joining relay data room", t.SelfID, peerID, lane)
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		conn, err := t.acceptRelayPeer(peerID, lane)
		if err != nil {
			logging.Errorf("transport: %s: relay data room join for %s lane=%d failed: %v", t.SelfID, peerID, lane, err)
			return
		}
		t.pushAccept(conn)
	}()
}

// acceptRelayPeer dials the deterministic relay data room for (peer, lane) and
// wraps the tunnel in E2EE. The per-(peer, lane) slot serializes relay usage so
// each 2-peer croc room sees exactly one connection per lane at any time.
func (t *Transport) acceptRelayPeer(peerID string, lane int) (protocol.PeerConn, error) {
	slot, err := t.acquireRelaySlot(t.acceptCtx, peerID, lane)
	if err != nil {
		return nil, err
	}
	release := wrapRelease(slot)

	relay := t.RelayAddr
	if relay == "" {
		relay = protocol.DefaultRelay
	}
	room := relayRoomName(t.RoomID, t.SelfID, peerID, lane)

	dialCtx, cancel := context.WithTimeout(t.acceptCtx, 30*time.Second)
	defer cancel()

	var rw io.ReadWriteCloser
	if t.RelayDial != nil {
		rw, err = t.RelayDial(dialCtx, relay, room)
	} else {
		rw, err = defaultRelayDial(dialCtx, relay, room)
	}
	if err != nil {
		release()
		return nil, fmt.Errorf("transport: accept relay data room %q: %w", room, err)
	}
	logging.Infof("transport: %s: accepted relay data tunnel from %s on room=%q", t.SelfID, peerID, room)
	return t.wrapStream(rw, peerID, relayNetAddr(relay), true, func() error {
		release()
		return nil
	}), nil
}

// signalPeer sends a best-effort control-plane message to peerID. It never
// blocks the caller: the send runs on its own bounded goroutine, so hole
// punching and relay dialing proceed immediately.
func (t *Transport) signalPeer(peerID string, msg protocol.ControlMessage) {
	if t.SendControl == nil || peerID == "" {
		return
	}
	self := t.SelfInfo
	if self.ID == "" {
		self.ID = t.SelfID
	}
	if msg.Version == "" {
		msg.Version = protocol.ProtocolVersion
	}
	if msg.RoomID == "" {
		msg.RoomID = t.RoomID
	}
	if msg.SenderID == "" {
		msg.SenderID = t.SelfID
	}
	msg.Peer = &self

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), controlSignalTimeout)
		defer cancel()
		if err := t.SendControl(ctx, peerID, msg); err != nil {
			logging.Warnf("transport: %s: send %s to %s failed: %v", t.SelfID, msg.Type, peerID, err)
			return
		}
		logging.Infof("transport: %s: sent %s to %s", t.SelfID, msg.Type, peerID)
	}()
}

func (t *Transport) sendPunchSyn(peer protocol.PeerInfo) {
	if peer.ID == "" || peer.Addr == "" {
		return
	}
	msg := protocol.NewControlMessage(protocol.MsgPunchSyn, t.RoomID, t.SelfID)
	t.signalPeer(peer.ID, *msg)
}

func (t *Transport) sendRelayReady(peerID string, lane int) {
	msg := protocol.NewControlMessage(protocol.MsgRelayDataReady, t.RoomID, t.SelfID)
	msg.Lane = lane
	t.signalPeer(peerID, *msg)
}

// relaySlotKey identifies one relay tunnel slot: a peer pair can have up to
// StreamsPerPeer parallel relay lanes.
type relaySlotKey struct {
	peerID string
	lane   int
}

func (t *Transport) relaySlotFor(peerID string, lane int) chan struct{} {
	t.relayLockMu.Lock()
	defer t.relayLockMu.Unlock()
	if t.relaySlots == nil {
		t.relaySlots = make(map[relaySlotKey]chan struct{})
	}
	key := relaySlotKey{peerID: peerID, lane: lane}
	ch, ok := t.relaySlots[key]
	if !ok {
		ch = make(chan struct{}, 1)
		t.relaySlots[key] = ch
	}
	return ch
}

func (t *Transport) acquireRelaySlot(ctx context.Context, peerID string, lane int) (func(), error) {
	ch := t.relaySlotFor(peerID, lane)
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-t.closedCh:
		return nil, net.ErrClosed
	}
}

func wrapRelease(release func()) func() {
	var once sync.Once
	return func() { once.Do(release) }
}

// pinChoice records the transport chosen for peerID for the rest of the
// session. It never expires: a peer that needed the relay keeps using it so the
// slow direct probes are not repeated every few seconds.
func (t *Transport) pinChoice(peerID string, choice transportChoice) {
	t.relayLockMu.Lock()
	defer t.relayLockMu.Unlock()
	if t.pinned == nil {
		t.pinned = make(map[string]transportChoice)
	}
	t.pinned[peerID] = choice
}

func (t *Transport) pinnedChoice(peerID string) transportChoice {
	t.relayLockMu.Lock()
	defer t.relayLockMu.Unlock()
	return t.pinned[peerID]
}

// relayRoomName builds the deterministic data-room name shared by both peers,
// e.g. "<roomID>#data-<minID>-<maxID>-<lane>".
func relayRoomName(roomID, selfID, peerID string, lane int) string {
	small, large := selfID, peerID
	if large < small {
		small, large = large, small
	}
	if roomID == "" {
		roomID = "croc-p2p"
	}
	return fmt.Sprintf("%s#data-%s-%s-%d", roomID, small, large, lane)
}

func relayNetAddr(addr string) net.Addr {
	if resolved, err := net.ResolveTCPAddr("tcp", addr); err == nil {
		return resolved
	}
	return stringAddr(addr)
}

type stringAddr string

func (s stringAddr) Network() string { return "relay" }
func (s stringAddr) String() string  { return string(s) }

// defaultRelayDial opens a croc relay tunnel and adapts its framed channel to
// an io.ReadWriteCloser.
func defaultRelayDial(ctx context.Context, relayAddr, room string) (io.ReadWriteCloser, error) {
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
		logging.Infof("relay: data dial room=%q addr=%s", room, relayAddr)
		conn, _, _, err := tcp.ConnectToTCPServer(relayAddr, defaultRelayPassword, room, timeout)
		results <- dialResult{conn: conn, err: err}
	}()

	select {
	case <-ctx.Done():
		// Release the socket once the in-flight dial finishes.
		go func() {
			if res := <-results; res.conn != nil {
				res.conn.Close()
			}
		}()
		logging.Warnf("relay: data dial room=%q timed out: %v", room, ctx.Err())
		return nil, ctx.Err()
	case res := <-results:
		if res.err != nil {
			logging.Errorf("relay: data dial room=%q failed: %v", room, res.err)
			return nil, res.err
		}
		logging.Infof("relay: data dial room=%q connected", room)
		return &commStream{comm: res.conn}, nil
	}
}

// commStream adapts croc's message-framed comm.Comm to io.ReadWriteCloser.
type commStream struct {
	comm    *comm.Comm
	mu      sync.Mutex // guards buf
	writeMu sync.Mutex // serializes comm.Send frames on the relay tunnel
	buf     []byte
}

func (s *commStream) Write(p []byte) (int, error) {
	// comm.Send writes a length-prefixed frame to the TCP socket. Serialize
	// concurrent writers so frames never interleave on the relay tunnel.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	chunk := append([]byte(nil), p...)
	if err := s.comm.Send(chunk); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *commStream) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.buf) == 0 {
		message, err := s.comm.Receive()
		if err != nil {
			return 0, err
		}
		// The croc relay periodically emits a 1-byte {0x01} keepalive frame to
		// keep NAT bindings open. It is not part of the encrypted data stream
		// and must be discarded, otherwise it corrupts the secure frame decoder.
		if len(message) == 1 && message[0] == 0x01 {
			continue
		}
		if len(message) == 0 {
			return 0, io.EOF
		}
		s.buf = message
	}
	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

func (s *commStream) Close() error {
	s.comm.Close()
	return nil
}

func (s *commStream) SetDeadline(t time.Time) error {
	return s.comm.Connection().SetDeadline(t)
}

func (s *commStream) SetReadDeadline(t time.Time) error {
	return s.comm.Connection().SetReadDeadline(t)
}

func (s *commStream) SetWriteDeadline(t time.Time) error {
	return s.comm.Connection().SetWriteDeadline(t)
}

// ---------------------------------------------------------------------------
// E2EE-wrapped PeerConn
// ---------------------------------------------------------------------------

func (t *Transport) wrapStream(rw io.ReadWriteCloser, peerID string, addr net.Addr, relayed bool, closeFn func() error) protocol.PeerConn {
	var stream io.ReadWriteCloser = rw
	if t.Security != nil {
		stream = newSecureStream(rw, t.Security)
	}
	return &peerConn{
		rw:      stream,
		peerID:  peerID,
		addr:    addr,
		relayed: relayed,
		closeFn: closeFn,
	}
}

type peerConn struct {
	rw      io.ReadWriteCloser
	peerID  string
	addr    net.Addr
	relayed bool
	closeFn func() error
}

func (p *peerConn) Read(b []byte) (int, error)  { return p.rw.Read(b) }
func (p *peerConn) Write(b []byte) (int, error) { return p.rw.Write(b) }

func (p *peerConn) SetDeadline(t time.Time) error {
	if d, ok := p.rw.(interface{ SetDeadline(time.Time) error }); ok {
		return d.SetDeadline(t)
	}
	return nil
}

func (p *peerConn) SetReadDeadline(t time.Time) error {
	if d, ok := p.rw.(interface{ SetReadDeadline(time.Time) error }); ok {
		return d.SetReadDeadline(t)
	}
	return nil
}

func (p *peerConn) SetWriteDeadline(t time.Time) error {
	if d, ok := p.rw.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	return nil
}

func (p *peerConn) Close() error {
	err := p.rw.Close()
	if p.closeFn != nil {
		if closeErr := p.closeFn(); err == nil {
			err = closeErr
		}
	}
	return err
}

func (p *peerConn) PeerID() string { return p.peerID }
func (p *peerConn) Addr() net.Addr { return p.addr }
func (p *peerConn) Relayed() bool  { return p.relayed }

// secureStream applies AES-256-GCM to a length-prefixed frame per Write call,
// preserving message boundaries while looking like a plain byte stream.
type secureStream struct {
	rw  io.ReadWriteCloser
	sec protocol.SecurityProvider

	readMu  sync.Mutex
	writeMu sync.Mutex
	buf     []byte
}

func newSecureStream(rw io.ReadWriteCloser, sec protocol.SecurityProvider) *secureStream {
	return &secureStream{rw: rw, sec: sec}
}

func (s *secureStream) Write(p []byte) (int, error) {
	ciphertext, err := s.sec.Encrypt(p)
	if err != nil {
		return 0, err
	}
	if len(ciphertext) > maxSecureFrame {
		return 0, fmt.Errorf("transport: secure frame too large (%d bytes)", len(ciphertext))
	}

	// Coalesce the 4-byte length header and the ciphertext into one buffer so
	// the underlying transport sees a single Write. On the relay path this
	// turns a 512 KiB chunk into one croc message instead of two (a 4-byte one
	// plus the payload).
	frame := make([]byte, 4+len(ciphertext))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(ciphertext)))
	copy(frame[4:], ciphertext)

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.rw.Write(frame); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (s *secureStream) Read(p []byte) (int, error) {
	s.readMu.Lock()
	defer s.readMu.Unlock()

	for len(s.buf) == 0 {
		var header [4]byte
		if _, err := io.ReadFull(s.rw, header[:]); err != nil {
			return 0, err
		}
		size := binary.BigEndian.Uint32(header[:])
		if size == 0 || size > maxSecureFrame {
			return 0, fmt.Errorf("transport: invalid secure frame size %d", size)
		}
		ciphertext := make([]byte, size)
		if _, err := io.ReadFull(s.rw, ciphertext); err != nil {
			return 0, err
		}
		plaintext, err := s.sec.Decrypt(ciphertext)
		if err != nil {
			return 0, err
		}
		s.buf = plaintext
	}

	n := copy(p, s.buf)
	s.buf = s.buf[n:]
	return n, nil
}

func (s *secureStream) Close() error { return s.rw.Close() }

func (s *secureStream) SetDeadline(t time.Time) error {
	if d, ok := s.rw.(interface{ SetDeadline(time.Time) error }); ok {
		return d.SetDeadline(t)
	}
	return nil
}

func (s *secureStream) SetReadDeadline(t time.Time) error {
	if d, ok := s.rw.(interface{ SetReadDeadline(time.Time) error }); ok {
		return d.SetReadDeadline(t)
	}
	return nil
}

func (s *secureStream) SetWriteDeadline(t time.Time) error {
	if d, ok := s.rw.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------

// Close releases cached sockets, listeners and background accept loops.
func (t *Transport) Close() error {
	t.setupMu.Lock()
	if t.closed {
		t.setupMu.Unlock()
		return nil
	}
	t.closed = true
	listener := t.listener
	t.listener = nil
	tr := t.quicTransport
	t.quicTransport = nil
	pc := t.packetConn
	t.packetConn = nil
	t.setupMu.Unlock()

	// Unblock accept loops and signaling goroutines before waiting on them.
	t.closeChOnce.Do(func() { close(t.closedCh) })
	if t.acceptCancel != nil {
		t.acceptCancel()
	}

	var firstErr error
	if listener != nil {
		if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) && firstErr == nil {
			firstErr = err
		}
	}
	if tr != nil {
		_ = tr.Close()
	}
	if pc != nil {
		_ = pc.Close()
	}

	// Close cached direct QUIC connections so their streams unblock.
	t.peerConnMu.Lock()
	conns := t.peerConns
	t.peerConns = nil
	t.peerConnMu.Unlock()
	for _, c := range conns {
		_ = c.CloseWithError(0, "transport closed")
	}

	t.wg.Wait()

	// Drain and release any queued inbound connections.
	for {
		select {
		case pc := <-t.acceptCh:
			if pc != nil {
				_ = pc.Close()
			}
		default:
			goto drained
		}
	}
drained:
	t.mu.Lock()
	t.localAddr = nil
	t.publicAddr = nil
	t.natType = protocol.NATUnknown
	t.mu.Unlock()
	return firstErr
}
