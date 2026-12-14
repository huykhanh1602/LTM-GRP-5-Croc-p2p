package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/security"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// newTestSecurity builds a SecurityProvider with a fixed AES-256 room key so
// both ends of a PeerConn share identical E2EE state.
func newTestSecurity(t *testing.T, key []byte) protocol.SecurityProvider {
	t.Helper()
	provider := security.NewPAKESecurityProvider()
	if err := provider.SetRoomKey(key); err != nil {
		t.Fatalf("SetRoomKey: %v", err)
	}
	return provider
}

func newRoomKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, protocol.RoomKeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate room key: %v", err)
	}
	return key
}

// TestDiscoverEndpoints verifies local interface enumeration and, when the
// network allows it, live STUN discovery of the public mapping.
func TestDiscoverEndpoints(t *testing.T) {
	tr := New()
	tr.Discovery.Timeout = 2 * time.Second
	defer func() { _ = tr.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	eps, err := tr.DiscoverEndpoints(ctx)
	if err != nil {
		t.Fatalf("DiscoverEndpoints: %v", err)
	}

	if eps.LocalAddr == nil {
		t.Fatal("expected a local address to be discovered")
	}
	ua, ok := eps.LocalAddr.(*net.UDPAddr)
	if !ok {
		t.Fatalf("expected *net.UDPAddr local address, got %T", eps.LocalAddr)
	}
	if ua.Port == 0 {
		t.Fatalf("expected a bound local UDP port, got %d", ua.Port)
	}
	t.Logf("local addresses: %v, chosen local addr: %s", eps.Local, eps.LocalAddr)

	// LocalIPs must never return loopback addresses.
	ips, err := LocalIPs()
	if err != nil {
		t.Fatalf("LocalIPs: %v", err)
	}
	for _, ip := range ips {
		if ip.IsLoopback() {
			t.Fatalf("LocalIPs returned loopback address %s", ip)
		}
	}

	if eps.Public == nil {
		// Offline / firewalled environments are expected to fail here; that
		// must not fail the test because the local discovery already passed.
		t.Logf("STUN discovery unavailable in this environment: %v", eps.Err)
		return
	}

	public, ok := eps.Public.(*net.UDPAddr)
	if !ok {
		t.Fatalf("expected *net.UDPAddr public address, got %T", eps.Public)
	}
	if public.IP == nil || public.Port == 0 {
		t.Fatalf("invalid STUN mapping %s", eps.Public)
	}
	if eps.NAT != protocol.NATSTUN && eps.NAT != protocol.NATSymmetric {
		t.Fatalf("unexpected NAT type after STUN success: %s", eps.NAT)
	}
	t.Logf("STUN mapping: %s (%s)", eps.Public, eps.NAT)
}

// TestStunDiscoverySharesQUICSocketPort verifies the fixed hole-punching order:
// STUN discovery runs on the shared UDP socket BEFORE the QUIC listener claims
// it, so the advertised local/public port is the exact port QUIC listens on.
func TestStunDiscoverySharesQUICSocketPort(t *testing.T) {
	tr := New()
	tr.ListenAddr = "127.0.0.1:0"
	tr.Discovery.Timeout = 2 * time.Second
	defer func() { _ = tr.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Discovery binds the shared UDP socket (and samples STUN over it).
	eps, err := tr.DiscoverEndpoints(ctx)
	if err != nil {
		t.Fatalf("DiscoverEndpoints: %v", err)
	}
	epsLocal, ok := eps.LocalAddr.(*net.UDPAddr)
	if !ok || epsLocal.Port == 0 {
		t.Fatalf("expected a bound local UDP port, got %v", eps.LocalAddr)
	}

	// QUIC must reuse the very same socket, keeping the same local port.
	if err := tr.Listen(); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	local, ok := tr.LocalAddr().(*net.UDPAddr)
	if !ok || local.Port == 0 {
		t.Fatalf("expected a bound QUIC local address, got %v", tr.LocalAddr())
	}
	if local.Port != epsLocal.Port {
		t.Fatalf("QUIC local port %d != discovery socket port %d (STUN sampled a different socket)", local.Port, epsLocal.Port)
	}

	tr.setupMu.Lock()
	pc := tr.packetConn
	tr.setupMu.Unlock()
	if pc == nil {
		t.Fatal("shared packetConn is nil after Listen")
	}
	pcLocal, ok := pc.LocalAddr().(*net.UDPAddr)
	if !ok || pcLocal.Port != epsLocal.Port {
		t.Fatalf("shared packetConn port = %v, want %d", pc.LocalAddr(), epsLocal.Port)
	}
}

// TestPeerConnDirectQUIC starts two transports on loopback and verifies that a
// direct QUIC PeerConn carries data bidirectionally with intact E2EE framing.
func TestPeerConnDirectQUIC(t *testing.T) {
	key := newRoomKey(t)

	newTransport := func(id string) *Transport {
		tr := New()
		tr.Security = newTestSecurity(t, key)
		tr.SelfID = id
		tr.RoomID = "test-room"
		tr.ListenAddr = "127.0.0.1:0"
		tr.LANTimeout = 5 * time.Second
		tr.HolePunchTimeout = 2 * time.Second
		return tr
	}

	client := newTransport("peer-client")
	defer func() { _ = client.Close() }()
	server := newTransport("peer-server")
	defer func() { _ = server.Close() }()

	if err := server.Listen(); err != nil {
		t.Fatalf("server Listen: %v", err)
	}
	localAddr := server.LocalAddr()
	if localAddr == nil {
		t.Fatal("server has no local address")
	}

	peer := protocol.PeerInfo{
		ID:        "peer-server",
		LocalAddr: localAddr.String(),
		NAT:       protocol.NATLAN,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	type acceptResult struct {
		conn protocol.PeerConn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := server.AcceptPeerConn(ctx)
		accepted <- acceptResult{conn: conn, err: err}
	}()

	clientConn, err := client.GetPeerConn(ctx, peer)
	if err != nil {
		t.Fatalf("GetPeerConn: %v", err)
	}
	defer func() { _ = clientConn.Close() }()

	res := <-accepted
	if res.err != nil {
		t.Fatalf("AcceptPeerConn: %v", res.err)
	}
	serverConn := res.conn
	defer func() { _ = serverConn.Close() }()

	if clientConn.Relayed() {
		t.Fatal("expected a direct P2P connection, got relayed")
	}
	if got := clientConn.PeerID(); got != peer.ID {
		t.Fatalf("PeerID = %q, want %q", got, peer.ID)
	}

	payload := make([]byte, 200*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("generate payload: %v", err)
	}

	writeErr := make(chan error, 1)
	go func() {
		_, err := clientConn.Write(payload)
		writeErr <- err
	}()

	received := make([]byte, len(payload))
	if _, err := io.ReadFull(serverConn, received); err != nil {
		t.Fatalf("server read: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("client write: %v", err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatal("payload integrity check failed (client -> server)")
	}

	reply := []byte("pong-over-direct-quic")
	go func() {
		_, _ = serverConn.Write(reply)
	}()
	replyBuf := make([]byte, len(reply))
	if _, err := io.ReadFull(clientConn, replyBuf); err != nil {
		t.Fatalf("client read reply: %v", err)
	}
	if !bytes.Equal(replyBuf, reply) {
		t.Fatalf("reply integrity check failed: got %q want %q", replyBuf, reply)
	}
}

// startEchoRelay simulates the remote end of a croc relay data room: it accepts
// a TCP connection and echoes every byte back, so a relayed PeerConn can be
// exercised without reaching the public network.
func startEchoRelay(t *testing.T) (addr string, stop func()) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo relay listen: %v", err)
	}

	var wg sync.WaitGroup
	done := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()

	stop = func() {
		_ = listener.Close()
		close(done)
		wg.Wait()
	}
	return listener.Addr().String(), stop
}

// TestRelayFallback forces both direct strategies to fail and verifies the
// transport automatically falls back to the relay while preserving E2EE.
func TestRelayFallback(t *testing.T) {
	key := newRoomKey(t)

	echoAddr, stopEcho := startEchoRelay(t)
	defer stopEcho()

	tr := New()
	tr.Security = newTestSecurity(t, key)
	tr.SelfID = "peer-a"
	tr.RoomID = "room-xyz"
	tr.LANTimeout = 50 * time.Millisecond
	tr.HolePunchTimeout = 150 * time.Millisecond
	defer func() { _ = tr.Close() }()

	var dialedRoom string
	tr.RelayDial = func(ctx context.Context, relayAddr, room string) (io.ReadWriteCloser, error) {
		dialedRoom = room
		var dialer net.Dialer
		return dialer.DialContext(ctx, "tcp", echoAddr)
	}

	// Unroutable / closed ports so LAN + hole punching fail fast.
	peer := protocol.PeerInfo{
		ID:        "peer-b",
		LocalAddr: "127.0.0.1:1",
		Addr:      "127.0.0.1:2",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := tr.GetPeerConn(ctx, peer)
	if err != nil {
		t.Fatalf("GetPeerConn fallback: %v", err)
	}
	defer func() { _ = conn.Close() }()

	if !conn.Relayed() {
		t.Fatal("expected the connection to be relayed")
	}

	small, large := tr.SelfID, peer.ID
	if large < small {
		small, large = large, small
	}
	wantRoom := tr.RoomID + "#data-" + small + "-" + large + "-0"
	if dialedRoom != wantRoom {
		t.Fatalf("relay room = %q, want %q", dialedRoom, wantRoom)
	}
	if !strings.Contains(dialedRoom, "#data-") {
		t.Fatalf("relay room %q missing #data- suffix", dialedRoom)
	}

	payload := []byte("relay-fallback-e2ee-payload")
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("relay write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatalf("relay read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("relay round-trip integrity failed: got %q want %q", got, payload)
	}
}
