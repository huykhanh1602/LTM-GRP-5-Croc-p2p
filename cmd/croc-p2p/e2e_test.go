package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/p2p"
	"github.com/huykhanh1602/croc-p2p/internal/room"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// full-stack E2E tests: real LocalNetwork control plane, real loopback QUIC data
// plane, real AES-256-GCM PeerConns and the real chunker swarm.

func newE2ENode(t *testing.T, net *room.LocalNetwork, addrs *p2p.AddrRegistry, heartbeat, timeout time.Duration) *p2p.Node {
	t.Helper()
	node := p2p.NewNode(p2p.Config{
		Signaler:          net.Signaler(),
		Addrs:             addrs,
		ListenAddr:        "127.0.0.1:0",
		HeartbeatInterval: heartbeat,
		PeerTimeout:       timeout,
	})
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func hasPeer(node *p2p.Node, id string) bool {
	for _, peer := range node.Peers() {
		if peer.ID == id {
			return true
		}
	}
	return false
}

func hasHolder(node *p2p.Node, fileID, peerID string) bool {
	for _, id := range node.Holders(fileID) {
		if id == peerID {
			return true
		}
	}
	return false
}

func writeRandomFile(t *testing.T, size int) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("generate payload: %v", err)
	}
	path := filepath.Join(t.TempDir(), "payload.bin")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	return path, data
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// Scenario 1: PAKE authentication and room join.
func TestE2EPakeAuthenticationAndJoin(t *testing.T) {
	ctx := context.Background()
	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()
	const roomID = "e2e-pake"

	a := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, err := a.Create(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("A Create: %v", err)
	}

	// D guesses the wrong password and must be refused; the lobby must stay
	// usable for B and C afterwards.
	d := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := d.Join(ctx, roomID, "wrongpass"); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("D wrong-password join = %v; want protocol.ErrUnauthorized", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("D Close: %v", err)
	}

	b := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := b.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("B Join: %v", err)
	}
	c := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := c.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("C Join: %v", err)
	}

	waitFor(t, 5*time.Second, "all three nodes to see 3 peers", func() bool {
		return len(a.Peers()) == 3 && len(b.Peers()) == 3 && len(c.Peers()) == 3
	})
	for _, node := range []*p2p.Node{a, b, c} {
		if !hasPeer(node, a.SelfID()) || !hasPeer(node, b.SelfID()) || !hasPeer(node, c.SelfID()) {
			t.Fatalf("node %s roster = %+v; want A, B and C", node.SelfID(), node.Peers())
		}
	}

	fingerprint := a.SecurityFingerprint()
	if fingerprint == "" {
		t.Fatal("A has an empty room-key fingerprint")
	}
	if b.SecurityFingerprint() != fingerprint || c.SecurityFingerprint() != fingerprint {
		t.Fatalf("room key mismatch: A=%s B=%s C=%s",
			fingerprint, b.SecurityFingerprint(), c.SecurityFingerprint())
	}

	for _, node := range []*p2p.Node{a, b, c} {
		coord, ok := node.Coordinator()
		if !ok || coord.ID != a.SelfID() {
			t.Fatalf("node %s coordinator = %+v, %v; want A", node.SelfID(), coord, ok)
		}
	}
}

// Scenario 2: share on A, download on B (becomes a seeder), then C downloads
// from both A and B and the output is byte-identical to the original.
func TestE2ESwarmDownloadMultiSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()
	const roomID = "e2e-swarm"

	a := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, err := a.Create(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("A Create: %v", err)
	}
	// A keeps the source file open to serve chunks; close it before the test's
	// TempDir cleanup tries to delete the file (Windows holds the lock).
	defer func() { _ = a.Close() }()
	b := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := b.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("B Join: %v", err)
	}
	c := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := c.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("C Join: %v", err)
	}
	waitFor(t, 5*time.Second, "all nodes to see 3 peers", func() bool {
		return len(a.Peers()) == 3 && len(b.Peers()) == 3 && len(c.Peers()) == 3
	})

	// ~3 MiB + a remainder, so the file spans 7 chunks of 512 KiB.
	path, original := writeRandomFile(t, (3<<20)+12345)
	meta, err := a.Share(ctx, path)
	if err != nil {
		t.Fatalf("A Share: %v", err)
	}
	if meta.NumChunks < 7 {
		t.Fatalf("chunk count = %d; want at least 7 for a 3 MiB file", meta.NumChunks)
	}

	waitFor(t, 5*time.Second, "B to receive FILE_ANNOUNCE", func() bool {
		_, ok := bFile(b, meta.ID)
		return ok
	})
	waitFor(t, 5*time.Second, "C to receive FILE_ANNOUNCE", func() bool {
		_, ok := bFile(c, meta.ID)
		return ok
	})

	outB := filepath.Join(t.TempDir(), "from-b.bin")
	if _, err := b.Download(ctx, meta.Name, outB); err != nil {
		t.Fatalf("B Download: %v", err)
	}
	if got := fileSHA256(t, outB); got != meta.SHA256 {
		t.Fatalf("B output sha256 = %s; want %s", got, meta.SHA256)
	}

	// B is now a second seeder. Wait until C has learned that B holds the file.
	waitFor(t, 5*time.Second, "C to learn B is a holder", func() bool {
		return hasHolder(c, meta.ID, a.SelfID()) && hasHolder(c, meta.ID, b.SelfID())
	})

	outC := filepath.Join(t.TempDir(), "from-c.bin")
	if _, err := c.Download(ctx, meta.Name, outC); err != nil {
		t.Fatalf("C Download: %v", err)
	}
	if got := fileSHA256(t, outC); got != meta.SHA256 {
		t.Fatalf("C output sha256 = %s; want %s", got, meta.SHA256)
	}
	data, err := os.ReadFile(outC)
	if err != nil {
		t.Fatalf("read C output: %v", err)
	}
	if !bytes.Equal(data, original) {
		t.Fatal("C output differs from the original file")
	}

	stats := c.FetchStats()
	if stats[a.SelfID()] == 0 || stats[b.SelfID()] == 0 {
		t.Fatalf("C fetch stats = %+v; want chunks from both A (%s) and B (%s)",
			stats, a.SelfID(), b.SelfID())
	}
	t.Logf("C fetched chunks from: %+v (A=%s, B=%s)", stats, a.SelfID(), b.SelfID())
}

func bFile(node *p2p.Node, id string) (protocol.FileMeta, bool) {
	for _, meta := range node.Files() {
		if meta.ID == id {
			return meta, true
		}
	}
	return protocol.FileMeta{}, false
}

// Scenario 3: abrupt coordinator loss, successor election, roster still usable.
func TestE2ECoordinatorFailover(t *testing.T) {
	ctx := context.Background()
	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()
	const roomID = "e2e-failover"

	a := newE2ENode(t, net, addrs, 50*time.Millisecond, 250*time.Millisecond)
	if _, err := a.Create(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("A Create: %v", err)
	}
	b := newE2ENode(t, net, addrs, 50*time.Millisecond, 250*time.Millisecond)
	if _, _, err := b.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("B Join: %v", err)
	}
	c := newE2ENode(t, net, addrs, 50*time.Millisecond, 250*time.Millisecond)
	if _, _, err := c.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("C Join: %v", err)
	}
	waitFor(t, 5*time.Second, "all nodes to see 3 peers", func() bool {
		return len(a.Peers()) == 3 && len(b.Peers()) == 3 && len(c.Peers()) == 3
	})
	waitFor(t, 5*time.Second, "A to be the coordinator everywhere", func() bool {
		cb, okb := b.Coordinator()
		cc, okc := c.Coordinator()
		return okb && okc && cb.ID == a.SelfID() && cc.ID == a.SelfID()
	})

	// Kill A without a graceful LEAVE.
	if err := a.Close(); err != nil {
		t.Fatalf("A Close: %v", err)
	}

	waitFor(t, 10*time.Second, "B to take over as coordinator", func() bool {
		coord, ok := b.Coordinator()
		return ok && coord.ID == b.SelfID()
	})
	waitFor(t, 10*time.Second, "C to adopt B as coordinator", func() bool {
		coord, ok := c.Coordinator()
		return ok && coord.ID == b.SelfID()
	})

	if !hasPeer(b, b.SelfID()) || !hasPeer(b, c.SelfID()) {
		t.Fatalf("B roster after failover = %+v; want B and C", b.Peers())
	}
	if !hasPeer(c, b.SelfID()) || !hasPeer(c, c.SelfID()) {
		t.Fatalf("C roster after failover = %+v; want B and C", c.Peers())
	}
	coord, ok := b.Coordinator()
	if !ok || coord.ID != b.SelfID() {
		t.Fatalf("B coordinator = %+v, %v; want B", coord, ok)
	}
}

// Scenario 4 (Late-Joiner Sync): A shares a file and B downloads it before C
// ever joins the room. Once C joins, existing holders automatically sync
// FILE_ANNOUNCE and BITFIELD_UPDATE so C sees the file, sees both A and B as
// holders, and downloads it with 100% matching SHA-256.
func TestE2ELateJoinerSyncAndDownload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()
	const roomID = "e2e-late-joiner"

	a := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, err := a.Create(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("A Create: %v", err)
	}
	defer func() { _ = a.Close() }()

	b := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := b.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("B Join: %v", err)
	}
	defer func() { _ = b.Close() }()

	waitFor(t, 5*time.Second, "A and B to see each other", func() bool {
		return len(a.Peers()) == 2 && len(b.Peers()) == 2
	})

	path, original := writeRandomFile(t, (2<<20)+54321)
	meta, err := a.Share(ctx, path)
	if err != nil {
		t.Fatalf("A Share: %v", err)
	}

	waitFor(t, 5*time.Second, "B to receive FILE_ANNOUNCE", func() bool {
		_, ok := bFile(b, meta.ID)
		return ok
	})

	outB := filepath.Join(t.TempDir(), "b-late.bin")
	if _, err := b.Download(ctx, meta.Name, outB); err != nil {
		t.Fatalf("B Download: %v", err)
	}
	if got := fileSHA256(t, outB); got != meta.SHA256 {
		t.Fatalf("B output sha256 = %s; want %s", got, meta.SHA256)
	}

	// Now C joins the room AFTER Share and B's download have already completed.
	c := newE2ENode(t, net, addrs, time.Hour, time.Hour)
	if _, _, err := c.Join(ctx, roomID, "secret123"); err != nil {
		t.Fatalf("C Join: %v", err)
	}
	defer func() { _ = c.Close() }()

	waitFor(t, 5*time.Second, "late joiner C to see announced file", func() bool {
		_, ok := bFile(c, meta.ID)
		return ok
	})
	waitFor(t, 5*time.Second, "late joiner C to receive bitfields from both A and B", func() bool {
		return hasHolder(c, meta.ID, a.SelfID()) && hasHolder(c, meta.ID, b.SelfID())
	})

	outC := filepath.Join(t.TempDir(), "c-late.bin")
	if _, err := c.Download(ctx, meta.Name, outC); err != nil {
		t.Fatalf("C Download: %v", err)
	}
	if got := fileSHA256(t, outC); got != meta.SHA256 {
		t.Fatalf("C output sha256 = %s; want %s", got, meta.SHA256)
	}
	data, err := os.ReadFile(outC)
	if err != nil {
		t.Fatalf("read C output: %v", err)
	}
	if !bytes.Equal(data, original) {
		t.Fatal("late joiner C output differs from original")
	}
}
