package chunker

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/bits-and-blooms/bitset"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

func writeTempFile(t *testing.T, size int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "sample.bin")
	data := make([]byte, size)
	if _, err := rand.Read(data); err != nil {
		t.Fatalf("rand: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	return path
}

func TestStatsReportsFullOwnershipForSharer(t *testing.T) {
	m := New()
	defer func() { _ = m.Close() }()
	m.SetPartDir(t.TempDir())

	meta, err := m.PrepareFile(writeTempFile(t, protocol.ChunkSize*2+100))
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}

	stats, err := m.Stats(meta.ID)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Total != 3 || stats.Owned != 3 {
		t.Fatalf("owned/total = %d/%d, want 3/3", stats.Owned, stats.Total)
	}
	if stats.BytesDone != meta.Size {
		t.Fatalf("BytesDone = %d, want %d", stats.BytesDone, meta.Size)
	}
	if !stats.Complete || !stats.Shared {
		t.Fatalf("Complete/Shared = %v/%v, want true/true", stats.Complete, stats.Shared)
	}
	if owned, total, err := m.Progress(meta.ID); err != nil || owned != 3 || total != 3 {
		t.Fatalf("Progress = %d/%d, %v", owned, total, err)
	}
}

func TestStatsAndChunkMapForDownloader(t *testing.T) {
	m := New()
	defer func() { _ = m.Close() }()
	m.SetPartDir(t.TempDir())

	source := New()
	defer func() { _ = source.Close() }()
	source.SetPartDir(t.TempDir())
	meta, err := source.PrepareFile(writeTempFile(t, protocol.ChunkSize*2))
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}

	if err := m.RegisterFile(meta); err != nil {
		t.Fatalf("RegisterFile: %v", err)
	}
	stats, err := m.Stats(meta.ID)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Owned != 0 || stats.Total != 2 || stats.Complete || stats.Shared {
		t.Fatalf("unexpected starter stats: %+v", stats)
	}

	peerBits := bitset.New(uint(meta.NumChunks))
	peerBits.Set(0)
	raw, err := peerBits.MarshalBinary()
	if err != nil {
		t.Fatalf("marshal peer bitfield: %v", err)
	}
	if err := m.SetPeerBitfield(meta.ID, "peer-a", raw); err != nil {
		t.Fatalf("SetPeerBitfield: %v", err)
	}

	owned, err := m.PeerOwned(meta.ID)
	if err != nil {
		t.Fatalf("PeerOwned: %v", err)
	}
	if owned["peer-a"] != 1 {
		t.Fatalf("PeerOwned[peer-a] = %d, want 1", owned["peer-a"])
	}

	cm, err := m.ChunkMap(meta.ID)
	if err != nil {
		t.Fatalf("ChunkMap: %v", err)
	}
	if cm.Total != 2 || len(cm.SelfBits) == 0 {
		t.Fatalf("unexpected chunk map: total=%d self=%d bytes", cm.Total, len(cm.SelfBits))
	}
	if len(cm.Peers) != 1 || cm.Peers[0].PeerID != "peer-a" || len(cm.Peers[0].Bits) == 0 {
		t.Fatalf("unexpected chunk map peers: %+v", cm.Peers)
	}
}
