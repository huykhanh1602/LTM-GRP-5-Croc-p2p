package chunker

import (
	"fmt"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// FileStats is a point-in-time snapshot of one file's local chunk ownership.
// It is cheap enough to poll a few times per second from a UI ticker.
type FileStats struct {
	FileID    string
	Total     uint32
	Owned     uint32
	BytesDone int64
	Size      int64
	ChunkSize int
	Complete  bool
	Shared    bool // this peer is the original sharer (read-only source)
}

// Full reports whether every chunk is owned locally.
func (s FileStats) Full() bool { return s.Owned >= s.Total }

// Stats returns the local ownership snapshot of fileID.
func (m *Manager) Stats(fileID string) (FileStats, error) {
	state, err := m.state(fileID)
	if err != nil {
		return FileStats{}, err
	}
	state.mu.Lock()
	owned := uint32(state.bits.Count())
	total := state.meta.NumChunks
	stats := FileStats{
		FileID:    fileID,
		Total:     total,
		Owned:     owned,
		Size:      state.meta.Size,
		ChunkSize: state.meta.ChunkSize,
		Complete:  owned >= total,
		Shared:    state.readOnly,
	}
	// Sum the real byte length of every owned chunk so the last, short chunk
	// does not inflate the byte counter by a full chunk size.
	for i, ok := state.bits.NextSet(0); ok && i < uint(total); i, ok = state.bits.NextSet(i + 1) {
		stats.BytesDone += state.chunkLen(uint32(i))
	}
	state.mu.Unlock()
	return stats, nil
}

// Progress reports how many chunks of fileID are owned locally.
func (m *Manager) Progress(fileID string) (owned, total uint32, err error) {
	stats, err := m.Stats(fileID)
	if err != nil {
		return 0, 0, err
	}
	return stats.Owned, stats.Total, nil
}

// IsShared reports whether fileID is a local read-only source (we are the
// sharer, so every chunk is owned by definition).
func (m *Manager) IsShared(fileID string) bool {
	state, err := m.state(fileID)
	if err != nil {
		return false
	}
	return state.readOnly
}

// PeerChunkMap is one remote peer's ownership map for a file.
type PeerChunkMap struct {
	PeerID string `json:"peerID"`
	// Bits is the bitset.MarshalBinary encoding (8-byte length prefix followed
	// by 64-bit little-endian words), so the UI can decode it without the
	// transfer ever being a list of chunk indexes.
	Bits []byte `json:"bits"`
}

// ChunkMap is the full bitfield picture of one file: our own bits plus every
// peer bitfield learned from BITFIELD_UPDATE / HAVE.
type ChunkMap struct {
	FileID    string         `json:"fileID"`
	Total     uint32         `json:"total"`
	ChunkSize int            `json:"chunkSize"`
	SelfBits  []byte         `json:"selfBits"`
	Peers     []PeerChunkMap `json:"peers"`
}

// ChunkMap snapshots every bitfield known for fileID. It allocates a copy, so
// the caller may hand it to an event emitter without holding any lock.
func (m *Manager) ChunkMap(fileID string) (ChunkMap, error) {
	state, err := m.state(fileID)
	if err != nil {
		return ChunkMap{}, err
	}
	out := ChunkMap{
		FileID:    fileID,
		Total:     state.meta.NumChunks,
		ChunkSize: state.meta.ChunkSize,
	}

	state.mu.Lock()
	defer state.mu.Unlock()

	selfBits, err := state.bits.MarshalBinary()
	if err != nil {
		return ChunkMap{}, fmt.Errorf("chunker: marshal bitfield of %s: %w", fileID, protocol.ErrInvalidMessage)
	}
	out.SelfBits = selfBits
	for peerID, bs := range state.peers {
		raw, err := bs.MarshalBinary()
		if err != nil {
			continue
		}
		out.Peers = append(out.Peers, PeerChunkMap{PeerID: peerID, Bits: raw})
	}
	return out, nil
}

// PeerOwned returns how many chunks of fileID each peer is known to hold.
func (m *Manager) PeerOwned(fileID string) (map[string]uint32, error) {
	state, err := m.state(fileID)
	if err != nil {
		return nil, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	out := make(map[string]uint32, len(state.peers))
	for peerID, bs := range state.peers {
		out[peerID] = uint32(bs.Count())
	}
	return out, nil
}
