package p2p

import (
	"github.com/huykhanh1602/croc-p2p/internal/chunker"
)

// RoomID returns the room this node joined, or "" when it has not joined one.
func (n *Node) RoomID() string { return n.roomID }

// IsCoordinator reports whether this node currently holds the coordinator role.
func (n *Node) IsCoordinator() bool {
	if peer, ok := n.room.Coordinator(); ok {
		return peer.ID == n.selfID
	}
	return false
}

// TransferStats returns the per-peer counters of chunks pulled from and served
// to each peer. The two maps are independent copies, safe to hand to a UI
// ticker without holding any lock.
func (n *Node) TransferStats() (fetched, served map[string]int) {
	return n.FetchStats(), n.ServedStats()
}

// ChunkStats exposes the local chunk ownership snapshot of fileID.
func (n *Node) ChunkStats(fileID string) (chunker.FileStats, error) {
	return n.chunks.Stats(fileID)
}

// ChunkMap exposes every known bitfield of fileID (self plus peers).
func (n *Node) ChunkMap(fileID string) (chunker.ChunkMap, error) {
	return n.chunks.ChunkMap(fileID)
}

// PeerChunkCounts reports how many chunks of fileID each peer holds.
func (n *Node) PeerChunkCounts(fileID string) (map[string]uint32, error) {
	return n.chunks.PeerOwned(fileID)
}

// Forget drops all local state of fileID and deletes its .part file.
func (n *Node) Forget(fileID string) error {
	return n.chunks.Forget(fileID)
}
