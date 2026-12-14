// Package chunker implements 512 KiB chunking, bitfield bookkeeping,
// per-chunk SHA-256 integrity checks and multi-source swarm downloads.
//
// The swarm scheduler and integrity pipeline are owned by the Chunking module
// owner (Member 4). The fetcher is injected by the transport/room layer so this
// package stays free of networking concerns.
//
// Layout of the package:
//
//	swarm.go      Manager, per-file state, disk storage, bitfields, assembly
//	scheduler.go  Download(): rarest-first scheduling, retry, bad-peer banning
package chunker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/bits-and-blooms/bitset"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const (
	hashSize = sha256.Size

	// maxChunkSize bounds the chunk size accepted from remote metadata so a
	// hostile FILE_ANNOUNCE cannot make us allocate absurd buffers.
	maxChunkSize = 64 << 20

	// defaultWorkers lets several peers each run StreamsPerPeer (4) lanes in
	// parallel. With 16 workers up to 16 chunks can fly to one peer at once
	// (4 lanes × 4 in-flight per lane kept by the p2p data-plane pipeline).
	defaultWorkers = 16
	// defaultPeerInflight matches the data-plane pipeline capacity per peer:
	// StreamsPerPeer lanes × a per-lane pipeline depth of 4.
	defaultPeerInflight = 16

	// Limits for peer announcements that arrive before the file is registered
	// (see pendingFile). They bound memory because the data comes from the network.
	maxPendingFiles        = 64
	maxPendingPeersPerFile = 256
	maxPendingBitfield     = 1 << 20 // raw bytes, ~8M chunks
	maxPendingHaves        = 4096    // HAVE indices kept per peer
)

// FetchFunc fetches one chunk from a source peer. It is implemented by the
// transport/room integration and injected via SetFetcher.
//
// The returned ChunkData.Data is verified by the chunker against the hash list
// in FileMeta.ChunkHashes; the SHA256 field sent by the peer is not trusted.
// Return an error wrapping protocol.ErrChunkUnavailable when the peer reports it
// does not own the chunk.
type FetchFunc func(ctx context.Context, source protocol.PeerInfo, req protocol.ChunkRequest) (protocol.ChunkData, error)

// Manager is the default protocol.ChunkManager implementation.
var _ protocol.ChunkManager = (*Manager)(nil)

// Manager keeps per-file state, bitfields and the injected chunk fetcher.
type Manager struct {
	mu           sync.RWMutex
	files        map[string]*fileState
	pending      map[string]*pendingFile // peer announcements for files not registered yet
	pendingSeq   uint64
	fetch        FetchFunc
	workers      int
	peerInflight int
	partDir      string
	roomID       string
	selfID       string
	onHave       func(fileID string, index uint32)
}

// fileState is the per-file bookkeeping. Chunk bytes never live in memory: a
// shared file is read from the original path (read-only) and a downloaded file
// is written straight into a preallocated .part file with WriteAt.
type fileState struct {
	meta protocol.FileMeta
	// fileMu guards file/path/readOnly so AssembleFile can swap the backing
	// handle (closed .part -> reopened finished file) while readers are active.
	fileMu   sync.RWMutex
	file     *os.File // backing file: source (read-only) or .part (read/write)
	path     string
	readOnly bool

	mu    sync.Mutex
	bits  *bitset.BitSet            // chunks we own (verified and persisted)
	peers map[string]*bitset.BitSet // last known bitfield of each remote peer
}

// pendingFile holds what peers told us about a file before we knew its metadata
// (BITFIELD_UPDATE normally arrives before the user starts a download). The
// bitfield size can only be validated once NumChunks is known, so the raw bytes
// are kept and decoded by ensureState.
type pendingFile struct {
	seq   uint64 // insertion order, used to evict the oldest file
	peers map[string]*pendingPeer
}

// pendingPeer is the latest bitfield of a peer plus the HAVE indices received
// after it, in arrival order.
type pendingPeer struct {
	raw   []byte
	haves []uint32
}

// New returns a chunk manager with a modest download worker pool.
func New() *Manager {
	return &Manager{
		files:        make(map[string]*fileState),
		pending:      make(map[string]*pendingFile),
		workers:      defaultWorkers,
		peerInflight: defaultPeerInflight,
	}
}

// SetFetcher injects the transport-backed chunk fetcher.
func (m *Manager) SetFetcher(fetch FetchFunc) {
	m.mu.Lock()
	m.fetch = fetch
	m.mu.Unlock()
}

// SetWorkers changes the total download concurrency (values < 1 become 1).
func (m *Manager) SetWorkers(n int) {
	if n < 1 {
		n = 1
	}
	m.mu.Lock()
	m.workers = n
	m.mu.Unlock()
}

// SetPeerInflight limits concurrent requests to a single peer (values < 1
// become 1). Keeps one slow peer from hoarding every worker.
func (m *Manager) SetPeerInflight(n int) {
	if n < 1 {
		n = 1
	}
	m.mu.Lock()
	m.peerInflight = n
	m.mu.Unlock()
}

// SetOnHave registers a callback invoked after each chunk has been downloaded,
// verified and stored. Use it to broadcast HAVE(index) / BITFIELD_UPDATE so other
// peers can fetch that chunk from us while our own download is still running.
// The callback runs on a download worker: keep it quick and non-blocking.
func (m *Manager) SetOnHave(fn func(fileID string, index uint32)) {
	m.mu.Lock()
	m.onHave = fn
	m.mu.Unlock()
}

// SetPartDir sets where in-progress downloads are stored. The default is a
// "croc-p2p" folder under the OS temp directory.
func (m *Manager) SetPartDir(dir string) {
	m.mu.Lock()
	m.partDir = dir
	m.mu.Unlock()
}

// SetIdentity tells the chunker which room and peer ID to put in ChunkRequest
// and which peer ID is "us" (sources with that ID are skipped).
func (m *Manager) SetIdentity(roomID, selfID string) {
	m.mu.Lock()
	m.roomID = roomID
	m.selfID = selfID
	m.mu.Unlock()
}

// PrepareFile hashes a local file in a single pass, producing the whole-file
// SHA-256 and the SHA-256 of every chunk, and registers it as fully owned so the
// sharer immediately advertises a complete bitfield.
//
// The file stays open (read-only) until Forget or Close so chunks can be served.
func (m *Manager) PrepareFile(path string) (protocol.FileMeta, error) {
	file, err := os.Open(path)
	if err != nil {
		return protocol.FileMeta{}, fmt.Errorf("chunker: open %s: %w", path, err)
	}
	registered := false
	defer func() {
		if !registered {
			_ = file.Close()
		}
	}()

	info, err := file.Stat()
	if err != nil {
		return protocol.FileMeta{}, fmt.Errorf("chunker: stat %s: %w", path, err)
	}
	if info.IsDir() {
		return protocol.FileMeta{}, fmt.Errorf("chunker: %s is a directory: %w", path, protocol.ErrInvalidMessage)
	}

	size := info.Size()
	chunkSize := int64(protocol.ChunkSize)
	numChunks := (size + chunkSize - 1) / chunkSize
	if numChunks > math.MaxUint32 {
		return protocol.FileMeta{}, fmt.Errorf("chunker: %s has too many chunks: %w", path, protocol.ErrInvalidMessage)
	}

	whole := sha256.New()
	hashes := make([]byte, 0, int(numChunks)*hashSize)
	buf := make([]byte, chunkSize)
	for i := int64(0); i < numChunks; i++ {
		n := chunkSize
		if rem := size - i*chunkSize; rem < n {
			n = rem
		}
		if _, err := io.ReadFull(file, buf[:n]); err != nil {
			return protocol.FileMeta{}, fmt.Errorf("chunker: read chunk %d of %s: %w", i, path, err)
		}
		_, _ = whole.Write(buf[:n])
		sum := sha256.Sum256(buf[:n])
		hashes = append(hashes, sum[:]...)
	}
	digest := hex.EncodeToString(whole.Sum(nil))

	m.mu.RLock()
	selfID := m.selfID
	m.mu.RUnlock()

	meta := protocol.FileMeta{
		ID:          digest,
		Name:        filepath.Base(path),
		Size:        size,
		ChunkSize:   int(chunkSize),
		NumChunks:   uint32(numChunks),
		SHA256:      digest,
		OwnerID:     selfID,
		CreatedAt:   time.Now().UTC(),
		ChunkHashes: hashes,
	}

	// The sharer owns every chunk. (The old scaffold left the bitset empty, so
	// the seeder advertised that it had nothing to give.)
	bits := bitset.New(uint(numChunks))
	for i := uint(0); i < uint(numChunks); i++ {
		bits.Set(i)
	}
	state := &fileState{
		meta:     meta,
		file:     file,
		path:     path,
		readOnly: true,
		bits:     bits,
		peers:    make(map[string]*bitset.BitSet),
	}

	m.mu.Lock()
	if old, ok := m.files[meta.ID]; ok {
		_ = old.file.Close()
	}
	m.files[meta.ID] = state
	m.mu.Unlock()
	registered = true

	return meta, nil
}

// RegisterFile validates an announced FileMeta and prepares storage for it. Call
// it when FILE_ANNOUNCE arrives so peer bitfields can be recorded before the
// download starts. Download calls it implicitly.
func (m *Manager) RegisterFile(meta protocol.FileMeta) error {
	_, err := m.ensureState(meta)
	return err
}

// ReadChunk returns the bytes of an owned chunk from the backing file. It is the
// function the transport layer calls to answer a ChunkRequest.
func (m *Manager) ReadChunk(fileID string, index uint32) ([]byte, error) {
	state, err := m.state(fileID)
	if err != nil {
		return nil, err
	}
	if err := validateChunkIndex(state, index); err != nil {
		return nil, err
	}
	buf := make([]byte, state.chunkLen(index))
	return state.readChunk(index, buf)
}

// ReadChunkInto fills dst with the bytes of an owned chunk and returns dst[:n]
// (n is the real chunk length). It lets a hot path such as serveChunk reuse a
// pooled buffer instead of allocating a fresh 512 KiB slice for every chunk.
// dst must be at least chunkLen(index) bytes long.
func (m *Manager) ReadChunkInto(fileID string, index uint32, dst []byte) ([]byte, error) {
	state, err := m.state(fileID)
	if err != nil {
		return nil, err
	}
	if err := validateChunkIndex(state, index); err != nil {
		return nil, err
	}
	n := int(state.chunkLen(index))
	if len(dst) < n {
		return nil, fmt.Errorf("chunker: buffer of %d bytes too small for chunk %d (%d bytes): %w", len(dst), index, n, protocol.ErrInvalidMessage)
	}
	return state.readChunk(index, dst[:n])
}

// validateChunkIndex reports whether chunk index can be served from state.
func validateChunkIndex(state *fileState, index uint32) error {
	if index >= state.meta.NumChunks {
		return fmt.Errorf("chunker: chunk %d out of range (file has %d): %w", index, state.meta.NumChunks, protocol.ErrInvalidMessage)
	}
	if !state.has(index) {
		return fmt.Errorf("chunker: chunk %d of %s not owned: %w", index, state.meta.ID, protocol.ErrChunkUnavailable)
	}
	return nil
}

// VerifyChunk compares data against a hex-encoded SHA-256 digest.
func (m *Manager) VerifyChunk(data []byte, expectedSHA256 string) bool {
	if expectedSHA256 == "" {
		return false
	}
	sum := sha256.Sum256(data)
	return strings.EqualFold(hex.EncodeToString(sum[:]), expectedSHA256)
}

// SetBit marks a chunk as owned. Only call it once the chunk is verified and
// stored; Download does this itself.
func (m *Manager) SetBit(fileID string, index uint32) error {
	state, err := m.state(fileID)
	if err != nil {
		return err
	}
	if index >= state.meta.NumChunks {
		return fmt.Errorf("chunker: chunk %d out of range: %w", index, protocol.ErrInvalidMessage)
	}
	state.mu.Lock()
	state.bits.Set(uint(index))
	state.mu.Unlock()
	return nil
}

// ClearBit marks a chunk as missing.
func (m *Manager) ClearBit(fileID string, index uint32) error {
	state, err := m.state(fileID)
	if err != nil {
		return err
	}
	if index >= state.meta.NumChunks {
		return fmt.Errorf("chunker: chunk %d out of range: %w", index, protocol.ErrInvalidMessage)
	}
	state.mu.Lock()
	state.bits.Clear(uint(index))
	state.mu.Unlock()
	return nil
}

// Bitfield returns the binary-marshalled bitset of owned chunks.
func (m *Manager) Bitfield(fileID string) ([]byte, error) {
	state, err := m.state(fileID)
	if err != nil {
		return nil, err
	}
	state.mu.Lock()
	defer state.mu.Unlock()

	data, err := state.bits.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("chunker: marshal bitfield: %w", err)
	}
	return data, nil
}

// IsComplete reports whether every chunk is owned.
func (m *Manager) IsComplete(fileID string) bool {
	state, err := m.state(fileID)
	if err != nil {
		return false
	}
	if state.meta.NumChunks == 0 {
		return true
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.bits.Count() >= uint(state.meta.NumChunks)
}

// HasAnyChunk reports whether at least one chunk of fileID is owned locally.
func (m *Manager) HasAnyChunk(fileID string) bool {
	state, err := m.state(fileID)
	if err != nil {
		return false
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.bits.Any()
}

// AssembleFile finishes a completed download in place: it verifies the
// whole-file SHA-256 by streaming the .part file through the hasher (no second
// copy written), then renames the .part file to outputPath and reopens the
// destination read-only so this peer can keep serving chunks to the swarm.
//
// If the destination is on another volume where rename is impossible it falls
// back to copying the already-verified .part file and removing it.
func (m *Manager) AssembleFile(fileID, outputPath string) error {
	state, err := m.state(fileID)
	if err != nil {
		return err
	}
	if !m.IsComplete(fileID) {
		return fmt.Errorf("chunker: %s is missing chunks: %w", fileID, protocol.ErrFileIncomplete)
	}

	// Verify without copying: hash the backing file directly.
	state.fileMu.RLock()
	srcFile := state.file
	if srcFile == nil {
		state.fileMu.RUnlock()
		return fmt.Errorf("chunker: file %s has no backing handle: %w", fileID, protocol.ErrP2PUnavailable)
	}
	hasher := sha256.New()
	buf := make([]byte, 1<<20)
	if _, err := io.CopyBuffer(hasher, io.NewSectionReader(srcFile, 0, state.meta.Size), buf); err != nil {
		state.fileMu.RUnlock()
		return fmt.Errorf("chunker: verify %s: %w", fileID, err)
	}
	state.fileMu.RUnlock()

	actual := hex.EncodeToString(hasher.Sum(nil))
	if state.meta.SHA256 != "" && !strings.EqualFold(actual, state.meta.SHA256) {
		return fmt.Errorf("chunker: assembled sha256 %s != %s: %w", actual, state.meta.SHA256, protocol.ErrChunkHashMismatch)
	}

	state.fileMu.Lock()
	if state.path == outputPath {
		state.fileMu.Unlock()
		return nil
	}
	oldFile := state.file
	oldPath := state.path
	if oldFile != nil {
		if err := oldFile.Sync(); err != nil {
			state.fileMu.Unlock()
			return fmt.Errorf("chunker: sync %s: %w", oldPath, err)
		}
		if err := oldFile.Close(); err != nil {
			state.fileMu.Unlock()
			return fmt.Errorf("chunker: close %s: %w", oldPath, err)
		}
		state.file = nil
	}

	if err := os.Rename(oldPath, outputPath); err != nil {
		// Cross-device fallback: copy the verified .part to the destination.
		if copyErr := copyFileAtomic(oldPath, outputPath); copyErr != nil {
			if f, reopenErr := os.Open(oldPath); reopenErr == nil {
				state.file = f
			}
			state.fileMu.Unlock()
			return fmt.Errorf("chunker: move %s -> %s: %w (rename: %v)", oldPath, outputPath, copyErr, err)
		}
		_ = os.Remove(oldPath)
	}

	// Leave the file closed and remember its final path: ReadChunk opens it on
	// demand, so the finished destination is not permanently locked.
	state.file = nil
	state.path = outputPath
	state.readOnly = true
	state.fileMu.Unlock()
	return nil
}

// copyFileAtomic copies src to dst via dst+".tmp" and renames it into place.
func copyFileAtomic(srcPath, dstPath string) (err error) {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	tmpPath := dstPath + ".tmp"
	out, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if out != nil {
			_ = out.Close()
		}
		if err != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err = io.Copy(out, src); err != nil {
		return err
	}
	if err = out.Sync(); err != nil {
		return err
	}
	closeErr := out.Close()
	out = nil
	if closeErr != nil {
		err = closeErr
		return err
	}
	if err = os.Rename(tmpPath, dstPath); err != nil {
		return err
	}
	return nil
}

// SetPeerBitfield records the bitfield a peer sent (from BITFIELD_UPDATE or the
// first message on a direct connection). The raw bytes are validated against the
// file's chunk count before being decoded.
//
// If the file is not registered yet the bitfield is buffered (bounded) and
// applied, after the same validation, when the file is registered or downloaded.
func (m *Manager) SetPeerBitfield(fileID, peerID string, raw []byte) error {
	if peerID == "" {
		return fmt.Errorf("chunker: empty peer id: %w", protocol.ErrInvalidMessage)
	}
	m.mu.Lock()
	state, ok := m.files[fileID]
	if !ok {
		defer m.mu.Unlock()
		if fileID == "" {
			return fmt.Errorf("chunker: empty file id: %w", protocol.ErrInvalidMessage)
		}
		if len(raw) < 8 || len(raw) > maxPendingBitfield {
			return fmt.Errorf("chunker: bitfield of %d bytes: %w", len(raw), protocol.ErrInvalidMessage)
		}
		if pp := m.pendingPeerLocked(fileID, peerID); pp != nil {
			pp.raw = append([]byte(nil), raw...)
			pp.haves = nil // the new bitfield supersedes earlier HAVEs
		}
		return nil
	}
	m.mu.Unlock()

	bs, err := decodePeerBitfield(state.meta.NumChunks, peerID, raw)
	if err != nil {
		return err
	}
	state.mu.Lock()
	state.peers[peerID] = bs
	state.mu.Unlock()
	return nil
}

// decodePeerBitfield validates and decodes a peer bitfield for a file with
// numChunks chunks. MarshalBinary layout: 8-byte length followed by the 64-bit
// words; anything larger is rejected before bitset is asked to allocate for it.
func decodePeerBitfield(numChunks uint32, peerID string, raw []byte) (*bitset.BitSet, error) {
	words := (int(numChunks) + 63) / 64
	if len(raw) < 8 || len(raw) > 8+8*words {
		return nil, fmt.Errorf("chunker: bitfield of %d bytes for %d chunks: %w", len(raw), numChunks, protocol.ErrInvalidMessage)
	}
	bs := bitset.New(0)
	if err := bs.UnmarshalBinary(raw); err != nil {
		return nil, fmt.Errorf("chunker: decode bitfield from %s: %v: %w", peerID, err, protocol.ErrInvalidMessage)
	}
	if bs.Len() != uint(numChunks) {
		return nil, fmt.Errorf("chunker: bitfield from %s covers %d chunks, want %d: %w", peerID, bs.Len(), numChunks, protocol.ErrInvalidMessage)
	}
	return bs, nil
}

// MarkPeerHas records a HAVE(index) announcement from a peer. For a file that is
// not registered yet the announcement is buffered like SetPeerBitfield.
func (m *Manager) MarkPeerHas(fileID, peerID string, index uint32) error {
	if peerID == "" {
		return fmt.Errorf("chunker: invalid HAVE %q/%d: %w", peerID, index, protocol.ErrInvalidMessage)
	}
	m.mu.Lock()
	state, ok := m.files[fileID]
	if !ok {
		defer m.mu.Unlock()
		if fileID == "" {
			return fmt.Errorf("chunker: empty file id: %w", protocol.ErrInvalidMessage)
		}
		// The chunk count is unknown, so the index is range-checked on apply.
		if pp := m.pendingPeerLocked(fileID, peerID); pp != nil && len(pp.haves) < maxPendingHaves {
			pp.haves = append(pp.haves, index)
		}
		return nil
	}
	m.mu.Unlock()

	if index >= state.meta.NumChunks {
		return fmt.Errorf("chunker: invalid HAVE %q/%d: %w", peerID, index, protocol.ErrInvalidMessage)
	}
	state.mu.Lock()
	bs, ok := state.peers[peerID]
	if !ok {
		bs = bitset.New(uint(state.meta.NumChunks))
		state.peers[peerID] = bs
	}
	bs.Set(uint(index))
	state.mu.Unlock()
	return nil
}

// pendingPeerLocked returns the buffer slot for (fileID, peerID), creating it
// within the limits, or nil when a limit is hit (the announcement is dropped; the
// next full bitfield from that peer repairs it). m.mu must be held for writing.
func (m *Manager) pendingPeerLocked(fileID, peerID string) *pendingPeer {
	if m.pending == nil {
		m.pending = make(map[string]*pendingFile)
	}
	pf := m.pending[fileID]
	if pf == nil {
		if len(m.pending) >= maxPendingFiles {
			m.evictOldestPendingLocked()
		}
		m.pendingSeq++
		pf = &pendingFile{seq: m.pendingSeq, peers: make(map[string]*pendingPeer)}
		m.pending[fileID] = pf
	}
	pp := pf.peers[peerID]
	if pp == nil {
		if len(pf.peers) >= maxPendingPeersPerFile {
			return nil
		}
		pp = &pendingPeer{}
		pf.peers[peerID] = pp
	}
	return pp
}

func (m *Manager) evictOldestPendingLocked() {
	var oldestID string
	var oldest uint64
	for id, pf := range m.pending {
		if oldestID == "" || pf.seq < oldest {
			oldestID, oldest = id, pf.seq
		}
	}
	delete(m.pending, oldestID)
}

// applyPendingLocked moves buffered announcements for a just-created file into
// its state. Invalid entries (wrong size for this file) are dropped silently:
// they come from the network and must not fail the download. state is not yet
// visible to other goroutines, but m.mu is held by the caller anyway.
func (m *Manager) applyPendingLocked(state *fileState) {
	pf := m.pending[state.meta.ID]
	if pf == nil {
		return
	}
	delete(m.pending, state.meta.ID)
	for peerID, pp := range pf.peers {
		var bs *bitset.BitSet
		if pp.raw != nil {
			if decoded, err := decodePeerBitfield(state.meta.NumChunks, peerID, pp.raw); err == nil {
				bs = decoded
			}
		}
		for _, idx := range pp.haves {
			if idx >= state.meta.NumChunks {
				continue
			}
			if bs == nil {
				bs = bitset.New(uint(state.meta.NumChunks))
			}
			bs.Set(uint(idx))
		}
		if bs != nil {
			state.peers[peerID] = bs
		}
	}
}

// RemovePeer forgets a peer's bitfield for every file (peer left or went offline).
func (m *Manager) RemovePeer(peerID string) {
	m.mu.Lock()
	states := make([]*fileState, 0, len(m.files))
	for _, state := range m.files {
		states = append(states, state)
	}
	for id, pf := range m.pending {
		delete(pf.peers, peerID)
		if len(pf.peers) == 0 {
			delete(m.pending, id)
		}
	}
	m.mu.Unlock()

	for _, state := range states {
		state.mu.Lock()
		delete(state.peers, peerID)
		state.mu.Unlock()
	}
}

// Forget closes a file and, for a download, deletes its .part file. A shared
// source file is only closed, never deleted.
func (m *Manager) Forget(fileID string) error {
	m.mu.Lock()
	state, ok := m.files[fileID]
	delete(m.files, fileID)
	m.mu.Unlock()
	if !ok {
		return nil
	}
	state.fileMu.Lock()
	file := state.file
	state.file = nil
	readOnly := state.readOnly
	path := state.path
	state.fileMu.Unlock()

	var err error
	if file != nil {
		err = file.Close()
	}
	if !readOnly {
		if rmErr := os.Remove(path); rmErr != nil && err == nil && !os.IsNotExist(rmErr) {
			err = rmErr
		}
	}
	return err
}

// Close releases every open file handle.
func (m *Manager) Close() error {
	m.mu.Lock()
	files := m.files
	m.files = make(map[string]*fileState)
	m.mu.Unlock()

	var firstErr error
	for _, state := range files {
		state.fileMu.Lock()
		file := state.file
		state.file = nil
		state.fileMu.Unlock()
		if file != nil {
			if err := file.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (m *Manager) state(fileID string) (*fileState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.files[fileID]
	if !ok {
		return nil, fmt.Errorf("chunker: unknown file %q: %w", fileID, protocol.ErrFileNotFound)
	}
	return state, nil
}

// ensureState validates remote metadata and creates the preallocated .part
// file. Metadata comes from other peers, so every field is checked: a chunk hash
// list of the wrong length or an inconsistent chunk count is rejected here
// instead of surfacing later as a confusing failure.
func (m *Manager) ensureState(meta protocol.FileMeta) (*fileState, error) {
	if meta.ID == "" {
		return nil, fmt.Errorf("chunker: empty file id: %w", protocol.ErrInvalidMessage)
	}
	if meta.ChunkSize == 0 {
		meta.ChunkSize = protocol.ChunkSize
	}
	if meta.ChunkSize < 0 || meta.ChunkSize > maxChunkSize {
		return nil, fmt.Errorf("chunker: chunk size %d out of range: %w", meta.ChunkSize, protocol.ErrInvalidMessage)
	}
	chunkSize := int64(meta.ChunkSize)
	if meta.Size < 0 || meta.Size > math.MaxInt64-chunkSize {
		return nil, fmt.Errorf("chunker: file size %d out of range: %w", meta.Size, protocol.ErrInvalidMessage)
	}
	expected := (meta.Size + chunkSize - 1) / chunkSize
	if expected > math.MaxUint32 {
		return nil, fmt.Errorf("chunker: too many chunks: %w", protocol.ErrInvalidMessage)
	}
	if meta.NumChunks != 0 && int64(meta.NumChunks) != expected {
		return nil, fmt.Errorf("chunker: num_chunks %d does not match size %d: %w", meta.NumChunks, meta.Size, protocol.ErrInvalidMessage)
	}
	meta.NumChunks = uint32(expected)
	if len(meta.ChunkHashes) != int(expected)*hashSize {
		return nil, fmt.Errorf("chunker: need %d bytes of chunk hashes, got %d (FILE_ANNOUNCE without per-chunk hashes?): %w",
			int(expected)*hashSize, len(meta.ChunkHashes), protocol.ErrInvalidMessage)
	}
	meta.ChunkHashes = append([]byte(nil), meta.ChunkHashes...)

	m.mu.Lock()
	defer m.mu.Unlock()
	if state, ok := m.files[meta.ID]; ok {
		return state, nil
	}

	dir := m.partDir
	if dir == "" {
		dir = filepath.Join(os.TempDir(), "croc-p2p")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("chunker: create part dir %s: %w", dir, err)
	}
	// Hash the ID for the file name: it comes from the network and must never
	// be able to escape the part directory.
	idSum := sha256.Sum256([]byte(meta.ID))
	path := filepath.Join(dir, hex.EncodeToString(idSum[:])+".part")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("chunker: create %s: %w", path, err)
	}
	if err := file.Truncate(meta.Size); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return nil, fmt.Errorf("chunker: preallocate %s: %w", path, err)
	}

	state := &fileState{
		meta:  meta,
		file:  file,
		path:  path,
		bits:  bitset.New(uint(meta.NumChunks)),
		peers: make(map[string]*bitset.BitSet),
	}
	m.applyPendingLocked(state)
	m.files[meta.ID] = state
	return state, nil
}

// chunkLen is the byte length of chunk index (the last chunk may be shorter).
func (s *fileState) chunkLen(index uint32) int64 {
	n := s.meta.Size - int64(index)*int64(s.meta.ChunkSize)
	if n > int64(s.meta.ChunkSize) {
		n = int64(s.meta.ChunkSize)
	}
	if n < 0 {
		n = 0
	}
	return n
}

// readChunk reads chunk index into buf (already sized to the chunk length) from
// the backing file, falling back to opening the final path on demand.
func (s *fileState) readChunk(index uint32, buf []byte) ([]byte, error) {
	if len(buf) == 0 {
		return buf, nil
	}
	s.fileMu.RLock()
	file := s.file
	path := s.path
	if file != nil {
		n, err := file.ReadAt(buf, int64(index)*int64(s.meta.ChunkSize))
		s.fileMu.RUnlock()
		if n < len(buf) {
			if err == nil || err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("chunker: read chunk %d: %w", index, err)
		}
		return buf, nil
	}
	s.fileMu.RUnlock()

	// A completed download is released at its final output path (so Windows
	// does not keep the user's destination file locked). Open it just for this
	// read and close it again.
	if path == "" {
		return nil, fmt.Errorf("chunker: read chunk %d: no backing file: %w", index, protocol.ErrP2PUnavailable)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("chunker: read chunk %d: open %s: %w", index, path, err)
	}
	defer func() { _ = f.Close() }()
	n, err := f.ReadAt(buf, int64(index)*int64(s.meta.ChunkSize))
	if n < len(buf) {
		if err == nil || err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("chunker: read chunk %d: %w", index, err)
	}
	return buf, nil
}

func (s *fileState) has(index uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bits.Test(uint(index))
}

// peerHas reports whether a peer is believed to own a chunk. A peer whose
// bitfield we have never received is assumed to own everything: it was offered
// as a source, and a wrong guess just costs one failed request.
func (s *fileState) peerHas(peerID string, index uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ok := s.peers[peerID]
	if !ok {
		return true
	}
	return bs.Test(uint(index))
}

// snapshotPeers returns a cloned copy of every peer bitfield under one lock so a
// caller can evaluate many (peer, chunk) pairs without re-locking state.mu for
// each one. A peer with no known bitfield is absent from the map and therefore
// still assumed to own every chunk, matching peerHas.
func (s *fileState) snapshotPeers() map[string]*bitset.BitSet {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.peers) == 0 {
		return nil
	}
	out := make(map[string]*bitset.BitSet, len(s.peers))
	for id, bs := range s.peers {
		out[id] = bs.Clone()
	}
	return out
}

// verify checks data against the sharer-published hash of chunk index.
func (s *fileState) verify(index uint32, data []byte) bool {
	if int64(len(data)) != s.chunkLen(index) {
		return false
	}
	want := s.meta.ChunkHashes[int(index)*hashSize : (int(index)+1)*hashSize]
	sum := sha256.Sum256(data)
	return bytes.Equal(sum[:], want)
}

// writeChunk stores a verified chunk at its offset in one WriteAt call and then
// marks it owned.
func (s *fileState) writeChunk(index uint32, data []byte) error {
	s.fileMu.RLock()
	readOnly := s.readOnly
	file := s.file
	if readOnly {
		s.fileMu.RUnlock()
		return fmt.Errorf("chunker: %s is a read-only source: %w", s.meta.ID, protocol.ErrInvalidMessage)
	}
	if file == nil {
		s.fileMu.RUnlock()
		return fmt.Errorf("chunker: write chunk %d: no backing file: %w", index, protocol.ErrP2PUnavailable)
	}
	_, err := file.WriteAt(data, int64(index)*int64(s.meta.ChunkSize))
	s.fileMu.RUnlock()
	if err != nil {
		return fmt.Errorf("chunker: write chunk %d: %w", index, err)
	}
	s.mu.Lock()
	s.bits.Set(uint(index))
	s.mu.Unlock()
	return nil
}
