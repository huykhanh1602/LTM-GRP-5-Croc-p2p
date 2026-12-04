package chunker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bits-and-blooms/bitset"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// ---------------------------------------------------------------------------
// test helpers
// ---------------------------------------------------------------------------

const cs = protocol.ChunkSize

func writeRandomFile(t *testing.T, size int, seed int64) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	rand.New(rand.NewSource(seed)).Read(data)
	path := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return path, data
}

func newManager(t *testing.T) *Manager {
	t.Helper()
	m := New()
	m.SetPartDir(t.TempDir())
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func newSeeder(t *testing.T, path string) (*Manager, protocol.FileMeta) {
	t.Helper()
	m := newManager(t)
	meta, err := m.PrepareFile(path)
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	return m, meta
}

// testPeer simulates a remote peer. It serves chunks from a Manager but can be
// told to misbehave.
type testPeer struct {
	id        string
	mgr       *Manager
	corrupt   bool // flips a byte, but sends a hash that matches the bad bytes
	failAll   bool // every request errors
	failFirst int  // the first N requests error, then it recovers
	missing   map[uint32]bool
	delay     time.Duration

	mu    sync.Mutex
	asked []uint32
}

func (p *testPeer) requests() []uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]uint32(nil), p.asked...)
}

type testNet struct {
	mu    sync.Mutex
	peers map[string]*testPeer
	order []uint32 // global request order
}

func newNet(peers ...*testPeer) *testNet {
	n := &testNet{peers: make(map[string]*testPeer)}
	for _, p := range peers {
		n.peers[p.id] = p
	}
	return n
}

func (n *testNet) infos() []protocol.PeerInfo {
	var out []protocol.PeerInfo
	for id := range n.peers {
		out = append(out, protocol.PeerInfo{ID: id})
	}
	return out
}

func (n *testNet) fetch(ctx context.Context, src protocol.PeerInfo, req protocol.ChunkRequest) (protocol.ChunkData, error) {
	p, ok := n.peers[src.ID]
	if !ok {
		return protocol.ChunkData{}, errors.New("unknown peer")
	}
	n.mu.Lock()
	n.order = append(n.order, req.Index)
	n.mu.Unlock()

	p.mu.Lock()
	p.asked = append(p.asked, req.Index)
	failNow := p.failAll || len(p.asked) <= p.failFirst
	p.mu.Unlock()

	if p.delay > 0 {
		select {
		case <-time.After(p.delay):
		case <-ctx.Done():
			return protocol.ChunkData{}, ctx.Err()
		}
	}
	if failNow {
		return protocol.ChunkData{}, errors.New("connection reset by peer")
	}
	if p.missing[req.Index] {
		return protocol.ChunkData{}, protocol.ErrChunkUnavailable
	}
	data, err := p.mgr.ReadChunk(req.FileID, req.Index)
	if err != nil {
		return protocol.ChunkData{}, err
	}
	if p.corrupt {
		data[0] ^= 0xff
	}
	sum := sha256.Sum256(data) // a lying peer sends a hash that matches its bad data
	return protocol.ChunkData{
		FileID:   req.FileID,
		Index:    req.Index,
		Data:     data,
		SHA256:   hex.EncodeToString(sum[:]),
		SenderID: p.id,
	}, nil
}

func newLeecher(t *testing.T, n *testNet) *Manager {
	t.Helper()
	m := newManager(t)
	m.SetFetcher(n.fetch)
	m.SetIdentity("room-1", "leecher")
	return m
}

func bitfieldOf(t *testing.T, numChunks uint32, have ...uint32) []byte {
	t.Helper()
	bs := bitset.New(uint(numChunks))
	for _, i := range have {
		bs.Set(uint(i))
	}
	raw, err := bs.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func assertDownloaded(t *testing.T, m *Manager, meta protocol.FileMeta, want []byte) {
	t.Helper()
	if !m.IsComplete(meta.ID) {
		t.Fatal("download reported success but bitfield is incomplete")
	}
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := m.AssembleFile(meta.ID, out); err != nil {
		t.Fatalf("AssembleFile: %v", err)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("assembled file differs from the original")
	}
	if _, err := os.Stat(out + ".tmp"); !os.IsNotExist(err) {
		t.Fatal("temporary output file was left behind")
	}
}

func ctxWithTimeout(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// ---------------------------------------------------------------------------
// PrepareFile / seeder
// ---------------------------------------------------------------------------

func TestPrepareFileSeederOwnsEverything(t *testing.T) {
	path, data := writeRandomFile(t, 3*cs+100, 1)
	m, meta := newSeeder(t, path)

	if meta.NumChunks != 4 {
		t.Fatalf("NumChunks = %d, want 4", meta.NumChunks)
	}
	if !m.IsComplete(meta.ID) {
		t.Fatal("seeder must be complete right after PrepareFile")
	}

	raw, err := m.Bitfield(meta.ID)
	if err != nil {
		t.Fatal(err)
	}
	bs := bitset.New(0)
	if err := bs.UnmarshalBinary(raw); err != nil {
		t.Fatal(err)
	}
	if bs.Count() != 4 {
		t.Fatalf("seeder advertises %d chunks, want 4", bs.Count())
	}

	if len(meta.ChunkHashes) != 4*hashSize {
		t.Fatalf("ChunkHashes has %d bytes, want %d", len(meta.ChunkHashes), 4*hashSize)
	}
	for i := 0; i < 4; i++ {
		lo, hi := i*cs, (i+1)*cs
		if hi > len(data) {
			hi = len(data)
		}
		want := sha256.Sum256(data[lo:hi])
		got := meta.ChunkHashes[i*hashSize : (i+1)*hashSize]
		if !bytes.Equal(want[:], got) {
			t.Fatalf("chunk %d hash mismatch", i)
		}
	}

	last, err := m.ReadChunk(meta.ID, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(last) != 100 || !bytes.Equal(last, data[3*cs:]) {
		t.Fatalf("last chunk has %d bytes, want 100 matching the file tail", len(last))
	}
	if _, err := m.ReadChunk(meta.ID, 4); !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Fatalf("out-of-range read: err = %v", err)
	}
}

func TestEmptyFile(t *testing.T) {
	path, _ := writeRandomFile(t, 0, 1)
	seeder, meta := newSeeder(t, path)
	if meta.NumChunks != 0 || !seeder.IsComplete(meta.ID) {
		t.Fatalf("empty file: NumChunks=%d complete=%v", meta.NumChunks, seeder.IsComplete(meta.ID))
	}

	net := newNet(&testPeer{id: "A", mgr: seeder})
	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download of empty file: %v", err)
	}
	assertDownloaded(t, leecher, meta, []byte{})
}

// ---------------------------------------------------------------------------
// downloading
// ---------------------------------------------------------------------------

func TestDownloadFromSingleSeeder(t *testing.T) {
	path, data := writeRandomFile(t, 5*cs+7, 2)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder})

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)
}

func TestDownloadSpreadsLoadAcrossSources(t *testing.T) {
	path, data := writeRandomFile(t, 11*cs+1, 3)
	seeder, meta := newSeeder(t, path)
	peers := []*testPeer{
		{id: "A", mgr: seeder, delay: 5 * time.Millisecond},
		{id: "B", mgr: seeder, delay: 5 * time.Millisecond},
		{id: "C", mgr: seeder, delay: 5 * time.Millisecond},
	}
	net := newNet(peers...)

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)

	total := 0
	for _, p := range peers {
		n := len(p.requests())
		total += n
		if n == 0 {
			t.Errorf("peer %s served nothing; load was not spread", p.id)
		}
	}
	if total != int(meta.NumChunks) {
		t.Errorf("%d requests for %d chunks (no retries expected)", total, meta.NumChunks)
	}
}

func TestDownloadRetriesOnAnotherPeerWhenOneIsDown(t *testing.T) {
	path, data := writeRandomFile(t, 8*cs, 4)
	seeder, meta := newSeeder(t, path)
	bad := &testPeer{id: "bad", mgr: seeder, failAll: true}
	good := &testPeer{id: "good", mgr: seeder}
	net := newNet(bad, good)

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download should survive a dead peer: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)
	if n := len(bad.requests()); n > maxConsecutiveFails+defaultPeerInflight {
		t.Errorf("dead peer was asked %d times; it should have been dropped", n)
	}
}

func TestDownloadRecoversFromTransientFailures(t *testing.T) {
	path, data := writeRandomFile(t, 6*cs, 5)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder, failFirst: 2})

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download should retry transient errors: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)
}

func TestDownloadDropsPeerThatSendsCorruptData(t *testing.T) {
	path, data := writeRandomFile(t, 9*cs+3, 6)
	seeder, meta := newSeeder(t, path)
	liar := &testPeer{id: "liar", mgr: seeder, corrupt: true}
	good := &testPeer{id: "good", mgr: seeder, delay: 2 * time.Millisecond}
	net := newNet(liar, good)

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("Download: %v", err)
	}
	// The lying peer also sent a hash matching its corrupt bytes; the result is
	// only correct because the chunker checks against FileMeta.ChunkHashes.
	assertDownloaded(t, leecher, meta, data)
	if n := len(liar.requests()); n > defaultPeerInflight {
		t.Errorf("corrupt peer was asked %d times; it should be banned after the first bad chunk", n)
	}
}

func TestDownloadFailsWhenAllPeersFail(t *testing.T) {
	path, _ := writeRandomFile(t, 4*cs, 7)
	seeder, meta := newSeeder(t, path)
	net := newNet(
		&testPeer{id: "A", mgr: seeder, failAll: true},
		&testPeer{id: "B", mgr: seeder, failAll: true},
	)
	leecher := newLeecher(t, net)
	err := leecher.Download(ctxWithTimeout(t), meta, net.infos())
	if !errors.Is(err, protocol.ErrChunkUnavailable) {
		t.Fatalf("err = %v, want ErrChunkUnavailable", err)
	}
}

func TestDownloadFailsWhenNoSourceHasAChunk(t *testing.T) {
	path, _ := writeRandomFile(t, 4*cs, 8)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder, missing: map[uint32]bool{2: true}})

	leecher := newLeecher(t, net)
	err := leecher.Download(ctxWithTimeout(t), meta, net.infos())
	if !errors.Is(err, protocol.ErrChunkUnavailable) {
		t.Fatalf("err = %v, want ErrChunkUnavailable", err)
	}
	// Progress is kept: the other three chunks are already stored.
	bf, _ := leecher.Bitfield(meta.ID)
	bs := bitset.New(0)
	_ = bs.UnmarshalBinary(bf)
	if bs.Count() != 3 {
		t.Errorf("kept %d chunks after partial failure, want 3", bs.Count())
	}
}

func TestDownloadCanBeResumedInProcess(t *testing.T) {
	path, data := writeRandomFile(t, 4*cs, 9)
	seeder, meta := newSeeder(t, path)
	flaky := &testPeer{id: "A", mgr: seeder, missing: map[uint32]bool{2: true}}
	net := newNet(flaky)

	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err == nil {
		t.Fatal("expected the first attempt to fail")
	}
	flaky.mu.Lock()
	flaky.missing = nil // the peer now has chunk 2
	flaky.asked = nil
	flaky.mu.Unlock()

	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("second attempt: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)
	if got := flaky.requests(); len(got) != 1 || got[0] != 2 {
		t.Errorf("second attempt asked for %v, want only chunk 2", got)
	}
}

func TestDownloadHonoursContextCancellation(t *testing.T) {
	path, _ := writeRandomFile(t, 4*cs, 10)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder, delay: 10 * time.Second})

	leecher := newLeecher(t, net)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := leecher.Download(ctx, meta, net.infos())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("Download did not stop promptly after cancellation")
	}
}

// ---------------------------------------------------------------------------
// scheduling policy
// ---------------------------------------------------------------------------

func TestDownloadRequestsRarestChunkFirst(t *testing.T) {
	path, data := writeRandomFile(t, 5*cs+1, 11) // 6 chunks
	seeder, meta := newSeeder(t, path)
	a := &testPeer{id: "A", mgr: seeder}
	b := &testPeer{id: "B", mgr: seeder}
	net := newNet(a, b)

	leecher := newLeecher(t, net)
	leecher.SetWorkers(1)
	leecher.SetPeerInflight(1)
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	// Chunk 0 is owned only by A; every other chunk by both.
	if err := leecher.SetPeerBitfield(meta.ID, "A", bitfieldOf(t, 6, 0, 1, 2, 3, 4, 5)); err != nil {
		t.Fatal(err)
	}
	if err := leecher.SetPeerBitfield(meta.ID, "B", bitfieldOf(t, 6, 1, 2, 3, 4, 5)); err != nil {
		t.Fatal(err)
	}

	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)
	if net.order[0] != 0 {
		t.Fatalf("first request was chunk %d, want the rarest chunk 0 (order %v)", net.order[0], net.order)
	}
}

func TestDownloadOnlyAsksPeersForChunksTheyOwn(t *testing.T) {
	path, data := writeRandomFile(t, 7*cs+5, 12) // 8 chunks
	seeder, meta := newSeeder(t, path)
	partial := &testPeer{id: "partial", mgr: seeder}
	full := &testPeer{id: "full", mgr: seeder}
	net := newNet(partial, full)

	leecher := newLeecher(t, net)
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	if err := leecher.SetPeerBitfield(meta.ID, "partial", bitfieldOf(t, 8, 0, 2, 4, 6)); err != nil {
		t.Fatal(err)
	}

	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)
	for _, idx := range partial.requests() {
		if idx%2 != 0 {
			t.Errorf("asked a peer for chunk %d which its bitfield says it lacks", idx)
		}
	}
}

func TestOnHaveIsCalledForEveryDownloadedChunk(t *testing.T) {
	path, data := writeRandomFile(t, 6*cs+2, 22) // 7 chunks
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder}, &testPeer{id: "B", mgr: seeder})

	leecher := newLeecher(t, net)
	var (
		mu   sync.Mutex
		have = make(map[uint32]int)
	)
	leecher.SetOnHave(func(fileID string, index uint32) {
		if fileID != meta.ID {
			t.Errorf("OnHave for file %q, want %q", fileID, meta.ID)
		}
		// By the time we announce a chunk we must really be able to serve it.
		if _, err := leecher.ReadChunk(fileID, index); err != nil {
			t.Errorf("announced chunk %d but cannot read it: %v", index, err)
		}
		mu.Lock()
		have[index]++
		mu.Unlock()
	})
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)

	mu.Lock()
	defer mu.Unlock()
	if len(have) != int(meta.NumChunks) {
		t.Fatalf("OnHave fired for %d distinct chunks, want %d", len(have), meta.NumChunks)
	}
	for idx, n := range have {
		if n != 1 {
			t.Errorf("OnHave fired %d times for chunk %d, want once", n, idx)
		}
	}
}

func TestDownloaderBecomesASource(t *testing.T) {
	path, data := writeRandomFile(t, 6*cs+9, 13)
	seeder, meta := newSeeder(t, path)

	net1 := newNet(&testPeer{id: "S", mgr: seeder})
	first := newLeecher(t, net1)
	if err := first.Download(ctxWithTimeout(t), meta, net1.infos()); err != nil {
		t.Fatal(err)
	}

	// The original sharer is gone; a second peer downloads only from the first.
	net2 := newNet(&testPeer{id: "first", mgr: first})
	second := newLeecher(t, net2)
	if err := second.Download(ctxWithTimeout(t), meta, net2.infos()); err != nil {
		t.Fatalf("download from a peer that is itself a downloader: %v", err)
	}
	assertDownloaded(t, second, meta, data)
}

func TestManyLeechersAtOnce(t *testing.T) {
	path, data := writeRandomFile(t, 10*cs+11, 14)
	seeder, meta := newSeeder(t, path)
	net := newNet(
		&testPeer{id: "A", mgr: seeder},
		&testPeer{id: "B", mgr: seeder},
		&testPeer{id: "C", mgr: seeder},
	)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		leecher := newLeecher(t, net)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
				t.Errorf("Download: %v", err)
				return
			}
			assertDownloaded(t, leecher, meta, data)
		}()
	}
	wg.Wait()
}

// ---------------------------------------------------------------------------
// validation of data that comes from the network
// ---------------------------------------------------------------------------

func TestDownloadRejectsInvalidMetadata(t *testing.T) {
	path, _ := writeRandomFile(t, 3*cs, 15)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder})
	leecher := newLeecher(t, net)

	cases := map[string]func(m *protocol.FileMeta){
		"no chunk hashes":     func(m *protocol.FileMeta) { m.ChunkHashes = nil },
		"short chunk hashes":  func(m *protocol.FileMeta) { m.ChunkHashes = m.ChunkHashes[:hashSize] },
		"wrong num chunks":    func(m *protocol.FileMeta) { m.NumChunks++ },
		"huge chunk size":     func(m *protocol.FileMeta) { m.ChunkSize = maxChunkSize + 1 },
		"negative chunk size": func(m *protocol.FileMeta) { m.ChunkSize = -1 },
		"negative size":       func(m *protocol.FileMeta) { m.Size = -1 },
		"empty id":            func(m *protocol.FileMeta) { m.ID = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := meta
			bad.ChunkHashes = append([]byte(nil), meta.ChunkHashes...)
			mutate(&bad)
			err := leecher.Download(ctxWithTimeout(t), bad, net.infos())
			if !errors.Is(err, protocol.ErrInvalidMessage) {
				t.Fatalf("err = %v, want ErrInvalidMessage", err)
			}
		})
	}
}

func TestAssembleDetectsWholeFileHashMismatch(t *testing.T) {
	path, _ := writeRandomFile(t, 3*cs, 16)
	seeder, meta := newSeeder(t, path)
	net := newNet(&testPeer{id: "A", mgr: seeder})

	bad := meta
	bad.SHA256 = strings.Repeat("0", 64)
	leecher := newLeecher(t, net)
	if err := leecher.Download(ctxWithTimeout(t), bad, net.infos()); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "out.bin")
	err := leecher.AssembleFile(bad.ID, out)
	if !errors.Is(err, protocol.ErrChunkHashMismatch) {
		t.Fatalf("err = %v, want ErrChunkHashMismatch", err)
	}
	if _, statErr := os.Stat(out); !os.IsNotExist(statErr) {
		t.Fatal("a file that failed verification must not appear at the output path")
	}
	if _, statErr := os.Stat(out + ".tmp"); !os.IsNotExist(statErr) {
		t.Fatal("temporary file was left behind")
	}
}

func TestAssembleRefusesIncompleteFile(t *testing.T) {
	path, _ := writeRandomFile(t, 3*cs, 17)
	_, meta := newSeeder(t, path)
	leecher := newManager(t)
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	err := leecher.AssembleFile(meta.ID, filepath.Join(t.TempDir(), "out.bin"))
	if !errors.Is(err, protocol.ErrFileIncomplete) {
		t.Fatalf("err = %v, want ErrFileIncomplete", err)
	}
}

func TestReadChunkRequiresOwnership(t *testing.T) {
	path, _ := writeRandomFile(t, 3*cs, 18)
	_, meta := newSeeder(t, path)
	leecher := newManager(t)
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	if _, err := leecher.ReadChunk(meta.ID, 1); !errors.Is(err, protocol.ErrChunkUnavailable) {
		t.Fatalf("err = %v, want ErrChunkUnavailable (must not serve zero-filled data)", err)
	}
}

func TestSetPeerBitfieldValidation(t *testing.T) {
	path, _ := writeRandomFile(t, 5*cs, 19) // 5 chunks
	_, meta := newSeeder(t, path)
	m := newManager(t)
	if err := m.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}

	if err := m.SetPeerBitfield(meta.ID, "p", bitfieldOf(t, 5, 0, 1)); err != nil {
		t.Fatalf("valid bitfield rejected: %v", err)
	}
	for name, raw := range map[string][]byte{
		"empty":             nil,
		"tiny":              {1, 2, 3},
		"huge":              make([]byte, 1<<20),
		"wrong chunk count": bitfieldOf(t, 6, 0),
	} {
		if err := m.SetPeerBitfield(meta.ID, "p", raw); !errors.Is(err, protocol.ErrInvalidMessage) {
			t.Errorf("%s: err = %v, want ErrInvalidMessage", name, err)
		}
	}
	if err := m.MarkPeerHas(meta.ID, "p", 5); !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Errorf("HAVE out of range: err = %v", err)
	}
	if err := m.MarkPeerHas(meta.ID, "p", 4); err != nil {
		t.Errorf("valid HAVE rejected: %v", err)
	}
}

func TestFileNameFromNetworkCannotEscapePartDir(t *testing.T) {
	path, _ := writeRandomFile(t, cs, 20)
	_, meta := newSeeder(t, path)

	dir := t.TempDir()
	m := New()
	m.SetPartDir(dir)
	t.Cleanup(func() { _ = m.Close() })

	evil := meta
	evil.ID = "../../escape"
	if err := m.RegisterFile(evil); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), ".part") {
		t.Fatalf("part dir contents = %v (err %v)", entries, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "..", "..", "escape")); err == nil {
		t.Fatal("a file id with path components created a file outside the part dir")
	}
}

func TestForgetRemovesPartFileButNotTheSource(t *testing.T) {
	path, _ := writeRandomFile(t, cs, 21)
	seeder, meta := newSeeder(t, path)
	if err := seeder.Forget(meta.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("Forget must never delete the user's shared source file")
	}

	leecher := newManager(t)
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	state, _ := leecher.state(meta.ID)
	part := state.path
	if err := leecher.Forget(meta.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(part); !os.IsNotExist(err) {
		t.Fatal("Forget should delete the .part file of a download")
	}
}

// partialPeerSetup builds a seeder, a "partial" peer that only owns the even
// chunks and a "full" peer, for the tests where the bitfield arrives early.
func partialPeerSetup(t *testing.T, seed int64) (meta protocol.FileMeta, data []byte, partial *testPeer, net *testNet) {
	t.Helper()
	path, data := writeRandomFile(t, 7*cs+5, seed) // 8 chunks
	seeder, meta := newSeeder(t, path)
	partial = &testPeer{id: "partial", mgr: seeder}
	full := &testPeer{id: "full", mgr: seeder}
	return meta, data, partial, newNet(partial, full)
}

func assertOnlyEvenChunks(t *testing.T, p *testPeer) {
	t.Helper()
	for _, idx := range p.requests() {
		if idx%2 != 0 {
			t.Errorf("asked a peer for chunk %d which its bitfield says it lacks", idx)
		}
	}
}

func TestPeerBitfieldBeforeDownloadIsKept(t *testing.T) {
	meta, data, partial, net := partialPeerSetup(t, 40)
	leecher := newLeecher(t, net)

	// Nothing registered yet: this is what Node does on BITFIELD_UPDATE.
	if err := leecher.SetPeerBitfield(meta.ID, "partial", bitfieldOf(t, 8, 0, 2, 4, 6)); err != nil {
		t.Fatalf("early bitfield rejected: %v", err)
	}
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)
	assertOnlyEvenChunks(t, partial)
}

func TestPeerBitfieldBeforeRegisterFileIsKept(t *testing.T) {
	meta, data, partial, net := partialPeerSetup(t, 41)
	leecher := newLeecher(t, net)

	if err := leecher.SetPeerBitfield(meta.ID, "partial", bitfieldOf(t, 8, 0, 2, 4, 6)); err != nil {
		t.Fatal(err)
	}
	if err := leecher.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)
	assertOnlyEvenChunks(t, partial)
}

func TestEarlyHaveMessagesAreKept(t *testing.T) {
	meta, data, partial, net := partialPeerSetup(t, 42)
	leecher := newLeecher(t, net)

	// HAVE-only peer: no bitfield was ever received, only individual HAVEs.
	for _, idx := range []uint32{0, 2, 4} {
		if err := leecher.MarkPeerHas(meta.ID, "partial", idx); err != nil {
			t.Fatal(err)
		}
	}
	if err := leecher.MarkPeerHas(meta.ID, "partial", 6); err != nil {
		t.Fatal(err)
	}
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatal(err)
	}
	assertDownloaded(t, leecher, meta, data)
	assertOnlyEvenChunks(t, partial)
}

func TestEarlyBitfieldThenHaveCombine(t *testing.T) {
	path, _ := writeRandomFile(t, 7*cs+5, 43) // 8 chunks
	_, meta := newSeeder(t, path)
	m := newManager(t)

	if err := m.MarkPeerHas(meta.ID, "p", 7); err != nil { // superseded by the bitfield below
		t.Fatal(err)
	}
	if err := m.SetPeerBitfield(meta.ID, "p", bitfieldOf(t, 8, 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.MarkPeerHas(meta.ID, "p", 3); err != nil {
		t.Fatal(err)
	}
	if err := m.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}

	state, err := m.state(meta.ID)
	if err != nil {
		t.Fatal(err)
	}
	for idx := uint32(0); idx < 8; idx++ {
		want := idx == 1 || idx == 3
		if got := state.peerHas("p", idx); got != want {
			t.Errorf("peerHas(%d) = %v, want %v", idx, got, want)
		}
	}
}

func TestEarlyAnnouncementsForTheWrongSizeAreDropped(t *testing.T) {
	meta, data, partial, net := partialPeerSetup(t, 44)
	leecher := newLeecher(t, net)

	// 6-chunk bitfield for an 8-chunk file, and an out-of-range HAVE: both must
	// be ignored at apply time without failing the download.
	if err := leecher.SetPeerBitfield(meta.ID, "partial", bitfieldOf(t, 6, 0)); err != nil {
		t.Fatal(err)
	}
	if err := leecher.MarkPeerHas(meta.ID, "full", 99); err != nil {
		t.Fatal(err)
	}
	if err := leecher.Download(ctxWithTimeout(t), meta, net.infos()); err != nil {
		t.Fatalf("hostile early announcements broke the download: %v", err)
	}
	assertDownloaded(t, leecher, meta, data)
	_ = partial // unknown bitfield => treated as owning everything, any index may be asked
}

func TestEarlyAnnouncementsAreBounded(t *testing.T) {
	m := newManager(t)

	if err := m.SetPeerBitfield("f", "p", nil); !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Errorf("empty early bitfield: err = %v, want ErrInvalidMessage", err)
	}
	if err := m.SetPeerBitfield("f", "p", make([]byte, maxPendingBitfield+1)); !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Errorf("oversized early bitfield: err = %v, want ErrInvalidMessage", err)
	}
	if err := m.SetPeerBitfield("f", "", bitfieldOf(t, 8)); !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Errorf("empty peer id: err = %v, want ErrInvalidMessage", err)
	}

	for i := 0; i < maxPendingFiles*3; i++ {
		if err := m.MarkPeerHas(fmt.Sprintf("file-%d", i), "p", 1); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < maxPendingPeersPerFile*3; i++ {
		if err := m.MarkPeerHas("one-file", fmt.Sprintf("peer-%d", i), 1); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < maxPendingHaves*3; i++ {
		if err := m.MarkPeerHas("one-peer", "p", uint32(i)); err != nil {
			t.Fatal(err)
		}
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.pending) > maxPendingFiles {
		t.Errorf("%d pending files, limit %d", len(m.pending), maxPendingFiles)
	}
	if n := len(m.pending["one-file"].peers); n > maxPendingPeersPerFile {
		t.Errorf("%d pending peers for one file, limit %d", n, maxPendingPeersPerFile)
	}
	if n := len(m.pending["one-peer"].peers["p"].haves); n > maxPendingHaves {
		t.Errorf("%d pending HAVEs for one peer, limit %d", n, maxPendingHaves)
	}
}

func TestRemovePeerDropsEarlyAnnouncements(t *testing.T) {
	path, _ := writeRandomFile(t, 7*cs+5, 45)
	_, meta := newSeeder(t, path)
	m := newManager(t)

	if err := m.SetPeerBitfield(meta.ID, "gone", bitfieldOf(t, 8, 0)); err != nil {
		t.Fatal(err)
	}
	if err := m.SetPeerBitfield(meta.ID, "stays", bitfieldOf(t, 8, 1)); err != nil {
		t.Fatal(err)
	}
	m.RemovePeer("gone")
	if err := m.RegisterFile(meta); err != nil {
		t.Fatal(err)
	}

	state, err := m.state(meta.ID)
	if err != nil {
		t.Fatal(err)
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if _, ok := state.peers["gone"]; ok {
		t.Error("removed peer's early bitfield was applied")
	}
	if _, ok := state.peers["stays"]; !ok {
		t.Error("other peer's early bitfield was lost")
	}
}
