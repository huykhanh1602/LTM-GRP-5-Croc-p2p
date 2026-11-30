package room

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// sampleFileMeta builds a realistic FileMeta with a valid SHA-256 ID/digest and
// NumChunks*32 bytes of ChunkHashes, matching internal/chunker.PrepareFile.
func sampleFileMeta(name, ownerID string, numChunks uint32) protocol.FileMeta {
	chunkHashes := make([]byte, int(numChunks)*sha256.Size)
	for i := uint32(0); i < numChunks; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s-chunk-%d", name, i)))
		copy(chunkHashes[int(i)*sha256.Size:], sum[:])
	}
	root := sha256.Sum256(chunkHashes)
	rootHex := hex.EncodeToString(root[:])

	return protocol.FileMeta{
		ID:          rootHex,
		Name:        name,
		Size:        int64(numChunks) * protocol.ChunkSize,
		ChunkSize:   protocol.ChunkSize,
		NumChunks:   numChunks,
		SHA256:      rootHex,
		OwnerID:     ownerID,
		CreatedAt:   time.Now().UTC().Truncate(time.Millisecond),
		Bitfield:    []byte{0xff},
		ChunkHashes: chunkHashes,
	}
}

func assertFileMetaEqual(t *testing.T, got, want protocol.FileMeta) {
	t.Helper()
	if got.ID != want.ID ||
		got.Name != want.Name ||
		got.Size != want.Size ||
		got.ChunkSize != want.ChunkSize ||
		got.NumChunks != want.NumChunks ||
		got.SHA256 != want.SHA256 ||
		got.OwnerID != want.OwnerID ||
		!got.CreatedAt.Equal(want.CreatedAt) ||
		!bytes.Equal(got.Bitfield, want.Bitfield) ||
		!bytes.Equal(got.ChunkHashes, want.ChunkHashes) {
		t.Fatalf("FileMeta mismatch:\n got: %+v\nwant: %+v", got, want)
	}
}

func waitForFileCount(t *testing.T, m *Manager, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(m.Files()) == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("file catalog size = %d; want %d", len(m.Files()), want)
}

// TestAnnounceFilePreservesFileMetaVerbatim checks that FILE_ANNOUNCE stores
// and forwards every field of FileMeta (especially ChunkHashes) untouched, and
// isolates internal slices from caller mutation.
func TestAnnounceFilePreservesFileMetaVerbatim(t *testing.T) {
	net, coord, coordSelf := newTestRoom(t, "room-files")
	member, _, _ := joinTestRoom(t, net, "room-files")
	waitForRosterSize(t, coord, 2)

	received := make(chan protocol.FileMeta, 2)
	unsub := member.SubscribeFiles(func(meta protocol.FileMeta) {
		received <- meta
	})
	defer unsub()

	meta := sampleFileMeta("archive.tar.zst", coordSelf.ID, 4)
	want := cloneFileMeta(meta)

	if err := coord.AnnounceFile(context.Background(), meta); err != nil {
		t.Fatalf("AnnounceFile: %v", err)
	}
	// Mutate caller's slices after AnnounceFile to verify defensive copying.
	meta.ChunkHashes[0] ^= 0xff
	meta.Bitfield[0] ^= 0xff

	select {
	case got := <-received:
		assertFileMetaEqual(t, got, want)
	case <-time.After(2 * time.Second):
		t.Fatal("member did not receive announced file via SubscribeFiles")
	}

	coordFiles := coord.Files()
	if len(coordFiles) != 1 {
		t.Fatalf("coordinator file count = %d; want 1", len(coordFiles))
	}
	assertFileMetaEqual(t, coordFiles[0], want)

	memberFiles := member.Files()
	if len(memberFiles) != 1 {
		t.Fatalf("member file count = %d; want 1", len(memberFiles))
	}
	assertFileMetaEqual(t, memberFiles[0], want)
}

// TestLateJoinerReceivesFullFileCatalog checks that files announced before a
// peer joins are attached to PEER_LIST and available immediately after JoinRoom.
func TestLateJoinerReceivesFullFileCatalog(t *testing.T) {
	net, coord, coordSelf := newTestRoom(t, "room-late")
	early, earlySelf, _ := joinTestRoom(t, net, "room-late")
	waitForRosterSize(t, coord, 2)

	file1 := sampleFileMeta("lecture-01.pdf", coordSelf.ID, 2)
	file2 := sampleFileMeta("dataset.bin", earlySelf.ID, 3)

	if err := coord.AnnounceFile(context.Background(), file1); err != nil {
		t.Fatalf("coord AnnounceFile: %v", err)
	}
	if err := early.AnnounceFile(context.Background(), file2); err != nil {
		t.Fatalf("early AnnounceFile: %v", err)
	}
	waitForFileCount(t, coord, 2)
	waitForFileCount(t, early, 2)

	// Newcomer joins after both announcements happened.
	late, _, _ := joinTestRoom(t, net, "room-late")
	gotFiles := late.Files()
	if len(gotFiles) != 2 {
		t.Fatalf("late joiner received %d files; want 2", len(gotFiles))
	}
	assertFileMetaEqual(t, gotFiles[0], file1)
	assertFileMetaEqual(t, gotFiles[1], file2)
}

// TestSubscribeFilesReplaysExistingAndStreamsNew verifies that a subscriber
// registered after announcements still receives all previously announced files
// in order (replay), followed by any newly announced files.
func TestSubscribeFilesReplaysExistingAndStreamsNew(t *testing.T) {
	net, coord, coordSelf := newTestRoom(t, "room-replay")

	file1 := sampleFileMeta("part-1.bin", coordSelf.ID, 2)
	file2 := sampleFileMeta("part-2.bin", coordSelf.ID, 2)
	file3 := sampleFileMeta("part-3.bin", coordSelf.ID, 2)

	if err := coord.AnnounceFile(context.Background(), file1); err != nil {
		t.Fatalf("AnnounceFile 1: %v", err)
	}
	if err := coord.AnnounceFile(context.Background(), file2); err != nil {
		t.Fatalf("AnnounceFile 2: %v", err)
	}

	var got []protocol.FileMeta
	unsub := coord.SubscribeFiles(func(meta protocol.FileMeta) {
		got = append(got, meta)
	})

	// Replay happens synchronously during SubscribeFiles.
	if len(got) != 2 {
		t.Fatalf("replayed %d files on SubscribeFiles; want 2", len(got))
	}
	assertFileMetaEqual(t, got[0], file1)
	assertFileMetaEqual(t, got[1], file2)

	// A subsequent announcement is delivered live.
	if err := coord.AnnounceFile(context.Background(), file3); err != nil {
		t.Fatalf("AnnounceFile 3: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("received %d files after live announcement; want 3", len(got))
	}
	assertFileMetaEqual(t, got[2], file3)

	// After unsubscribing, no more callbacks fire.
	unsub()
	file4 := sampleFileMeta("part-4.bin", coordSelf.ID, 1)
	if err := coord.AnnounceFile(context.Background(), file4); err != nil {
		t.Fatalf("AnnounceFile 4: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("unsubscribed handler called again: got %d files; want 3", len(got))
	}
	_ = net
}

// TestAnnounceFileDeduplicatesByIDAndSHA256 checks that announcing the same
// file more than once (by ID or SHA256 digest) neither duplicates the catalog
// nor triggers duplicate SubscribeFiles callbacks.
func TestAnnounceFileDeduplicatesByIDAndSHA256(t *testing.T) {
	net, coord, coordSelf := newTestRoom(t, "room-dedup")
	member, memberSelf, _ := joinTestRoom(t, net, "room-dedup")
	waitForRosterSize(t, coord, 2)

	coordCount := 0
	unsubCoord := coord.SubscribeFiles(func(protocol.FileMeta) {
		coordCount++
	})
	defer unsubCoord()

	memberEvents := make(chan protocol.FileMeta, 8)
	unsubMember := member.SubscribeFiles(func(meta protocol.FileMeta) {
		memberEvents <- meta
	})
	defer unsubMember()

	orig := sampleFileMeta("movie.mp4", coordSelf.ID, 3)
	if err := coord.AnnounceFile(context.Background(), orig); err != nil {
		t.Fatalf("first AnnounceFile: %v", err)
	}

	select {
	case <-memberEvents:
	case <-time.After(2 * time.Second):
		t.Fatal("member did not receive the initial file announcement")
	}

	// Re-announce the exact same file from coordinator and from member.
	if err := coord.AnnounceFile(context.Background(), orig); err != nil {
		t.Fatalf("duplicate AnnounceFile (same ID): %v", err)
	}
	dupSameSHA := orig
	dupSameSHA.ID = "alternate-id-same-sha256"
	dupSameSHA.OwnerID = memberSelf.ID
	if err := member.AnnounceFile(context.Background(), dupSameSHA); err != nil {
		t.Fatalf("duplicate AnnounceFile (same SHA256): %v", err)
	}

	// Give the receive loop a brief moment to process any inbound envelopes.
	time.Sleep(25 * time.Millisecond)

	if coordCount != 1 {
		t.Fatalf("coordinator SubscribeFiles fired %d times; want 1", coordCount)
	}
	if len(memberEvents) != 0 {
		t.Fatalf("member SubscribeFiles received %d duplicate events; want 0", len(memberEvents))
	}
	if got := len(coord.Files()); got != 1 {
		t.Fatalf("coordinator catalog has %d entries; want 1", got)
	}
	if got := len(member.Files()); got != 1 {
		t.Fatalf("member catalog has %d entries; want 1", got)
	}
}

// TestFileCatalogSurvivesCoordinatorChange checks that the file catalog is
// replicated via PEER_LIST so that when the coordinator leaves or times out,
// the successor preserves the catalog and passes it to future newcomers.
func TestFileCatalogSurvivesCoordinatorChange(t *testing.T) {
	net, coordA, aSelf := newTestRoom(t, "room-failover")

	// File 1 is announced while coordA is alone in the room, so peerB can ONLY
	// learn about File 1 through the PEER_LIST sent during JoinRoom.
	file1 := sampleFileMeta("before-b-joined.iso", aSelf.ID, 3)
	if err := coordA.AnnounceFile(context.Background(), file1); err != nil {
		t.Fatalf("AnnounceFile 1: %v", err)
	}

	peerB, bSelf, _ := joinTestRoom(t, net, "room-failover")
	waitForFileCount(t, peerB, 1)

	// File 2 is announced while both coordA and peerB are in the room.
	file2 := sampleFileMeta("while-b-in-room.iso", aSelf.ID, 2)
	if err := coordA.AnnounceFile(context.Background(), file2); err != nil {
		t.Fatalf("AnnounceFile 2: %v", err)
	}
	waitForFileCount(t, peerB, 2)

	// 1. Graceful coordinator handoff: coordA leaves, peerB becomes coordinator.
	if err := coordA.LeaveRoom(context.Background()); err != nil {
		t.Fatalf("coordA LeaveRoom: %v", err)
	}
	waitForCoordinator(t, peerB, bSelf.ID)

	bFiles := peerB.Files()
	if len(bFiles) != 2 {
		t.Fatalf("new coordinator B has %d files; want 2", len(bFiles))
	}
	assertFileMetaEqual(t, bFiles[0], file1)
	assertFileMetaEqual(t, bFiles[1], file2)

	// A newcomer peerC joins under the new coordinator peerB and must receive
	// both files in peerB's PEER_LIST.
	peerC, cSelf, _ := joinTestRoom(t, net, "room-failover")
	cFiles := peerC.Files()
	if len(cFiles) != 2 {
		t.Fatalf("newcomer C received %d files from new coordinator B; want 2", len(cFiles))
	}
	assertFileMetaEqual(t, cFiles[0], file1)
	assertFileMetaEqual(t, cFiles[1], file2)

	// 2. Abrupt coordinator crash: peerB dies, peerC takes over on tick() and a
	// fourth peerD still gets the full catalog from peerC.
	if err := peerB.Close(); err != nil {
		t.Fatalf("close peerB: %v", err)
	}
	peerC.tick(context.Background())
	waitForCoordinator(t, peerC, cSelf.ID)

	peerD, _, _ := joinTestRoom(t, net, "room-failover")
	dFiles := peerD.Files()
	if len(dFiles) != 2 {
		t.Fatalf("newcomer D received %d files after second failover; want 2", len(dFiles))
	}
	assertFileMetaEqual(t, dFiles[0], file1)
	assertFileMetaEqual(t, dFiles[1], file2)
}

// TestSubscribePeersReportsJoinedLeftAndOffline checks that SubscribePeers
// emits typed joined, left and offline events as members enter, leave or time
// out.
func TestSubscribePeersReportsJoinedLeftAndOffline(t *testing.T) {
	net, coord, _ := newTestRoom(t, "room-peer-events")

	events := make(chan PeerEvent, 16)
	unsub := coord.SubscribePeers(func(ev PeerEvent) {
		events <- ev
	})
	defer unsub()

	awaitEvent := func(wantType PeerEventType, wantID string) {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case ev := <-events:
				if ev.Type == wantType && ev.Peer.ID == wantID {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for PeerEvent{Type:%q, Peer:%q}", wantType, wantID)
			}
		}
	}

	// 1. Peer B and Peer C join -> "joined".
	peerB, bSelf, _ := joinTestRoom(t, net, "room-peer-events")
	awaitEvent(PeerEventJoined, bSelf.ID)

	peerC, cSelf, _ := joinTestRoom(t, net, "room-peer-events")
	awaitEvent(PeerEventJoined, cSelf.ID)

	// 2. Peer B leaves gracefully -> "left".
	if err := peerB.LeaveRoom(context.Background()); err != nil {
		t.Fatalf("peerB LeaveRoom: %v", err)
	}
	awaitEvent(PeerEventLeft, bSelf.ID)

	// 3. Peer C crashes and coordinator probes on tick -> "offline".
	if err := peerC.Close(); err != nil {
		t.Fatalf("peerC Close: %v", err)
	}
	coord.tick(context.Background())
	awaitEvent(PeerEventOffline, cSelf.ID)
}
