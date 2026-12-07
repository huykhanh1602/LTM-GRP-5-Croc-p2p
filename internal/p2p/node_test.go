package p2p

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/huykhanh1602/croc-p2p/internal/room"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// newTestNode builds a Node wired to an in-process signalling fabric so no
// network dial is ever attempted. Create/Join are not called, so the transport
// listener is never bound; only the pure bookkeeping helpers are exercised.
func newTestNode(t *testing.T) *Node {
	t.Helper()
	node := NewNode(Config{
		Signaler: room.NewLocalNetwork().Signaler(),
		Addrs:    NewAddrRegistry(),
	})
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func TestAddrRegistrySetGet(t *testing.T) {
	r := NewAddrRegistry()
	r.Set("peer-a", "10.0.0.1:1234")
	if got := r.Get("peer-a"); got != "10.0.0.1:1234" {
		t.Fatalf("Get(peer-a) = %q; want 10.0.0.1:1234", got)
	}
	if got := r.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q; want empty", got)
	}

	// Empty peer ID or address must be ignored, not stored.
	r.Set("", "1.2.3.4:5")
	r.Set("peer-b", "")
	if got := r.Get(""); got != "" {
		t.Fatalf("Get(empty) = %q; want empty", got)
	}
	if got := r.Get("peer-b"); got != "" {
		t.Fatalf("Get(peer-b) = %q; want empty (empty addr ignored)", got)
	}
}

func TestAddrRegistryNilSafe(t *testing.T) {
	var r *AddrRegistry
	// Must not panic on a nil registry.
	r.Set("peer", "1.2.3.4:5")
	if got := r.Get("peer"); got != "" {
		t.Fatalf("nil registry Get = %q; want empty", got)
	}
}

func TestWriteReadFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	want := chunkRequest{FileID: "file-1", Index: 7, RequesterID: "peer-x"}
	if err := writeFrame(&buf, want); err != nil {
		t.Fatalf("writeFrame: %v", err)
	}

	var got chunkRequest
	if err := readFrame(&buf, &got); err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if got != want {
		t.Fatalf("round trip = %+v; want %+v", got, want)
	}
}

func TestReadFrameRejectsInvalidSize(t *testing.T) {
	cases := map[string]uint32{
		"zero":       0,
		"too-large":  maxChunkFrame + 1,
	}
	for name, size := range cases {
		t.Run(name, func(t *testing.T) {
			var header [4]byte
			binary.BigEndian.PutUint32(header[:], size)
			err := readFrame(bytes.NewReader(header[:]), &chunkRequest{})
			if !errors.Is(err, protocol.ErrInvalidMessage) {
				t.Fatalf("readFrame(size=%d) err = %v; want protocol.ErrInvalidMessage", size, err)
			}
		})
	}
}

func TestReadFrameTruncated(t *testing.T) {
	// Header announces 8 bytes but the payload is truncated.
	var buf bytes.Buffer
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], 8)
	buf.Write(header[:])
	buf.WriteString("abc")
	if err := readFrame(&buf, &chunkRequest{}); err == nil {
		t.Fatal("readFrame on truncated payload = nil; want error")
	}
}

func TestNodeFileRegistry(t *testing.T) {
	n := newTestNode(t)

	mA := protocol.FileMeta{ID: "id-a", Name: "zebra.bin"}
	mB := protocol.FileMeta{ID: "id-b", Name: "alpha.bin"}
	n.storeFile(mA)
	n.storeFile(mB)
	// Empty ID must be ignored.
	n.storeFile(protocol.FileMeta{ID: "", Name: "ignored"})

	if got, ok := n.findFile("id-a"); !ok || got.Name != "zebra.bin" {
		t.Fatalf("findFile by id = %+v, %v; want zebra.bin", got, ok)
	}
	if got, ok := n.findFile("alpha.bin"); !ok || got.ID != "id-b" {
		t.Fatalf("findFile by name = %+v, %v; want id-b", got, ok)
	}
	if _, ok := n.findFile("missing"); ok {
		t.Fatal("findFile(missing) ok = true; want false")
	}

	files := n.Files()
	if len(files) != 2 {
		t.Fatalf("Files len = %d; want 2 (empty-id record dropped)", len(files))
	}
	if files[0].Name != "alpha.bin" || files[1].Name != "zebra.bin" {
		t.Fatalf("Files not sorted by name: %+v", files)
	}
}

func TestNodeHolders(t *testing.T) {
	n := newTestNode(t)

	n.markHolder("file-1", "peer-b")
	n.markHolder("file-1", "peer-a")
	n.markHolder("file-1", "peer-a") // duplicate must not create a second entry
	// Empty arguments must be ignored.
	n.markHolder("", "peer-x")
	n.markHolder("file-1", "")

	got := n.Holders("file-1")
	want := []string{"peer-a", "peer-b"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("Holders = %v; want %v (sorted, deduped)", got, want)
	}
	if len(n.Holders("unknown")) != 0 {
		t.Fatalf("Holders(unknown) = %v; want empty", n.Holders("unknown"))
	}
}

func TestNodeTransferStatsAreCopies(t *testing.T) {
	n := newTestNode(t)

	n.countFetch("peer-a")
	n.countFetch("peer-a")
	n.countFetch("peer-b")
	n.countServe("peer-c")

	fetched := n.FetchStats()
	if fetched["peer-a"] != 2 || fetched["peer-b"] != 1 {
		t.Fatalf("FetchStats = %v; want peer-a=2, peer-b=1", fetched)
	}
	served := n.ServedStats()
	if served["peer-c"] != 1 {
		t.Fatalf("ServedStats = %v; want peer-c=1", served)
	}

	// Mutating the returned maps must not affect the internal counters.
	fetched["peer-a"] = 100
	served["peer-c"] = 100
	if got := n.FetchStats()["peer-a"]; got != 2 {
		t.Fatalf("FetchStats after mutating copy = %d; want 2", got)
	}
	if got := n.ServedStats()["peer-c"]; got != 1 {
		t.Fatalf("ServedStats after mutating copy = %d; want 1", got)
	}
}

func TestNewNodeRelayModeSelection(t *testing.T) {
	// A nil Signaler selects relay mode (real croc control plane).
	relayNode := NewNode(Config{RelayAddr: "example.invalid:9009"})
	t.Cleanup(func() { _ = relayNode.Close() })
	if !relayNode.relayMode {
		t.Fatal("relayMode = false for nil Signaler; want true")
	}

	// An explicit Signaler keeps the in-process LocalNetwork path.
	localNode := newTestNode(t)
	if localNode.relayMode {
		t.Fatal("relayMode = true for explicit Signaler; want false")
	}
}

func TestNodeIdentityDefaults(t *testing.T) {
	n := newTestNode(t)
	if n.RoomID() != "" {
		t.Fatalf("RoomID before join = %q; want empty", n.RoomID())
	}
	if n.SelfID() != "" {
		t.Fatalf("SelfID before join = %q; want empty", n.SelfID())
	}
	if n.IsCoordinator() {
		t.Fatal("IsCoordinator before join = true; want false")
	}
	if n.SecurityFingerprint() != "" {
		t.Fatalf("SecurityFingerprint before join = %q; want empty", n.SecurityFingerprint())
	}
	if n.LocalAddr() != "" {
		t.Fatalf("LocalAddr before prepare = %q; want empty", n.LocalAddr())
	}
}

func TestNodeCloseIdempotent(t *testing.T) {
	n := NewNode(Config{Signaler: room.NewLocalNetwork().Signaler(), Addrs: NewAddrRegistry()})
	if err := n.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := n.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestChunkFrameSizeBound(t *testing.T) {
	// A payload whose JSON exceeds maxChunkFrame must be rejected without
	// writing a partial frame.
	huge := chunkResponse{Data: make([]byte, maxChunkFrame+16)}
	var buf bytes.Buffer
	err := writeFrame(&buf, huge)
	if !errors.Is(err, protocol.ErrInvalidMessage) {
		t.Fatalf("writeFrame(huge) err = %v; want protocol.ErrInvalidMessage", err)
	}
	if !strings.Contains(err.Error(), "invalid frame size") {
		t.Fatalf("writeFrame(huge) err = %q; want 'invalid frame size'", err.Error())
	}
	if buf.Len() != 0 {
		t.Fatalf("writeFrame wrote %d bytes for an oversized frame; want 0", buf.Len())
	}
}
