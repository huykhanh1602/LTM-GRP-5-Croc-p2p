package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/huykhanh1602/croc-p2p/internal/p2p"
	"github.com/huykhanh1602/croc-p2p/internal/room"
)

func newTestApp(t *testing.T, net *room.LocalNetwork, addrs *p2p.AddrRegistry) *App {
	t.Helper()
	app := NewApp()
	app.ctx = context.Background()
	app.emitFn = func(string, any) {}
	app.nodeFactory = func(relay string) *p2p.Node {
		return p2p.NewNode(p2p.Config{
			RelayAddr: relay,
			Signaler:  net.Signaler(),
			Addrs:     addrs,
		})
	}
	t.Cleanup(func() {
		app.OnShutdown(context.Background())
	})
	return app
}

func TestAppMultiRoomLifecycleAndIsolation(t *testing.T) {
	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()
	app := newTestApp(t, net, addrs)

	// Create Room A and Room B simultaneously without closing Room A.
	stateA, err := app.CreateRoom("AAAAAA")
	if err != nil {
		t.Fatalf("CreateRoom A: %v", err)
	}
	stateB, err := app.CreateRoom("BBBBBB")
	if err != nil {
		t.Fatalf("CreateRoom B: %v", err)
	}

	rooms := app.ListRooms()
	if len(rooms) != 2 {
		t.Fatalf("ListRooms() len = %d; want 2", len(rooms))
	}
	if rooms[0].RoomID != stateA.RoomID || rooms[1].RoomID != stateB.RoomID {
		t.Fatalf("ListRooms() order = [%q %q]; want [%q %q]", rooms[0].RoomID, rooms[1].RoomID, stateA.RoomID, stateB.RoomID)
	}
	if now := app.RoomStateNow(); now.RoomID != stateB.RoomID {
		t.Fatalf("active room = %q; want %q", now.RoomID, stateB.RoomID)
	}

	// Share a distinct file in each room.
	dir := t.TempDir()
	fileA := filepath.Join(dir, "alpha.txt")
	fileB := filepath.Join(dir, "beta.txt")
	if err := os.WriteFile(fileA, []byte("hello from room A"), 0o644); err != nil {
		t.Fatalf("write fileA: %v", err)
	}
	if err := os.WriteFile(fileB, []byte("hello from room B"), 0o644); err != nil {
		t.Fatalf("write fileB: %v", err)
	}

	if _, err := app.ShareFile(stateA.RoomID, fileA); err != nil {
		t.Fatalf("ShareFile in room A: %v", err)
	}
	if _, err := app.ShareFile(stateB.RoomID, fileB); err != nil {
		t.Fatalf("ShareFile in room B: %v", err)
	}

	// Active room is B: ListFiles() and GetSwarmSnapshot() must show only beta.txt.
	if got := app.ListFiles(); len(got) != 1 || got[0].Name != "beta.txt" {
		t.Fatalf("active room B files = %+v; want [beta.txt]", got)
	}
	if snap := app.GetSwarmSnapshot(); snap.RoomID != stateB.RoomID || len(snap.Files) != 1 || snap.Files[0].Name != "beta.txt" {
		t.Fatalf("room B snapshot = %+v; want beta.txt in %q", snap, stateB.RoomID)
	}

	// Explicit GetFiles(roomA) works while room B is active.
	if got := app.GetFiles(stateA.RoomID); len(got) != 1 || got[0].Name != "alpha.txt" {
		t.Fatalf("GetFiles(roomA) = %+v; want [alpha.txt]", got)
	}

	// Switch to room A: UI state and snapshot must immediately reflect room A.
	switched, err := app.SwitchRoom(stateA.RoomID)
	if err != nil {
		t.Fatalf("SwitchRoom(A): %v", err)
	}
	if switched.RoomID != stateA.RoomID {
		t.Fatalf("switched roomID = %q; want %q", switched.RoomID, stateA.RoomID)
	}
	if got := app.ListFiles(); len(got) != 1 || got[0].Name != "alpha.txt" {
		t.Fatalf("active room A files = %+v; want [alpha.txt]", got)
	}

	// Leave active room A -> automatically falls back to room B.
	if err := app.LeaveRoom(stateA.RoomID); err != nil {
		t.Fatalf("LeaveRoom(A): %v", err)
	}
	if rooms := app.ListRooms(); len(rooms) != 1 || rooms[0].RoomID != stateB.RoomID {
		t.Fatalf("ListRooms() after leaving A = %+v; want [%q]", rooms, stateB.RoomID)
	}
	if now := app.RoomStateNow(); now.RoomID != stateB.RoomID {
		t.Fatalf("active room after leaving A = %q; want %q", now.RoomID, stateB.RoomID)
	}

	// Leave remaining room B -> empty state.
	if err := app.LeaveRoom(stateB.RoomID); err != nil {
		t.Fatalf("LeaveRoom(B): %v", err)
	}
	if rooms := app.ListRooms(); len(rooms) != 0 {
		t.Fatalf("ListRooms() after leaving B = %+v; want empty", rooms)
	}
	if now := app.RoomStateNow(); now.Phase != "empty" {
		t.Fatalf("RoomStateNow() after leaving all rooms = %+v; want phase=empty", now)
	}
}

func TestAppMultiRoomJoinWhileKeepingExistingRoom(t *testing.T) {
	net := room.NewLocalNetwork()
	addrs := p2p.NewAddrRegistry()

	coordApp := newTestApp(t, net, addrs)
	peerApp := newTestApp(t, net, addrs)

	// coordApp creates Room 1; peerApp creates Room 2 and then ALSO joins Room 1.
	room1, err := coordApp.CreateRoom("ROOM11")
	if err != nil {
		t.Fatalf("coordApp CreateRoom: %v", err)
	}
	room2, err := peerApp.CreateRoom("ROOM22")
	if err != nil {
		t.Fatalf("peerApp CreateRoom: %v", err)
	}
	joined1, err := peerApp.JoinRoom("ROOM11", "ROOM11")
	if err != nil {
		t.Fatalf("peerApp JoinRoom(ROOM11): %v", err)
	}

	if joined1.RoomID != room1.RoomID {
		t.Fatalf("joined RoomID = %q; want %q", joined1.RoomID, room1.RoomID)
	}
	if joined1.Role != "Peer" {
		t.Fatalf("joined Role = %q; want Peer", joined1.Role)
	}

	// peerApp must now be in both Room 2 (Coordinator) and Room 1 (Peer).
	rooms := peerApp.ListRooms()
	if len(rooms) != 2 {
		t.Fatalf("peerApp ListRooms() = %d; want 2", len(rooms))
	}
	if rooms[0].RoomID != room2.RoomID || rooms[0].Role != "Coordinator" {
		t.Fatalf("room 0 = %+v; want %q Coordinator", rooms[0], room2.RoomID)
	}
	if rooms[1].RoomID != room1.RoomID || rooms[1].Role != "Peer" {
		t.Fatalf("room 1 = %+v; want %q Peer", rooms[1], room1.RoomID)
	}
	if peers := peerApp.GetPeers(room1.RoomID); len(peers) != 2 {
		t.Fatalf("GetPeers(room1) len = %d; want 2", len(peers))
	}
	if peers := peerApp.GetPeers(room2.RoomID); len(peers) != 1 {
		t.Fatalf("GetPeers(room2) len = %d; want 1", len(peers))
	}
}
