// Command croc-p2p-desktop exposes the croc-p2p swarm node to the Wails
// frontend.
//
// The App keeps one p2p.Node for the lifetime of a room, translates the
// room/chunker state into UI-friendly snapshots, and pushes them on two
// fixed cadences: every 150ms for transfer progress, every 500ms for the
// chunk bitfield map (only while a frontend is actually watching a file).
package main

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/logging"
	"github.com/huykhanh1602/croc-p2p/internal/p2p"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
	"github.com/wailsapp/wails/v2/pkg/runtime"
)

const (
	progressInterval = 150 * time.Millisecond
	chunkMapInterval = 500 * time.Millisecond
	codeAlphabet     = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
	codeLength       = 10
)

// PickedFile is one entry returned by the file picker.
type PickedFile struct {
	Path string `json:"path"`
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// RelayInfo describes the control-plane relay shown in the status bar.
type RelayInfo struct {
	Addr   string `json:"addr"`
	Online bool   `json:"online"`
	RTTMs  int64  `json:"rttMs"`
}

// RoomState is the session-level information (low update frequency).
type RoomState struct {
	RoomID        string `json:"roomID"`
	Code          string `json:"code"`
	SelfID        string `json:"selfID"`
	CoordinatorID string `json:"coordinatorID"`
	Role          string `json:"role"`
	Fingerprint   string `json:"fingerprint"`
	PeersOnline   int    `json:"peersOnline"`
	Phase         string `json:"phase"`
}

// FileRow is one row of the transfer table.
type FileRow struct {
	FileID      string  `json:"fileID"`
	Name        string  `json:"name"`
	Size        int64   `json:"size"`
	ChunkSize   int     `json:"chunkSize"`
	TotalChunks uint32  `json:"totalChunks"`
	OwnedChunks uint32  `json:"ownedChunks"`
	BytesDone   int64   `json:"bytesDone"`
	Status      string  `json:"status"`
	SHA256      string  `json:"sha256"`
	SavePath    string  `json:"savePath"`
	Error       string  `json:"error"`
	Peers       int     `json:"peers"`
	Seeds       int     `json:"seeds"`
	DownBps     float64 `json:"downBps"`
	UpBps       float64 `json:"upBps"`
	ETASeconds  int64   `json:"etaSeconds"`
}

// PeerRow is one row of the inspector Peers table, scoped to a file.
type PeerRow struct {
	FileID     string  `json:"fileID"`
	PeerID     string  `json:"peerID"`
	Name       string  `json:"name"`
	Role       string  `json:"role"`
	Addr       string  `json:"addr"`
	Status     string  `json:"status"`
	Owned      uint32  `json:"owned"`
	Total      uint32  `json:"total"`
	DownBps    float64 `json:"downBps"`
	UpBps      float64 `json:"upBps"`
	FailReason string  `json:"failReason"`
}

// GlobalStats is the aggregate bandwidth of the whole node.
type GlobalStats struct {
	DownBps float64 `json:"downBps"`
	UpBps   float64 `json:"upBps"`
	Peers   int     `json:"peers"`
}

// Snapshot is the payload of the `swarm:progress` event.
type Snapshot struct {
	Seq    uint64      `json:"seq"`
	Phase  string      `json:"phase"`
	Files  []FileRow   `json:"files"`
	Peers  []PeerRow   `json:"peers"`
	Global GlobalStats `json:"global"`
}

// ChunkMapEvent is the payload of the `swarm:chunkmap` event. Bits fields are
// bitset.MarshalBinary encodings, so Wails sends them base64-encoded.
type ChunkMapEvent struct {
	Seq       uint64         `json:"seq"`
	FileID    string         `json:"fileID"`
	Total     uint32         `json:"total"`
	ChunkSize int            `json:"chunkSize"`
	SelfBits  []byte         `json:"selfBits"`
	Peers     []ChunkMapPeer `json:"peers"`
}

// ChunkMapPeer is one peer's bitfield inside a ChunkMapEvent.
type ChunkMapPeer struct {
	PeerID string `json:"peerID"`
	Bits   []byte `json:"bits"`
}

type transferJob struct {
	fileID   string
	savePath string
	cancel   context.CancelFunc
	state    string // downloading | paused | error | completed
	err      string
}

// App is the Wails-bound application object.
type App struct {
	mu    sync.RWMutex
	ctx   context.Context
	node  *p2p.Node
	code  string
	room  RoomState
	jobs  map[string]*transferJob
	rates *rateMeter

	watchFileID string
	seq         uint64
	lastSession RoomState

	stopTicker context.CancelFunc
	trayStop   func()
	quitting   atomic.Bool

	hideWindow func(context.Context)
	showWindow func(context.Context)
	quitApp    func(context.Context)

	// Diffing state for peer/file events.
	knownPeers map[string]string // peerID -> status
	knownFiles map[string]bool
}

// NewApp returns an App ready to be bound to Wails.
func NewApp() *App {
	if err := logging.Init("log.txt"); err != nil {
		fmt.Fprintf(os.Stderr, "croc-p2p: open log.txt: %v\n", err)
	}
	logging.Infof("desktop: croc-p2p desktop app starting (relay=%s)", relayAddr())
	return &App{
		jobs:       make(map[string]*transferJob),
		rates:      newRateMeter(),
		knownPeers: make(map[string]string),
		knownFiles: make(map[string]bool),
		hideWindow: runtime.WindowHide,
		showWindow: runtime.WindowShow,
		quitApp:    runtime.Quit,
	}
}

// ---------------------------------------------------------------------------
// Wails lifecycle
// ---------------------------------------------------------------------------

// OnStartup stores the Wails context, starts the system tray, and starts the
// two emit tickers.
func (a *App) OnStartup(ctx context.Context) {
	a.mu.Lock()
	a.ctx = ctx
	tickCtx, cancel := context.WithCancel(ctx)
	a.stopTicker = cancel
	a.mu.Unlock()

	stopTray := startSystemTray(a.ShowWindow, a.QuitApp)
	a.mu.Lock()
	a.trayStop = stopTray
	a.mu.Unlock()

	logging.Infof("desktop: app startup")
	go a.progressLoop(tickCtx)
	go a.chunkMapLoop(tickCtx)
	a.emit("relay:status", RelayInfo{Addr: relayAddr(), Online: true, RTTMs: 0})
}

// OnBeforeClose intercepts the window close button (X) and hides the window to
// the system tray instead of exiting, keeping room connections and seeding
// running in the background.
func (a *App) OnBeforeClose(ctx context.Context) bool {
	if a.quitting.Load() {
		return false
	}
	logging.Infof("desktop: hiding window to system tray")
	a.mu.RLock()
	hide := a.hideWindow
	a.mu.RUnlock()
	if hide != nil {
		hide(ctx)
	}
	return true
}

// ShowWindow restores the application window from the system tray.
func (a *App) ShowWindow() {
	a.mu.RLock()
	ctx := a.ctx
	show := a.showWindow
	a.mu.RUnlock()
	if ctx != nil && show != nil {
		show(ctx)
	}
}

// QuitApp leaves any active room, removes the system tray icon, and exits.
func (a *App) QuitApp() {
	if !a.quitting.CompareAndSwap(false, true) {
		return
	}
	logging.Infof("desktop: quitting application from system tray")
	_ = a.LeaveRoom()

	a.mu.Lock()
	stopTray := a.trayStop
	a.trayStop = nil
	ctx := a.ctx
	quit := a.quitApp
	a.mu.Unlock()

	if stopTray != nil {
		stopTray()
	}
	if ctx != nil && quit != nil {
		quit(ctx)
	}
}

// OnShutdown tears down the node, stops the tray, and stops the tickers.
func (a *App) OnShutdown(_ context.Context) {
	logging.Infof("desktop: app shutdown")
	a.mu.Lock()
	if a.stopTicker != nil {
		a.stopTicker()
	}
	stopTray := a.trayStop
	a.trayStop = nil
	node := a.node
	a.node = nil
	a.mu.Unlock()
	if stopTray != nil {
		stopTray()
	}
	if node != nil {
		_ = node.Close()
	}
	_ = logging.Close()
}

// ---------------------------------------------------------------------------
// Bindings: room lifecycle
// ---------------------------------------------------------------------------

// GenerateRoomCode returns a fresh shareable PAKE room code.
func (a *App) GenerateRoomCode() (string, error) {
	return newRoomCode()
}

// CreateRoom creates a room and becomes its first coordinator. An empty code
// makes the backend generate one.
func (a *App) CreateRoom(code string) (RoomState, error) {
	code = normalizeCode(code)
	if code == "" {
		generated, err := newRoomCode()
		if err != nil {
			return RoomState{}, err
		}
		code = generated
	}
	return a.startSession(code, true)
}

// JoinRoom joins an existing room through the PAKE handshake.
func (a *App) JoinRoom(code, secret string) (RoomState, error) {
	code = normalizeCode(code)
	if code == "" {
		return RoomState{}, errors.New("mã phòng không hợp lệ")
	}
	if strings.TrimSpace(secret) == "" {
		secret = code
	}
	_ = secret // the room secret is the code itself in this build
	return a.startSession(code, false)
}

func (a *App) startSession(code string, create bool) (RoomState, error) {
	if a.ctx == nil {
		return RoomState{}, errors.New("ứng dụng chưa sẵn sàng")
	}
	a.mu.Lock()
	old := a.node
	a.node = nil
	a.mu.Unlock()
	if old != nil {
		_ = old.Leave(context.Background())
		_ = old.Close()
	}

	node := p2p.NewNode(p2p.Config{RelayAddr: relayAddr()})
	roomID := "croc-" + strings.ToLower(code)
	secret := code

	var err error
	if create {
		_, err = node.Create(a.ctx, roomID, secret)
	} else {
		_, _, err = node.Join(a.ctx, roomID, secret)
	}
	if err != nil {
		_ = node.Close()
		return RoomState{}, fmt.Errorf("không thể %s phòng: %w", map[bool]string{true: "tạo", false: "vào"}[create], err)
	}

	a.mu.Lock()
	a.node = node
	a.code = code
	a.jobs = make(map[string]*transferJob)
	a.knownPeers = make(map[string]string)
	a.knownFiles = make(map[string]bool)
	a.rates = newRateMeter()
	state := RoomState{
		RoomID:      node.RoomID(),
		Code:        code,
		SelfID:      node.SelfID(),
		Fingerprint: node.SecurityFingerprint(),
		Role:        roleOf(node.IsCoordinator()),
		PeersOnline: len(node.Peers()),
		Phase:       "room-open",
	}
	if coord, ok := node.Coordinator(); ok {
		state.CoordinatorID = coord.ID
	}
	a.room = state
	a.mu.Unlock()

	a.emit("session:state", state)
	return state, nil
}

// LeaveRoom leaves the room and closes the node.
func (a *App) LeaveRoom() error {
	a.mu.Lock()
	node := a.node
	a.node = nil
	a.mu.Unlock()
	if node == nil {
		return nil
	}
	err := node.Leave(context.Background())
	_ = node.Close()
	a.emit("session:state", RoomState{Phase: "empty"})
	if err != nil {
		return err
	}
	return nil
}

// RoomStateNow returns the current session state (used when the UI mounts).
func (a *App) RoomStateNow() RoomState {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.node == nil {
		return RoomState{Phase: "empty"}
	}
	return a.room
}

// ---------------------------------------------------------------------------
// Bindings: files
// ---------------------------------------------------------------------------

// PickFiles opens the native multi-file picker.
func (a *App) PickFiles() ([]PickedFile, error) {
	paths, err := runtime.OpenMultipleFilesDialog(a.ctx, runtime.OpenDialogOptions{
		Title: "Chọn tệp để chia sẻ",
	})
	if err != nil {
		return nil, err
	}
	out := make([]PickedFile, 0, len(paths))
	for _, path := range paths {
		info, statErr := os.Stat(path)
		if statErr != nil {
			continue
		}
		out = append(out, PickedFile{Path: path, Name: filepath.Base(path), Size: info.Size()})
	}
	return out, nil
}

// PickSaveDir opens the native directory picker.
func (a *App) PickSaveDir() (string, error) {
	return runtime.OpenDirectoryDialog(a.ctx, runtime.OpenDialogOptions{Title: "Chọn thư mục lưu"})
}

// ShareFiles hashes, announces and seeds every path.
func (a *App) ShareFiles(paths []string) ([]protocol.FileMeta, error) {
	node := a.currentNode()
	if node == nil {
		return nil, errors.New("chưa tham gia phòng")
	}
	metas := make([]protocol.FileMeta, 0, len(paths))
	for _, path := range paths {
		meta, err := node.Share(a.ctx, path)
		if err != nil {
			return metas, fmt.Errorf("chia sẻ %s: %w", filepath.Base(path), err)
		}
		metas = append(metas, meta)
		a.emit("file:announce", meta)
	}
	return metas, nil
}

// ListFiles returns the announced files.
func (a *App) ListFiles() []protocol.FileMeta {
	if node := a.currentNode(); node != nil {
		return node.Files()
	}
	return nil
}

// ListPeers returns the room roster.
func (a *App) ListPeers() []protocol.PeerInfo {
	if node := a.currentNode(); node != nil {
		return node.Peers()
	}
	return nil
}

// ---------------------------------------------------------------------------
// Bindings: transfers
// ---------------------------------------------------------------------------

// StartDownload starts (or resumes) a swarm download into saveDir.
func (a *App) StartDownload(fileID, saveDir string) (string, error) {
	node := a.currentNode()
	if node == nil {
		return "", errors.New("chưa tham gia phòng")
	}
	meta, ok := findFile(node.Files(), fileID)
	if !ok {
		return "", fmt.Errorf("không tìm thấy tệp %q", fileID)
	}
	if saveDir == "" {
		saveDir = defaultSaveDir()
	}
	outPath := filepath.Join(saveDir, meta.Name)

	ctx, cancel := context.WithCancel(a.ctx)
	job := &transferJob{fileID: meta.ID, savePath: outPath, cancel: cancel, state: "downloading"}

	a.mu.Lock()
	if old, exists := a.jobs[meta.ID]; exists && old.cancel != nil {
		old.cancel()
	}
	a.jobs[meta.ID] = job
	a.mu.Unlock()

	go func() {
		_, err := node.Download(ctx, meta.ID, outPath)
		a.finishJob(meta, job, err)
	}()
	return meta.ID, nil
}

// PauseDownload cancels the running job but keeps the chunk bitfield, so a
// later StartDownload only fetches the missing chunks.
func (a *App) PauseDownload(fileID string) error {
	a.mu.Lock()
	job, ok := a.jobs[fileID]
	if ok && job.state == "downloading" {
		job.state = "paused"
		job.cancel()
	}
	a.mu.Unlock()
	if !ok {
		return errors.New("không có tiến trình để tạm dừng")
	}
	return nil
}

// CancelDownload cancels the job and deletes the partial file.
func (a *App) CancelDownload(fileID string) error {
	a.mu.Lock()
	job, ok := a.jobs[fileID]
	delete(a.jobs, fileID)
	a.mu.Unlock()
	if ok && job.cancel != nil {
		job.cancel()
	}
	if node := a.currentNode(); node != nil {
		_ = node.Forget(fileID)
	}
	return nil
}

// RemoveTransfer drops a finished transfer from the list.
func (a *App) RemoveTransfer(fileID string) error {
	_ = a.CancelDownload(fileID)
	return nil
}

func (a *App) finishJob(meta protocol.FileMeta, job *transferJob, err error) {
	a.mu.Lock()
	current, ok := a.jobs[meta.ID]
	if !ok || current != job {
		a.mu.Unlock()
		return // superseded or cancelled
	}
	switch {
	case job.state == "paused":
		a.mu.Unlock()
		return
	case err == nil:
		job.state = "completed"
		a.mu.Unlock()
		a.emit("transfer:done", map[string]any{"fileID": meta.ID, "path": job.savePath, "sha256": meta.SHA256})
	case errors.Is(err, context.Canceled):
		delete(a.jobs, meta.ID)
		a.mu.Unlock()
		a.emit("transfer:cancelled", map[string]any{"fileID": meta.ID})
	default:
		job.state = "error"
		job.err = err.Error()
		a.mu.Unlock()
		a.emit("transfer:error", map[string]any{"fileID": meta.ID, "message": job.err})
	}
}

// ---------------------------------------------------------------------------
// Bindings: inspector helpers
// ---------------------------------------------------------------------------

// WatchChunks asks the backend to stream the bitfield map of fileID at 500ms.
func (a *App) WatchChunks(fileID string) error {
	a.mu.Lock()
	a.watchFileID = fileID
	a.mu.Unlock()
	a.emitChunkMap()
	return nil
}

// UnwatchChunks stops the chunk map stream.
func (a *App) UnwatchChunks() {
	a.mu.Lock()
	a.watchFileID = ""
	a.mu.Unlock()
}

// GetSwarmSnapshot builds the same payload the 150ms ticker emits.
func (a *App) GetSwarmSnapshot() Snapshot {
	return a.buildSnapshot()
}

// GetRelayInfo returns the relay used by the control plane.
func (a *App) GetRelayInfo() RelayInfo {
	return RelayInfo{Addr: relayAddr(), Online: a.currentNode() != nil, RTTMs: 0}
}

// OpenInFolder reveals a file in the OS file manager.
func (a *App) OpenInFolder(path string) error {
	if path == "" {
		return errors.New("đường dẫn rỗng")
	}
	dir := filepath.Dir(path)
	if _, err := os.Stat(path); err != nil {
		dir = path
	}
	return exec.Command("explorer", dir).Start()
}

// CopyText puts text on the clipboard through the Wails runtime.
func (a *App) CopyText(text string) {
	runtime.ClipboardSetText(a.ctx, text)
}

// ---------------------------------------------------------------------------
// Tickers
// ---------------------------------------------------------------------------

func (a *App) progressLoop(ctx context.Context) {
	ticker := time.NewTicker(progressInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if a.currentNode() == nil {
				continue
			}
			a.emit("swarm:progress", a.buildSnapshot())
		}
	}
}

func (a *App) chunkMapLoop(ctx context.Context) {
	ticker := time.NewTicker(chunkMapInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.mu.RLock()
			watching := a.watchFileID
			a.mu.RUnlock()
			if watching == "" || a.currentNode() == nil {
				continue
			}
			a.emitChunkMap()
		}
	}
}

func (a *App) emitChunkMap() {
	node := a.currentNode()
	if node == nil {
		return
	}
	a.mu.Lock()
	fileID := a.watchFileID
	a.seq++
	seq := a.seq
	a.mu.Unlock()
	if fileID == "" {
		return
	}

	event := ChunkMapEvent{Seq: seq, FileID: fileID}
	if cm, err := node.ChunkMap(fileID); err == nil {
		event.Total = cm.Total
		event.ChunkSize = cm.ChunkSize
		event.SelfBits = cm.SelfBits
		event.Peers = make([]ChunkMapPeer, 0, len(cm.Peers))
		for _, peer := range cm.Peers {
			event.Peers = append(event.Peers, ChunkMapPeer{PeerID: peer.PeerID, Bits: peer.Bits})
		}
	} else if meta, ok := findFile(node.Files(), fileID); ok {
		event.Total = meta.NumChunks
		event.ChunkSize = meta.ChunkSize
	}
	a.emit("swarm:chunkmap", event)
}

// ---------------------------------------------------------------------------
// Snapshot building
// ---------------------------------------------------------------------------

func (a *App) buildSnapshot() Snapshot {
	snap := Snapshot{}
	node := a.currentNode()
	if node == nil {
		return snap
	}

	a.mu.Lock()
	a.seq++
	snap.Seq = a.seq
	a.mu.Unlock()

	metas := node.Files()
	selfID := node.SelfID()
	peers := node.Peers()
	selfPeers := make(map[string]protocol.PeerInfo, len(peers))
	for _, peer := range peers {
		selfPeers[peer.ID] = peer
	}

	now := time.Now()
	a.mu.Lock()
	jobs := make(map[string]*transferJob, len(a.jobs))
	for id, job := range a.jobs {
		jobs[id] = job
	}
	downRates, upRates := a.rates.update(now, node, metas)
	eventPeers := make(map[string]string, len(peers))
	for _, peer := range peers {
		eventPeers[peer.ID] = string(peer.Status)
	}
	newFiles := make([]protocol.FileMeta, 0, len(metas))
	for _, meta := range metas {
		if !a.knownFiles[meta.ID] {
			a.knownFiles[meta.ID] = true
			newFiles = append(newFiles, meta)
		}
	}
	gonePeers := make([]string, 0)
	for id := range a.knownPeers {
		if _, ok := eventPeers[id]; !ok {
			gonePeers = append(gonePeers, id)
		}
	}
	newPeers := make([]protocol.PeerInfo, 0)
	for _, peer := range peers {
		if _, ok := a.knownPeers[peer.ID]; !ok {
			newPeers = append(newPeers, peer)
		}
	}
	a.knownPeers = eventPeers
	a.mu.Unlock()

	for _, peer := range newPeers {
		a.emit("peer:event", map[string]any{"type": "joined", "peer": peer})
	}
	for _, id := range gonePeers {
		a.emit("peer:event", map[string]any{"type": "left", "peer": protocol.PeerInfo{ID: id}})
	}
	for _, meta := range newFiles {
		a.emit("file:announce", meta)
	}

	snap.Files = make([]FileRow, 0, len(metas))
	peerRows := make([]PeerRow, 0, len(metas)*len(peers))

	for _, meta := range metas {
		row := FileRow{
			FileID:      meta.ID,
			Name:        meta.Name,
			Size:        meta.Size,
			ChunkSize:   meta.ChunkSize,
			TotalChunks: meta.NumChunks,
			SHA256:      meta.SHA256,
			ETASeconds:  -1,
		}
		stats, err := node.ChunkStats(meta.ID)
		if err == nil {
			row.TotalChunks = stats.Total
			row.OwnedChunks = stats.Owned
			row.BytesDone = stats.BytesDone
			if stats.ChunkSize > 0 {
				row.ChunkSize = stats.ChunkSize
			}
		}
		job := jobs[meta.ID]
		if job != nil {
			row.SavePath = job.savePath
			row.Status = job.state
			row.Error = job.err
			if job.state == "error" {
				row.Status = "error"
			}
		} else if stats.Full() {
			if stats.Shared {
				row.Status = "seeding"
			} else {
				row.Status = "completed"
			}
		} else {
			row.Status = "announced"
		}
		if row.BytesDone == 0 && stats.Full() {
			row.BytesDone = meta.Size
		}
		row.DownBps = downRates[meta.ID]
		row.UpBps = upRates[meta.ID]

		if peersOwned, err := node.PeerChunkCounts(meta.ID); err == nil {
			for peerID, owned := range peersOwned {
				if peerID == selfID {
					continue
				}
				row.Peers++
				if owned >= row.TotalChunks && row.TotalChunks > 0 {
					row.Seeds++
				}
				peerRows = append(peerRows, a.peerRow(meta, peerID, owned, selfPeers))
			}
		}
		// Self row keeps the table honest about our own contribution.
		peerRows = append(peerRows, PeerRow{
			FileID:  meta.ID,
			PeerID:  selfID,
			Name:    "Bạn",
			Role:    roleOf(node.IsCoordinator()),
			Status:  "connected",
			Owned:   row.OwnedChunks,
			Total:   row.TotalChunks,
			DownBps: row.DownBps,
			UpBps:   row.UpBps,
		})

		if row.DownBps > 1 && row.Size > row.BytesDone {
			row.ETASeconds = int64(float64(row.Size-row.BytesDone) / row.DownBps)
		}
		snap.Files = append(snap.Files, row)
	}

	sort.Slice(snap.Files, func(i, j int) bool { return snap.Files[i].Name < snap.Files[j].Name })
	sort.Slice(peerRows, func(i, j int) bool {
		if peerRows[i].FileID != peerRows[j].FileID {
			return peerRows[i].FileID < peerRows[j].FileID
		}
		return peerRows[i].PeerID < peerRows[j].PeerID
	})
	snap.Peers = peerRows

	phase := "room-open"
	active := 0
	for _, row := range snap.Files {
		if row.Status == "downloading" || row.Status == "paused" || row.Status == "error" {
			active++
		}
		snap.Global.DownBps += row.DownBps
		snap.Global.UpBps += row.UpBps
	}
	if active > 0 {
		phase = "transferring"
	}
	snap.Global.Peers = len(peers)
	snap.Phase = phase

	a.mu.Lock()
	a.room.Phase = phase
	a.room.PeersOnline = len(peers)
	if coord, ok := node.Coordinator(); ok {
		a.room.CoordinatorID = coord.ID
	}
	session := a.room
	changed := session != a.lastSession
	a.lastSession = session
	a.mu.Unlock()
	// Session state changes rarely; emitting it on every 150ms tick would make
	// the sidebar re-render for no reason.
	if changed {
		a.emit("session:state", session)
	}
	return snap
}

func (a *App) peerRow(meta protocol.FileMeta, peerID string, owned uint32, peers map[string]protocol.PeerInfo) PeerRow {
	row := PeerRow{
		FileID: meta.ID,
		PeerID: peerID,
		Name:   shortID(peerID),
		Total:  meta.NumChunks,
		Owned:  owned,
		Status: "connected",
	}
	if peer, ok := peers[peerID]; ok {
		if peer.Name != "" {
			row.Name = peer.Name
		}
		row.Addr = peer.Addr
		if peer.LocalAddr != "" {
			row.Addr = peer.LocalAddr
		}
		row.Status = string(peer.Status)
		if peer.Coordinator {
			row.Role = "Coordinator"
		}
	}
	if row.Role == "" {
		if row.Total > 0 && row.Owned >= row.Total {
			row.Role = "Seeder"
		} else {
			row.Role = "Leecher"
		}
	}
	row.DownBps = a.rates.peerDown(peerID)
	row.UpBps = a.rates.peerUp(peerID)
	return row
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func (a *App) currentNode() *p2p.Node {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.node
}

func (a *App) emit(name string, payload any) {
	a.mu.RLock()
	ctx := a.ctx
	a.mu.RUnlock()
	if ctx == nil {
		return
	}
	runtime.EventsEmit(ctx, name, payload)
}

func relayAddr() string {
	if addr := strings.TrimSpace(os.Getenv("CROC_P2P_RELAY")); addr != "" {
		return addr
	}
	return protocol.DefaultRelay
}

func defaultSaveDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return filepath.Join(os.TempDir(), "croc-p2p")
	}
	return filepath.Join(home, "Downloads", "croc-p2p")
}

func findFile(files []protocol.FileMeta, ref string) (protocol.FileMeta, bool) {
	for _, meta := range files {
		if meta.ID == ref {
			return meta, true
		}
	}
	for _, meta := range files {
		if meta.Name == ref {
			return meta, true
		}
	}
	return protocol.FileMeta{}, false
}

func roleOf(coordinator bool) string {
	if coordinator {
		return "Coordinator"
	}
	return "Peer"
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:4] + "…" + id[len(id)-4:]
}

func normalizeCode(code string) string {
	code = strings.ToUpper(code)
	var b strings.Builder
	for _, r := range code {
		if strings.ContainsRune(codeAlphabet, r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func newRoomCode() (string, error) {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("tạo mã phòng: %w", err)
	}
	encoded := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(buf)
	var b strings.Builder
	for i := 0; i < codeLength; i++ {
		b.WriteByte(encoded[i])
	}
	return b.String(), nil
}

// ---------------------------------------------------------------------------
// Rate meter
// ---------------------------------------------------------------------------

type rateMeter struct {
	last        time.Time
	lastBytes   map[string]int64
	lastFetched map[string]int
	lastServed  map[string]int
	down        map[string]float64
	up          map[string]float64
	peerDownMap map[string]float64
	peerUpMap   map[string]float64
	chunkSize   int64
}

func newRateMeter() *rateMeter {
	return &rateMeter{
		lastBytes:   make(map[string]int64),
		lastFetched: make(map[string]int),
		lastServed:  make(map[string]int),
		down:        make(map[string]float64),
		up:          make(map[string]float64),
		peerDownMap: make(map[string]float64),
		peerUpMap:   make(map[string]float64),
		chunkSize:   int64(protocol.ChunkSize),
	}
}

// update recomputes bytes/second for every file and peer. It returns the
// per-file download and upload rates.
func (r *rateMeter) update(now time.Time, node *p2p.Node, metas []protocol.FileMeta) (map[string]float64, map[string]float64) {
	if r.last.IsZero() || now.Sub(r.last) < 50*time.Millisecond {
		r.last = now
		return r.down, r.up
	}
	dt := now.Sub(r.last).Seconds()
	r.last = now

	fetched, served := node.TransferStats()
	for _, meta := range metas {
		stats, err := node.ChunkStats(meta.ID)
		if err != nil {
			continue
		}
		prev := r.lastBytes[meta.ID]
		delta := stats.BytesDone - prev
		if delta < 0 {
			delta = 0
		}
		r.lastBytes[meta.ID] = stats.BytesDone
		r.down[meta.ID] = float64(delta) / dt
		if meta.ChunkSize > 0 {
			r.chunkSize = int64(meta.ChunkSize)
		}
	}

	for peerID, count := range fetched {
		prev := r.lastFetched[peerID]
		if count > prev {
			r.peerDownMap[peerID] = float64(count-prev) * float64(r.chunkSize) / dt
		} else {
			r.peerDownMap[peerID] = 0
		}
		r.lastFetched[peerID] = count
	}
	upByFile := make(map[string]float64, len(metas))
	for peerID, count := range served {
		prev := r.lastServed[peerID]
		if count > prev {
			r.peerUpMap[peerID] = float64(count-prev) * float64(r.chunkSize) / dt
		} else {
			r.peerUpMap[peerID] = 0
		}
		r.lastServed[peerID] = count
	}
	// Distribute the upload rate evenly across the files this node holds; the
	// per-chunk request protocol does not tag responses with a file, and a
	// split is more truthful than showing 0 everywhere.
	if len(metas) > 0 {
		var total float64
		for _, rate := range r.peerUpMap {
			total += rate
		}
		share := total / float64(len(metas))
		for _, meta := range metas {
			upByFile[meta.ID] = share
		}
	}
	r.up = upByFile
	return r.down, r.up
}

func (r *rateMeter) peerDown(peerID string) float64 { return r.peerDownMap[peerID] }
func (r *rateMeter) peerUp(peerID string) float64   { return r.peerUpMap[peerID] }
