package chunker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/bits-and-blooms/bitset"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

const (
	// maxAttemptsPerPeer is how many times one chunk may be requested from the
	// same peer before that peer is no longer asked for it.
	maxAttemptsPerPeer = 3

	// retryBackoff is added per failure of a chunk before it is requested again
	// (50ms, 100ms, ...), capped at maxRetryBackoff, so a transient error is not
	// retried within the same few milliseconds that caused it.
	retryBackoff    = 50 * time.Millisecond
	maxRetryBackoff = time.Second

	// maxConsecutiveFails drops a peer after this many failed requests in a row.
	maxConsecutiveFails = 4

	// pollInterval re-evaluates the schedule even when nothing signalled a change,
	// so a HAVE/BITFIELD update that arrives mid-download is picked up.
	pollInterval = 250 * time.Millisecond
)

// Download fetches every missing chunk of meta from the given sources.
//
// Scheduling:
//   - rarest-first: among missing chunks, the one owned by the fewest usable
//     peers is requested first, which spreads rare chunks before their only
//     owner leaves (ties are broken randomly);
//   - a chunk is only requested from a peer whose bitfield says it owns it (a
//     peer with no known bitfield is assumed to own everything);
//   - at most SetPeerInflight requests per peer and SetWorkers overall;
//   - a failed request is retried on another peer (or once more on the same
//     one); a peer that sends data that fails verification is dropped at once;
//   - every chunk is verified against meta.ChunkHashes before it is written.
//
// A chunk that no remaining peer can serve is skipped, the rest of the file is
// still downloaded, and Download then returns an error wrapping
// protocol.ErrChunkUnavailable. Progress is kept in the bitfield, so calling
// Download again (for example after a new peer joined the room) only fetches
// what is still missing.
func (m *Manager) Download(ctx context.Context, meta protocol.FileMeta, sources []protocol.PeerInfo) error {
	if len(sources) == 0 {
		return fmt.Errorf("chunker: no sources for %s: %w", meta.ID, protocol.ErrP2PUnavailable)
	}

	m.mu.RLock()
	fetch := m.fetch
	workers := m.workers
	perPeer := m.peerInflight
	roomID, selfID := m.roomID, m.selfID
	onHave := m.onHave
	m.mu.RUnlock()
	if fetch == nil {
		return fmt.Errorf("chunker: chunk fetcher not configured: %w", protocol.ErrNotImplemented)
	}
	if workers < 1 {
		workers = 1
	}
	if perPeer < 1 {
		perPeer = 1
	}

	state, err := m.ensureState(meta)
	if err != nil {
		return err
	}
	state.fileMu.RLock()
	readOnly := state.readOnly
	state.fileMu.RUnlock()
	if readOnly {
		return nil // we are the sharer and already own every chunk
	}

	sched := newScheduler(state, sources, selfID, perPeer)
	if len(sched.peers) == 0 {
		return fmt.Errorf("chunker: no usable sources for %s: %w", meta.ID, protocol.ErrP2PUnavailable)
	}
	remaining := sched.remaining()
	if remaining == 0 {
		return nil
	}
	if workers > remaining {
		workers = remaining
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		firstErr error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	fail := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	notifier := newHaveNotifier(onHave, workers*8)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				t, err := sched.next(runCtx)
				if err != nil {
					fail(err)
					return
				}
				if t == nil {
					return // nothing left to do
				}
				req := protocol.ChunkRequest{
					RoomID:      roomID,
					FileID:      meta.ID,
					Index:       t.index,
					RequesterID: selfID,
				}
				if err := runTask(runCtx, state, sched, t, fetch, req, notifier); err != nil {
					fail(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	notifier.close()

	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if count, first := sched.stuckSummary(); count > 0 {
		return fmt.Errorf("chunker: %d chunk(s) of %s have no source left (first: %d): %w", count, meta.ID, first, protocol.ErrChunkUnavailable)
	}
	if !m.IsComplete(meta.ID) {
		return fmt.Errorf("chunker: download of %s incomplete: %w", meta.ID, protocol.ErrFileIncomplete)
	}
	return nil
}

// haveEvent carries one onHave notification from a download worker to the
// notifier goroutine.
type haveEvent struct {
	fileID string
	index  uint32
}

// haveNotifier moves the onHave callback off the download workers. Workers
// enqueue without ever blocking; a single background goroutine invokes the
// callback so a slow (or network-bound) callback cannot stall the swarm.
type haveNotifier struct {
	ch chan haveEvent
	wg sync.WaitGroup
}

func newHaveNotifier(fn func(string, uint32), capacity int) *haveNotifier {
	if fn == nil {
		return nil
	}
	if capacity < 64 {
		capacity = 64
	}
	n := &haveNotifier{ch: make(chan haveEvent, capacity)}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for ev := range n.ch {
			fn(ev.fileID, ev.index)
		}
	}()
	return n
}

// notify hands an event to the notifier without blocking the caller. When the
// queue is saturated the event is dropped: onHave is only a hint and the next
// coalesced bitfield publication covers every stored chunk.
func (n *haveNotifier) notify(fileID string, index uint32) {
	if n == nil {
		return
	}
	select {
	case n.ch <- haveEvent{fileID: fileID, index: index}:
	default:
	}
}

// close drains queued notifications and waits for them to be delivered.
func (n *haveNotifier) close() {
	if n == nil {
		return
	}
	close(n.ch)
	n.wg.Wait()
}

// runTask performs one request. It returns an error only for conditions that
// must abort the whole download (cancellation, local disk failure); a peer
// problem is recorded in the scheduler and the chunk is rescheduled.
func runTask(ctx context.Context, state *fileState, sched *scheduler, t *task, fetch FetchFunc, req protocol.ChunkRequest, onHave *haveNotifier) error {
	chunk, err := fetch(ctx, t.peer.info, req)
	if ctx.Err() != nil {
		sched.abandon(t)
		return ctx.Err()
	}
	if err != nil {
		sched.failed(t, err, false)
		return nil
	}
	if chunk.FileID != "" && chunk.FileID != req.FileID {
		sched.failed(t, fmt.Errorf("chunk for file %q, asked for %q: %w", chunk.FileID, req.FileID, protocol.ErrInvalidMessage), true)
		return nil
	}
	// The hash comes from the sharer's FileMeta, never from the sending peer.
	if !state.verify(t.index, chunk.Data) {
		sched.failed(t, fmt.Errorf("chunk %d from %s: %w", t.index, t.peer.info.ID, protocol.ErrChunkHashMismatch), true)
		return nil
	}
	if err := state.writeChunk(t.index, chunk.Data); err != nil {
		sched.abandon(t)
		return err
	}
	sched.completed(t)
	onHave.notify(req.FileID, t.index)
	return nil
}

type dlPeer struct {
	info     protocol.PeerInfo
	inflight int
	fails    int // consecutive failures
	dead     bool
}

type task struct {
	index uint32
	peer  *dlPeer
}

// scheduler hands out (chunk, peer) pairs to download workers.
type scheduler struct {
	state      *fileState
	maxPerPeer int

	mu       sync.Mutex
	peers    []*dlPeer
	need     map[uint32]struct{}       // missing and not currently requested
	stuck    map[uint32]struct{}       // missing and no remaining peer can serve them
	inflight int                       // chunks currently being fetched
	attempts map[uint32]map[string]int // chunk -> peer id -> requests made
	failures map[uint32]int            // chunk -> failed requests so far
	retryAt  map[uint32]time.Time      // chunk -> earliest time to request it again
	changed  chan struct{}             // closed (and replaced) on every state change
}

func newScheduler(state *fileState, sources []protocol.PeerInfo, selfID string, maxPerPeer int) *scheduler {
	s := &scheduler{
		state:      state,
		maxPerPeer: maxPerPeer,
		need:       make(map[uint32]struct{}),
		stuck:      make(map[uint32]struct{}),
		attempts:   make(map[uint32]map[string]int),
		failures:   make(map[uint32]int),
		retryAt:    make(map[uint32]time.Time),
		changed:    make(chan struct{}),
	}

	seen := make(map[string]bool)
	for _, src := range sources {
		if src.ID == "" || src.ID == selfID || seen[src.ID] {
			continue
		}
		seen[src.ID] = true
		s.peers = append(s.peers, &dlPeer{info: src})
	}

	state.mu.Lock()
	for i := uint32(0); i < state.meta.NumChunks; i++ {
		if !state.bits.Test(uint(i)) {
			s.need[i] = struct{}{}
		}
	}
	state.mu.Unlock()
	return s
}

func (s *scheduler) remaining() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.need) + s.inflight
}

// stuckSummary reports how many chunks were given up on and the lowest index.
func (s *scheduler) stuckSummary() (count int, first uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for index := range s.stuck {
		if count == 0 || index < first {
			first = index
		}
		count++
	}
	return count, first
}

// next blocks until a chunk can be assigned and returns it. It returns
// (nil, nil) when there is nothing left to do (finished, or every remaining
// chunk is stuck) and a context error if ctx ends first.
func (s *scheduler) next(ctx context.Context) (*task, error) {
	for {
		s.mu.Lock()
		t, wait := s.pickLocked(time.Now())
		if t != nil {
			s.mu.Unlock()
			return t, nil
		}
		if len(s.need) == 0 && s.inflight == 0 {
			s.mu.Unlock()
			return nil, nil
		}
		changed := s.changed
		s.mu.Unlock()

		sleep := pollInterval
		if wait > 0 && wait < sleep {
			sleep = wait
		}
		timer := time.NewTimer(sleep)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// peerHasSnapshot reports whether a peer is believed to own index using a
// snapshot map produced by fileState.snapshotPeers. An unknown peer is absent
// from the map and therefore assumed to own every chunk, matching peerHas.
func peerHasSnapshot(snapshot map[string]*bitset.BitSet, peerID string, index uint32) bool {
	bs, ok := snapshot[peerID]
	if !ok {
		return true
	}
	return bs.Test(uint(index))
}

// pickLocked chooses the rarest missing chunk that some peer can serve right
// now. wait is how long until a chunk that is backing off becomes eligible.
func (s *scheduler) pickLocked(now time.Time) (t *task, wait time.Duration) {
	var (
		best      uint32
		bestPeer  *dlPeer
		bestAvail = int(^uint(0) >> 1)
		gaveUp    bool
	)
	// Snapshot every peer's bitfield once per pick instead of locking state.mu
	// for every (need chunk × peer) pair. On a large file the old code acquired
	// that lock thousands of times per scheduling decision, stalling all 16
	// workers contending on s.mu.
	peerBits := s.state.snapshotPeers()
	for index := range s.need {
		avail := 0
		var free *dlPeer
		for _, p := range s.peers {
			if p.dead || s.attempts[index][p.info.ID] >= maxAttemptsPerPeer || !peerHasSnapshot(peerBits, p.info.ID, index) {
				continue
			}
			avail++
			if p.inflight < s.maxPerPeer && (free == nil || p.inflight < free.inflight) {
				free = p
			}
		}
		if avail == 0 {
			// Nobody left can serve it. Park it instead of aborting so the rest
			// of the file still downloads.
			delete(s.need, index)
			s.stuck[index] = struct{}{}
			gaveUp = true
			continue
		}
		if until := s.retryAt[index]; now.Before(until) {
			if d := until.Sub(now); wait == 0 || d < wait {
				wait = d
			}
			continue
		}
		if free != nil && avail < bestAvail {
			best, bestPeer, bestAvail = index, free, avail
		}
	}
	if gaveUp {
		s.notifyLocked()
	}
	if bestPeer == nil {
		return nil, wait
	}

	delete(s.need, best)
	s.inflight++
	bestPeer.inflight++
	return &task{index: best, peer: bestPeer}, 0
}

// completed records a verified, stored chunk.
func (s *scheduler) completed(t *task) {
	s.mu.Lock()
	t.peer.inflight--
	t.peer.fails = 0
	s.inflight--
	s.notifyLocked()
	s.mu.Unlock()
}

// abandon returns a chunk to the pool without penalising the peer (used when the
// whole download is being aborted).
func (s *scheduler) abandon(t *task) {
	s.mu.Lock()
	t.peer.inflight--
	s.inflight--
	s.need[t.index] = struct{}{}
	s.notifyLocked()
	s.mu.Unlock()
}

// failed puts the chunk back and charges the peer. ban drops the peer outright
// (it sent data that cannot be right); otherwise it is dropped after repeated
// failures. A peer that says it lacks the chunk is simply not asked again for it.
func (s *scheduler) failed(t *task, err error, ban bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	t.peer.inflight--
	s.inflight--
	s.need[t.index] = struct{}{}

	byPeer := s.attempts[t.index]
	if byPeer == nil {
		byPeer = make(map[string]int)
		s.attempts[t.index] = byPeer
	}
	id := t.peer.info.ID
	switch {
	case ban:
		t.peer.dead = true
	case errors.Is(err, protocol.ErrChunkUnavailable):
		byPeer[id] = maxAttemptsPerPeer
	default:
		byPeer[id]++
		t.peer.fails++
		if t.peer.fails >= maxConsecutiveFails {
			t.peer.dead = true
		}
		s.failures[t.index]++
		backoff := retryBackoff * time.Duration(s.failures[t.index])
		if backoff > maxRetryBackoff {
			backoff = maxRetryBackoff
		}
		s.retryAt[t.index] = time.Now().Add(backoff)
	}
	s.notifyLocked()
}

// notifyLocked wakes every worker waiting in next. Caller holds s.mu.
func (s *scheduler) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}
