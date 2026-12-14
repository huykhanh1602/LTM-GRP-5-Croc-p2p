package p2p

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/huykhanh1602/croc-p2p/internal/chunker"
	"github.com/huykhanh1602/croc-p2p/pkg/protocol"
)

// pipePeerConn adapts a net.Pipe endpoint to protocol.PeerConn so laneSession
// can be exercised without a real QUIC or relay tunnel.
type pipePeerConn struct {
	net.Conn
	peerID  string
	relayed bool
}

func (p *pipePeerConn) PeerID() string { return p.peerID }
func (p *pipePeerConn) Addr() net.Addr { return p.Conn.RemoteAddr() }
func (p *pipePeerConn) Relayed() bool  { return p.relayed }

// TestLaneSessionPipelinesMultipleRequests proves that one lane keeps several
// requests in flight: the server reads all lanePipelineDepth requests before it
// writes any response. A stop-and-wait lane would deadlock after the first
// request, so this test fails immediately if depth-1 behaviour comes back.
func TestLaneSessionPipelinesMultipleRequests(t *testing.T) {
	clientRaw, serverRaw := net.Pipe()
	defer clientRaw.Close()
	defer serverRaw.Close()
	client := &pipePeerConn{Conn: clientRaw, peerID: "seeder"}
	server := &pipePeerConn{Conn: serverRaw, peerID: "leecher"}

	sess := newLaneSession(0, client)
	sess.start()
	defer sess.fail(io.ErrClosedPipe)

	const n = lanePipelineDepth
	serverErr := make(chan error, 1)
	serverGot := make(chan []uint32, 1)

	go func() {
		reader := bufio.NewReaderSize(server, chunker.WireBufferSize)
		writer := bufio.NewWriterSize(server, chunker.WireBufferSize)
		seen := make([]uint32, 0, n)
		for i := 0; i < n; i++ {
			msgType, payload, err := chunker.ReadChunkMessage(reader)
			if err != nil {
				serverErr <- err
				return
			}
			if msgType != chunker.WireTypeRequest {
				serverErr <- fmt.Errorf("msg type %d, want request", msgType)
				return
			}
			var req protocol.ChunkRequest
			if err := json.Unmarshal(payload, &req); err != nil {
				serverErr <- err
				return
			}
			seen = append(seen, req.Index)
		}
		serverGot <- seen
		for _, idx := range seen {
			data := []byte(fmt.Sprintf("chunk-%d", idx))
			sum := sha256.Sum256(data)
			resp := protocol.ChunkData{
				FileID: "file-1",
				Index:  idx,
				Data:   data,
				SHA256: hex.EncodeToString(sum[:]),
			}
			if err := chunker.WriteChunkData(writer, resp); err != nil {
				serverErr <- err
				return
			}
			if err := writer.Flush(); err != nil {
				serverErr <- err
				return
			}
		}
		serverErr <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		gotErr  error
		results = make([]string, n)
	)
	for i := 0; i < n; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := sess.roundTrip(ctx, protocol.ChunkRequest{FileID: "file-1", Index: uint32(i)})
			if err != nil {
				mu.Lock()
				if gotErr == nil {
					gotErr = err
				}
				mu.Unlock()
				return
			}
			mu.Lock()
			results[i] = string(resp.Data)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if gotErr != nil {
		t.Fatalf("roundTrip: %v", gotErr)
	}
	if err := <-serverErr; err != nil {
		t.Fatalf("server: %v", err)
	}
	seen := <-serverGot
	if len(seen) != n {
		t.Fatalf("server read %d requests before responding, want %d", len(seen), n)
	}
	for i := 0; i < n; i++ {
		want := fmt.Sprintf("chunk-%d", i)
		if results[i] != want {
			t.Errorf("request %d got %q, want %q", i, results[i], want)
		}
	}
}
