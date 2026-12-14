## Tiếng Việt

# croc-p2p v1.0.6 — Pipeline 4 request/lane, transport pinning và khử bùng-nghẽn 4–5 giây (Windows)

Bản phát hành này loại bỏ chu kỳ dao động tốc độ **Send 4–5 giây** bằng cách
pipeline hoá nhiều request trên mỗi lane, giảm cấp phát bộ đệm lớn trong
`serveChunk`, cố định đường truyền (direct/relay) theo phiên và gộp khung ghi
relay thành một lần `Write` duy nhất.
**Chỉ phát hành bản Windows (amd64)** cho v1.0.6.

### Hiệu năng truyền mảnh

- **Pipeline depth 4 trên mỗi lane** — [`internal/p2p/node.go`](internal/p2p/node.go:136):
    - Thay khoá độc quyền depth-1 bằng `laneSession` ([`internal/p2p/node.go`](internal/p2p/node.go:177)):
      goroutine [`writeLoop()`](internal/p2p/node.go:213) ghi `ChunkRequest` liên tục,
      goroutine [`readLoop()`](internal/p2p/node.go:236) đọc response theo FIFO và
      trả về đúng waiter. Mỗi lane tối đa 4 request in-flight; wire frame giữ nguyên.
    - [`fetchChunk()`](internal/p2p/node.go:1002) tự redial một lần khi lane chết
      (ví dụ seeder đóng kết nối nhàn rỗi) thay vì tính lỗi cho peer.
    - [`serveChunk()`](internal/p2p/node.go:1227) đọc request bằng goroutine riêng
      và trả lời theo thứ tự, giữ lane luôn bận khi client pipeline.
- **Khử cấp phát 512 KiB lặp lại**:
    - [`ReadChunkInto()`](internal/chunker/swarm.go:297) + [`fileState.readChunk()`](internal/chunker/swarm.go:848)
      cho phép đọc chunk vào buffer tái sử dụng của `sync.Pool`.
    - [`wireFramePool`](internal/chunker/wire.go:66) tái sử dụng buffer frame trong
      [`WriteChunkData()`](internal/chunker/wire.go:84).
- **Tăng giới hạn in-flight/peer** — [`defaultPeerInflight = 16`](internal/chunker/swarm.go:45)
  (4 lane × 4 request/lane).
- **Giảm tranh chấp scheduler** — [`pickLocked()`](internal/chunker/scheduler.go:368)
  chụp snapshot bitfield một lần mỗi lần pick qua [`snapshotPeers()`](internal/chunker/swarm.go:912)
  và [`peerHasSnapshot()`](internal/chunker/scheduler.go:358), thay vì khoá
  `state.mu` cho từng cặp `need × peers`.

### Transport pinning & sửa nhịp dead-air 4.5 giây

- **Cố định đường truyền theo phiên** — [`GetPeerConnLane()`](internal/transport/nat.go:799)
  dùng [`pinChoice()`](internal/transport/nat.go:1425) / [`pinnedChoice()`](internal/transport/nat.go:1434):
  peer đã chốt `direct` hoặc `relay` thì mọi lane sau/redial dùng thẳng đường đó,
  không lặp lại vòng thử LAN + hole punch.
- **Giảm timeout đục lỗ** — [`defaultHolePunchTimeout = 2s`](internal/transport/nat.go:55).
- **Relay ghi gộp frame** — [`secureStream.Write()`](internal/transport/nat.go:1646)
  gộp header 4 byte + ciphertext thành một lần `Write` duy nhất, nên 1 chunk chỉ
  tạo 1 message croc; [`commStream.Write()`](internal/transport/nat.go:1514) được
  bảo vệ bằng mutex khi nhiều lane ghi đồng thời.
- **Deadline I/O cho frame** — [`WireTimeout = 15s`](internal/chunker/wire.go:35)
  được áp qua `SetReadDeadline` / `SetWriteDeadline` trên `peerConn`,
  `secureStream` và `commStream`, giúp lane tự phục hồi thay vì treo vô hạn.

### Kiểm thử

- [`TestLaneSessionPipelinesMultipleRequests`](internal/p2p/node_pipeline_test.go):
  server đọc đủ 4 request trước khi trả response (chứng minh pipeline, không deadlock depth-1).
- [`TestSecureStreamSingleWriteCoalescing`](internal/transport/secure_stream_test.go):
  xác nhận đúng 1 lần `Write` nền cho một frame.
- [`TestGetPeerConnLanePinsRelayForSession`](internal/transport/nat_pinning_test.go):
  chỉ một `PUNCH_SYN` cho cả 4 lane (relay pinned sau lane 0).
- `go test -race ./...`, `go vet ./...` và build đều đạt.

### Ghi chú nâng cấp

Không thay đổi phiên bản giao thức cơ bản (vẫn `0.1.0`), tương thích ngược.
Bản v1.0.6 **chỉ có gói Windows (amd64)**; Linux/macOS tạm chưa phát hành trong
phiên bản này. Chỉ cần thay binary bằng bản v1.0.6.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.6-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |

---

## English

# croc-p2p v1.0.6 — 4 requests/lane pipeline, transport pinning and the 4–5s burst fix (Windows)

This release removes the **4–5 second Send oscillation** by pipelining several
requests per lane, cutting repeated 512 KiB allocations in `serveChunk`, pinning
the direct/relay transport for the session and coalescing relay writes into a
single `Write`.
**v1.0.6 ships Windows (amd64) only.**

### Chunk-transfer performance

- **Pipeline depth 4 per lane** — [`internal/p2p/node.go`](internal/p2p/node.go:136):
    - Replaced the depth-1 exclusive gate with `laneSession` ([`internal/p2p/node.go`](internal/p2p/node.go:177)):
      [`writeLoop()`](internal/p2p/node.go:213) keeps sending `ChunkRequest`s while
      [`readLoop()`](internal/p2p/node.go:236) reads ordered responses and resolves the
      matching waiter FIFO. Each lane keeps up to 4 requests in flight; the wire frame is unchanged.
    - [`fetchChunk()`](internal/p2p/node.go:1002) transparently redials once when a lane
      dies (for example a seeder closing an idle stream) instead of penalising the peer.
    - [`serveChunk()`](internal/p2p/node.go:1227) decodes requests in a reader goroutine
      and answers in order, keeping the lane busy for pipelined clients.
- **Fewer repeated 512 KiB allocations**:
    - [`ReadChunkInto()`](internal/chunker/swarm.go:297) + [`fileState.readChunk()`](internal/chunker/swarm.go:848)
      read chunks into a reused `sync.Pool` buffer.
    - [`wireFramePool`](internal/chunker/wire.go:66) reuses the frame buffer inside
      [`WriteChunkData()`](internal/chunker/wire.go:84).
- **Higher per-peer in-flight limit** — [`defaultPeerInflight = 16`](internal/chunker/swarm.go:45)
  (4 lanes × 4 requests/lane).
- **Less scheduler contention** — [`pickLocked()`](internal/chunker/scheduler.go:368)
  snapshots peer bitfields once per pick via [`snapshotPeers()`](internal/chunker/swarm.go:912)
  and [`peerHasSnapshot()`](internal/chunker/scheduler.go:358), instead of locking
  `state.mu` for every `need × peers` pair.

### Transport pinning & 4.5s dead-air fix

- **Session transport pinning** — [`GetPeerConnLane()`](internal/transport/nat.go:799)
  uses [`pinChoice()`](internal/transport/nat.go:1425) / [`pinnedChoice()`](internal/transport/nat.go:1434):
  once a peer is pinned to `direct` or `relay`, later lanes/re-dials take that path directly
  and never rerun the LAN + hole-punch probe loop.
- **Shorter hole-punch timeout** — [`defaultHolePunchTimeout = 2s`](internal/transport/nat.go:55).
- **Coalesced relay writes** — [`secureStream.Write()`](internal/transport/nat.go:1646)
  puts the 4-byte length header and ciphertext in one buffer and calls `Write` once, so a
  512 KiB chunk is one croc message; [`commStream.Write()`](internal/transport/nat.go:1514)
  is serialized by a mutex when several lanes write at once.
- **Per-frame I/O deadlines** — [`WireTimeout = 15s`](internal/chunker/wire.go:35)
  is applied through `SetReadDeadline` / `SetWriteDeadline` on `peerConn`,
  `secureStream` and `commStream`, so a stuck lane recovers instead of hanging forever.

### Tests

- [`TestLaneSessionPipelinesMultipleRequests`](internal/p2p/node_pipeline_test.go):
  the server reads all 4 requests before any response (proves pipelining, no depth-1 deadlock).
- [`TestSecureStreamSingleWriteCoalescing`](internal/transport/secure_stream_test.go):
  verifies exactly one underlying `Write` per frame.
- [`TestGetPeerConnLanePinsRelayForSession`](internal/transport/nat_pinning_test.go):
  only one `PUNCH_SYN` across all 4 lanes (relay pinned after lane 0).
- `go test -race ./...`, `go vet ./...` and the build all pass.

### Upgrade notes

Base protocol version unchanged (still `0.1.0`), fully backward compatible.
v1.0.6 **ships a Windows (amd64) package only**; Linux/macOS are not published for
this version. Just replace the binary with v1.0.6.

### Assets

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.6-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
