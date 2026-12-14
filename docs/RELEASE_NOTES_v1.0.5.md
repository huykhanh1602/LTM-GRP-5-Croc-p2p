## Tiếng Việt

# croc-p2p v1.0.5 — Đa luồng 4 lane/peer, framing nhị phân và sửa lỗi QUIC Hole Punching (Windows)

Bản phát hành này tập trung vào **độ ổn định kết nối trực tiếp** và **thông lượng
truyền mảnh**: sửa lỗi QUIC hole punching, mở song song 4 lane dữ liệu cho mỗi peer,
bỏ JSON/base64 cho Chunk Data và chuyển `onHave` sang cơ chế debounce bất đồng bộ.
**Chỉ phát hành bản Windows (amd64)** cho v1.0.5.

### Sửa lỗi

- **QUIC Hole Punching** — [`prepareTransport()`](internal/p2p/node.go:251): khám phá
  STUN trên **chính shared UDP socket** trước khi khởi tạo `quic.Transport` /
  `Listen()`, nên `peer.Addr` quảng bá đúng port mà socket QUIC đang lắng nghe.
  Bổ sung [`natKeepaliveLoop()`](internal/transport/nat.go:275) để giữ NAT mapping sống
  bằng keepalive định kỳ.
- **Chỉ ưu tiên relay khi cần** — [`GetPeerConnLane()`](internal/transport/nat.go:788)
  chỉ gọi `markRelayPreferred` khi hole punching thực sự đã thử và thất bại.

### Hiệu năng truyền mảnh

- **4 lane song song mỗi peer** — `StreamsPerPeer = 4` trong
  [`pkg/protocol/types.go`](pkg/protocol/types.go):
    - [`acquirePeerChunkConn()`](internal/p2p/node.go:801): pool 4 `peerChunkConn`
      độc lập/peer (mỗi lane có gate, `bufio.Reader`/`bufio.Writer` riêng),
      `defaultWorkers = 16`.
    - **QUIC Direct đa stream** — [`acceptQUICConn()`](internal/transport/nat.go:1123)
      nhận mọi stream trên cùng một kết nối QUIC dùng chung; mỗi lane mở một stream riêng.
    - **Relay Fallback đa kênh** — thêm `ControlMessage.Lane`; [`relayRoomName()`](internal/transport/nat.go:1425)
      thành `<roomID>#data-<min>-<max>-<lane>`, slot relay keyed theo `(peerID, lane)`
      để mở tới 4 kênh TCP relay song song.
- **Binary framing cho Chunk Data** — [`WriteChunkData()`](internal/chunker/wire.go:59)
  thay JSON/base64 bằng header nhị phân cố định (`msgType`, `fileID`, `chunkIndex`,
  `payloadLen`, `hash[32]`) + raw 512 KiB, ghi toàn bộ frame trong **1 lần `Write`** nên
  mỗi chunk chỉ tạo đúng 1 gói AES-256-GCM; thêm [`DecodeChunkData()`](internal/chunker/wire.go:102).
- **Hoàn thiện file tại chỗ** — [`AssembleFile()`](internal/chunker/swarm.go:419) xác
  minh SHA-256 bằng cách stream `.part` (không copy lại), rename `.part` sang file đích
  (fallback copy chỉ khi khác ổ đĩa); [`ReadChunk()`](internal/chunker/swarm.go:278) mở
  file hoàn chỉnh theo nhu cầu nên không giữ khoá file đích trên Windows.

### Tối ưu control-plane

- **`onHave` bất đồng bộ** — [`onHave()`](internal/p2p/node.go:405) chỉ enqueue;
  [`havePublishLoop()`](internal/p2p/node.go:427) gom thông báo mỗi ~250 ms hoặc 8
  chunks rồi gửi một full bitfield. Trong chunker, [`haveNotifier`](internal/chunker/scheduler.go:166)
  tách callback khỏi download worker và drain trước khi `Download` trả về.

### Kiểm thử

- Bổ sung test binary wire framing (1 lần `Write`, kích thước frame, chống frame cụt).
- Bổ sung test multi-lane relay cho lane 0..3 và test STUN/QUIC dùng chung port socket.
- `go test -race ./...` và `go vet ./...` đều đạt.

### Ghi chú nâng cấp

Không thay đổi số phiên bản giao thức cơ bản (vẫn `0.1.0`). Bản v1.0.5 **chỉ có gói
Windows (amd64)**; Linux/macOS tạm chưa phát hành trong phiên bản này. Chỉ cần thay
binary bằng bản v1.0.5.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.5-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |

---

## English

# croc-p2p v1.0.5 — 4 lanes per peer, binary framing and QUIC Hole Punching fix (Windows)

This release focuses on **direct-connection reliability** and **chunk throughput**:
fixing QUIC hole punching, running 4 parallel data lanes per peer, dropping
JSON/base64 for Chunk Data, and moving `onHave` to an async debounce.
**v1.0.5 ships Windows (amd64) only.**

### Fixes

- **QUIC Hole Punching** — [`prepareTransport()`](internal/p2p/node.go:251): run STUN
  discovery on the **shared UDP socket** before `quic.Transport` / `Listen()`, so the
  advertised `peer.Addr` is the port the QUIC socket actually listens on. Added
  [`natKeepaliveLoop()`](internal/transport/nat.go:275) to keep the NAT mapping alive.
- **Relay preference only on real failure** — [`GetPeerConnLane()`](internal/transport/nat.go:788)
  marks relay-preferred only when hole punching was actually attempted and failed.

### Chunk-transfer performance

- **4 parallel lanes per peer** — `StreamsPerPeer = 4` in
  [`pkg/protocol/types.go`](pkg/protocol/types.go):
    - [`acquirePeerChunkConn()`](internal/p2p/node.go:801): pool of 4 independent
      `peerChunkConn` per peer (separate gate, `bufio.Reader`/`bufio.Writer`),
      `defaultWorkers = 16`.
    - **QUIC Direct multi-stream** — [`acceptQUICConn()`](internal/transport/nat.go:1123)
      accepts every stream on one shared QUIC connection; each lane opens its own stream.
    - **Relay multi-channel fallback** — added `ControlMessage.Lane`;
      [`relayRoomName()`](internal/transport/nat.go:1425) is now
      `<roomID>#data-<min>-<max>-<lane>`, with relay slots keyed by `(peerID, lane)` so
      up to 4 parallel relay TCP channels can be opened.
- **Binary Chunk Data framing** — [`WriteChunkData()`](internal/chunker/wire.go:59)
  replaces JSON/base64 with a fixed binary header (`msgType`, `fileID`, `chunkIndex`,
  `payloadLen`, `hash[32]`) + raw 512 KiB, written in **a single `Write` call** so each
  chunk becomes exactly one AES-256-GCM frame; added [`DecodeChunkData()`](internal/chunker/wire.go:102).
- **In-place file finalization** — [`AssembleFile()`](internal/chunker/swarm.go:419)
  verifies SHA-256 by streaming `.part` (no second copy) and renames `.part` to the
  destination (copy fallback only for cross-volume); [`ReadChunk()`](internal/chunker/swarm.go:278)
  reopens the finished file on demand so Windows does not keep the destination locked.

### Control-plane optimization

- **Async `onHave`** — [`onHave()`](internal/p2p/node.go:405) only enqueues;
  [`havePublishLoop()`](internal/p2p/node.go:427) coalesces every ~250 ms or 8 chunks
  into one full bitfield update. In the chunker, [`haveNotifier`](internal/chunker/scheduler.go:166)
  moves callback delivery off download workers and drains before `Download` returns.

### Tests

- Added binary wire framing tests (single `Write`, frame size, truncated frames).
- Added multi-lane relay tests for lanes 0..3 and STUN/QUIC shared-socket port test.
- `go test -race ./...` and `go vet ./...` pass.

### Upgrade notes

Base protocol version unchanged (still `0.1.0`). v1.0.5 **ships a Windows (amd64)
package only**; Linux/macOS are not published for this version. Just replace the
binary with v1.0.5.

### Assets

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.5-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
