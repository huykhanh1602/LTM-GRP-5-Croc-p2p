## Tiếng Việt

# croc-p2p v1.0.3 — Ổn định data plane: đục lỗ đồng thời, fallback relay và giữ bitfield

Bản phát hành này củng cố tầng dữ liệu (data plane) và khả năng chẩn đoán, đồng
thời sửa lỗi mất bitfield/HAVE của peer khi file chưa được đăng ký.

### Sửa lỗi

- **Giữ bitfield/HAVE của peer khi file chưa đăng ký** — [`SetPeerBitfield()`](internal/chunker/swarm.go:431)
  và [`MarkPeerHas()`](internal/chunker/swarm.go:483): `BITFIELD_UPDATE`/`HAVE` thường
  tới trước khi người dùng bắt đầu tải nên trước đây chúng bị bỏ và peer bị coi là
  không có mảnh nào. Thông tin giờ được đệm tạm trong map `pending` có giới hạn
  (`maxPendingFiles=64`, `maxPendingPeersPerFile=256`, `maxPendingBitfield=1 MiB`,
  `maxPendingHaves=4096`, loại file cũ nhất khi đầy) rồi áp dụng khi file được đăng
  ký (`ensureState` gọi [`applyPendingLocked()`](internal/chunker/swarm.go:558)).
  `RemovePeer` dọn luôn các đệm của peer vừa rời; bản tin sai kích thước bị bỏ lặng lẽ
  vì đến từ mạng và không được làm hỏng lượt tải.
- **Bố cục build cho Wails** — chuyển điểm vào desktop về thư mục gốc (`app.go`,
  `main.go`) để chạy được `wails build` từ root; cập nhật
  [`.github/workflows/release.yml`](.github/workflows/release.yml:74) theo đường dẫn
  mới (`docs/HUONG_DAN_SU_DUNG.txt`, build `.`); thêm `frontend/dist/.gitkeep` để
  `go build ./...` / `go test ./...` chạy được ngay sau khi clone.

### Cải tiến

- **Data plane chịu NAT tốt hơn** — [`GetPeerConn()`](internal/transport/nat.go:721) và
  [`AcceptPeerConn()`](internal/transport/nat.go:893):
    - Bơm accept chạy nền (`acceptPump`) + hàng đợi `acceptCh`, nên `AcceptPeerConn`
      trả được cả kết nối QUIC đến trực tiếp lẫn tunnel relay (trước đây chỉ accept
      QUIC).
    - **Đục lỗ đồng thời:** phía khởi tạo gửi bản tin mới `PUNCH_SYN` qua kênh pair
      đã mã hoá để hai bên cùng bắn probe QUIC về phía nhau
      ([`handlePunchSyn()`](internal/transport/nat.go:1059)).
    - **Phối hợp phòng relay dữ liệu** bằng `RELAY_DATA_READY`
      ([`handleRelayDataReady()`](internal/transport/nat.go:1082)) vào phòng xác định
      `<roomID>#data-<minID>-<maxID>`, có giới hạn slot relay cho từng peer.
    - Ghi nhớ peer từng fallback ("relay preferred") để không thử lại LAN/hole-punch
      vài giây cho mỗi mảnh trên NAT khó.
    - Log chi tiết từng bước: LAN → STUN/hole punching → relay.
- **Tầng phòng** — thêm [`Manager.SendControl()`](internal/room/manager.go:145) để gửi
  bản tin điều phối tới một peer cụ thể; `handleMessage` chuyển tiếp
  `PUNCH_SYN`/`RELAY_DATA_READY` tới subscriber; dialer relay croc chuyển vào package
  room ([`NewCrocRelayDialer()`](internal/room/croc_dialer.go:34)) để control plane
  chạy giữa các máy thật qua `croc.schollz.com`.
- **Logging** — thêm package [`internal/logging`](internal/logging/logging.go:1): logger
  không phụ thuộc, ghi song song `stderr` + `log.txt` (append, `fsync` sau mỗi dòng),
  tắt cho tới khi `Init` nên unit test vẫn im lặng; CLI ghi log phiên và lỗi.
- **Wire protocol chuẩn hoá** — export `WireTypeRequest/Data/Error` trong
  [`internal/chunker/wire.go`](internal/chunker/wire.go:19) để `internal/p2p` dùng lại
  đúng khung wire, bỏ phần framing trùng lặp trong `node.go`.
- **Tài liệu** — thêm [`docs/DESIGN.md`](docs/DESIGN.md), cập nhật
  [`docs/CHEATSHEET_VAN_DAP.md`](docs/CHEATSHEET_VAN_DAP.md) và `README.md` (cấu trúc
  repo mới + lệnh build Wails từ thư mục gốc).

### Kiểm thử

- [`internal/chunker/swarm_test.go`](internal/chunker/swarm_test.go:751): bitfield/HAVE
  đến trước khi đăng ký/tải vẫn được giữ, kết hợp đúng, bị loại khi sai kích thước,
  và bị chặn giới hạn bộ nhớ.
- [`internal/transport/relay_integration_test.go`](internal/transport/relay_integration_test.go:73):
  hai `Transport` độc lập thiết lập kết nối qua fallback relay với một relay giả lập
  trong bộ nhớ.

### Ghi chú nâng cấp

Không thay đổi giao thức (vẫn `0.1.0`), tương thích ngược. Các peer cũ sẽ bỏ qua
`PUNCH_SYN`/`RELAY_DATA_READY`, nhưng để hưởng đầy đủ cải tiến data plane hãy nâng
cả hai đầu lên v1.0.3. Chỉ cần thay binary bằng bản v1.0.3.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.3-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
| Linux (amd64)   | `croc-p2p-v1.0.3-linux-amd64.zip`                                                                     |
| macOS (arm64)   | `croc-p2p-v1.0.3-macos-arm64.zip`                                                                     |

---

## English

# croc-p2p v1.0.3 — Data-plane hardening: simultaneous hole punching, relay fallback, early bitfield retention

This release hardens the data plane and diagnostics, and fixes peer
bitfield/HAVE announcements being lost when a file is not registered yet.

### Fixes

- **Keep peer bitfield/HAVE announcements before a file is registered** —
  [`SetPeerBitfield()`](internal/chunker/swarm.go:431) and
  [`MarkPeerHas()`](internal/chunker/swarm.go:483): `BITFIELD_UPDATE`/`HAVE` normally
  arrive before a download starts, so they used to be dropped and the peer was treated
  as owning nothing. Announcements are now buffered in a bounded `pending` map
  (`maxPendingFiles=64`, `maxPendingPeersPerFile=256`, `maxPendingBitfield=1 MiB`,
  `maxPendingHaves=4096`, oldest file evicted when full) and applied when the file is
  registered (`ensureState` calls [`applyPendingLocked()`](internal/chunker/swarm.go:558)).
  `RemovePeer` also clears the peer's buffers; entries with the wrong size are dropped
  silently since they come from the network and must not break a download.
- **Wails build layout** — desktop entry points moved back to the repository root
  (`app.go`, `main.go`) so `wails build` runs from the root; updated
  [`.github/workflows/release.yml`](.github/workflows/release.yml:74) for the new paths
  (`docs/HUONG_DAN_SU_DUNG.txt`, build `.`); added `frontend/dist/.gitkeep` so
  `go build ./...` / `go test ./...` work right after clone.

### Improvements

- **NAT-resilient data plane** — [`GetPeerConn()`](internal/transport/nat.go:721) and
  [`AcceptPeerConn()`](internal/transport/nat.go:893):
    - Background accept pump (`acceptPump`) plus an `acceptCh` queue, so
      `AcceptPeerConn` returns both incoming direct QUIC connections and relay tunnels
      (previously only QUIC was accepted).
    - **Simultaneous hole punching:** the initiator sends the new `PUNCH_SYN` control
      message over the encrypted pair channel so both sides fire QUIC probes at each
      other ([`handlePunchSyn()`](internal/transport/nat.go:1059)).
    - **Relay data-room coordination** via `RELAY_DATA_READY`
      ([`handleRelayDataReady()`](internal/transport/nat.go:1082)) on the deterministic
      `<roomID>#data-<minID>-<maxID>` room, with per-peer relay slot limiting.
    - Remember peers that fell back to relay ("relay preferred") so LAN/hole-punching is
      not retried for seconds per chunk on hard NATs.
    - Detailed logging of each stage: LAN → STUN/hole punching → relay.
- **Room layer** — added [`Manager.SendControl()`](internal/room/manager.go:145) to send
  coordination messages to a specific peer; `handleMessage` forwards
  `PUNCH_SYN`/`RELAY_DATA_READY` to subscribers; the croc relay dialer now lives in the
  room package ([`NewCrocRelayDialer()`](internal/room/croc_dialer.go:34)) so the control
  plane works across real machines via `croc.schollz.com`.
- **Logging** — new [`internal/logging`](internal/logging/logging.go:1) package: a
  dependency-free logger that writes to both `stderr` and `log.txt` (append, `fsync`
  after every line) and stays disabled until `Init` so unit tests remain quiet; the CLI
  logs its session and errors.
- **Wire protocol cleanup** — exported `WireTypeRequest/Data/Error` in
  [`internal/chunker/wire.go`](internal/chunker/wire.go:19) so `internal/p2p` reuses the
  same wire framing and the duplicate framing in `node.go` is gone.
- **Docs** — added [`docs/DESIGN.md`](docs/DESIGN.md), refreshed
  [`docs/CHEATSHEET_VAN_DAP.md`](docs/CHEATSHEET_VAN_DAP.md) and `README.md` (new repo
  layout + Wails build commands from the root).

### Tests

- [`internal/chunker/swarm_test.go`](internal/chunker/swarm_test.go:751): bitfield/HAVE
  received before registration/download are retained, combined correctly, rejected on
  wrong size, and bounded in memory.
- [`internal/transport/relay_integration_test.go`](internal/transport/relay_integration_test.go:73):
  two independent `Transport`s establish a relay-fallback connection through an
  in-memory fake relay.

### Upgrade notes

No protocol change (still `0.1.0`), fully backward compatible. Older peers ignore
`PUNCH_SYN`/`RELAY_DATA_READY`, but upgrade both ends to v1.0.3 to get the full
data-plane improvements. Just replace the binary with v1.0.3.

### Assets

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.3-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
| Linux (amd64)   | `croc-p2p-v1.0.3-linux-amd64.zip`                                                                     |
| macOS (arm64)   | `croc-p2p-v1.0.3-macos-arm64.zip`                                                                     |
