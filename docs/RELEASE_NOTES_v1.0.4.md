## Tiếng Việt

# croc-p2p v1.0.4 — Đa phòng, đồng bộ cho thành viên mới và khay hệ thống (Windows)

Bản phát hành này gom các tính năng mới: quản lý **nhiều phòng cùng lúc**, **đồng bộ
danh mục/bitfield cho thành viên vào muộn**, **khay hệ thống trên Windows** và tối ưu
truyền mảnh. **Chỉ phát hành bản Windows (amd64)** cho v1.0.4.

### Tính năng mới

- **Nhiều phòng cùng lúc (multi-room)** — [`app.go`](app.go:445):
    - [`ListRooms()`](app.go:445), [`SwitchRoom()`](app.go:472), [`LeaveRoom(roomID)`](app.go:502)
      và các binding theo phòng [`ShareFile()`](app.go:610), [`DownloadFile()`](app.go:680).
    - Mỗi phòng có `roomSession` riêng (node, danh sách job, rate meter, bitfield) nên
      có thể vừa seed vừa tải ở nhiều phòng mà không giẫm lên nhau; rời phòng sẽ tự
      chuyển sang phòng còn lại.
    - Sidebar frontend hiển thị danh sách phòng, [`RoomDialog.tsx`](frontend/src/components/RoomDialog.tsx)
      và [`Sidebar.tsx`](frontend/src/components/Sidebar.tsx) cập nhật theo trạng thái mới.
- **Đồng bộ cho thành viên vào muộn** — [`syncFilesToPeer()`](internal/p2p/node.go:393):
  khi peer mới online, các peer hiện có gửi lại `FILE_ANNOUNCE` + `BITFIELD_UPDATE`
  của những tệp đang chia sẻ để thành viên mới thấy ngay danh mục và nguồn mảnh.
  Hỗ trợ bởi [`HasAnyChunk()`](internal/chunker/swarm.go:370); bitfield/announce đến
  sớm vẫn được giữ như v1.0.3.
- **Khay hệ thống Windows** — [`tray_windows.go`](tray_windows.go:142) (dùng
  `golang.org/x/sys/windows`): bấm X ẩn cửa sổ xuống khay thay vì thoát
  ([`OnBeforeClose()`](app.go:224)), menu khay để mở lại cửa sổ hoặc thoát hẳn
  ([`QuitApp()`](app.go:250)); [`tray_other.go`](tray_other.go) là bản no-op cho nền
  tảng khác.

### Cải tiến hiệu năng

- **Tái sử dụng kết nối tải mảnh** — [`fetchChunk()`](internal/p2p/node.go:643),
  [`acquirePeerChunkConn()`](internal/p2p/node.go:680), [`requestChunk()`](internal/p2p/node.go:734):
  giữ và tái dùng kết nối chunk theo peer thay vì mở lại mỗi mảnh, có huỷ theo
  context của node.
- **Đệm I/O cho chunk stream** — [`ServePeer()`](internal/chunker/wire.go:101) dùng
  `bufio` với [`WireBufferSize`](internal/chunker/wire.go:34) = 64 KiB và flush rõ ràng.
- **Cửa sổ nhận QUIC lớn hơn** — [`defaultQUICConfig()`](internal/transport/nat.go:159):
  stream 4→16 MiB, connection 8→32 MiB để giảm tắc nghẽn khi tải mảnh liên tục.

### Kiểm thử

- [`app_test.go`](app_test.go:31): vòng đời nhiều phòng và cô lập trạng thái giữa các phòng.
- [`app_tray_test.go`](app_tray_test.go:9): ẩn cửa sổ khi bấm X cho tới khi chọn thoát.

### Ghi chú nâng cấp

Không thay đổi giao thức (vẫn `0.1.0`), tương thích ngược. Bản v1.0.4 **chỉ có gói
Windows (amd64)**; Linux/macOS tạm chưa phát hành trong phiên bản này. Chỉ cần thay
binary bằng bản v1.0.4.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.4-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |

---

## English

# croc-p2p v1.0.4 — Multi-room, late-joiner sync and system tray (Windows)

This release bundles new features: **multiple concurrent rooms**, **catalog/bitfield
sync for late joiners**, a **Windows system tray**, and chunk-transfer optimizations.
**v1.0.4 ships Windows (amd64) only.**

### New features

- **Multiple concurrent rooms** — [`app.go`](app.go:445):
    - [`ListRooms()`](app.go:445), [`SwitchRoom()`](app.go:472), [`LeaveRoom(roomID)`](app.go:502)
      plus room-scoped bindings [`ShareFile()`](app.go:610) and [`DownloadFile()`](app.go:680).
    - Each room has its own `roomSession` (node, transfer jobs, rate meter, bitfield), so
      you can seed and download across rooms without interference; leaving a room
      switches focus to another remaining room.
    - The frontend sidebar lists rooms; [`RoomDialog.tsx`](frontend/src/components/RoomDialog.tsx)
      and [`Sidebar.tsx`](frontend/src/components/Sidebar.tsx) follow the new state.
- **Late-joiner file sync** — [`syncFilesToPeer()`](internal/p2p/node.go:393):
  when a peer comes online, existing peers re-send `FILE_ANNOUNCE` + `BITFIELD_UPDATE`
  for their shared files so the newcomer immediately sees the catalog and chunk sources.
  Backed by [`HasAnyChunk()`](internal/chunker/swarm.go:370); early bitfield/announce
  messages are still retained as in v1.0.3.
- **Windows system tray** — [`tray_windows.go`](tray_windows.go:142) (using
  `golang.org/x/sys/windows`): clicking X hides the window to the tray instead of
  exiting ([`OnBeforeClose()`](app.go:224)); the tray menu restores the window or quits
  for real ([`QuitApp()`](app.go:250)); [`tray_other.go`](tray_other.go) is a no-op on
  other platforms.

### Performance improvements

- **Reuse chunk-transfer connections** — [`fetchChunk()`](internal/p2p/node.go:643),
  [`acquirePeerChunkConn()`](internal/p2p/node.go:680), [`requestChunk()`](internal/p2p/node.go:734):
  keep and reuse a chunk connection per peer instead of reopening per chunk, with
  node-context cancellation.
- **Buffered chunk-stream I/O** — [`ServePeer()`](internal/chunker/wire.go:101) uses
  `bufio` with [`WireBufferSize`](internal/chunker/wire.go:34) = 64 KiB and explicit flushes.
- **Larger QUIC receive windows** — [`defaultQUICConfig()`](internal/transport/nat.go:159):
  stream 4→16 MiB, connection 8→32 MiB to reduce stalls during sustained chunk transfers.

### Tests

- [`app_test.go`](app_test.go:31): multi-room lifecycle and cross-room state isolation.
- [`app_tray_test.go`](app_tray_test.go:9): X hides to tray until the user chooses quit.

### Upgrade notes

No protocol change (still `0.1.0`), fully backward compatible. v1.0.4 **ships a
Windows (amd64) package only**; Linux/macOS are not published for this version. Just
replace the binary with v1.0.4.

### Assets

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.4-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
