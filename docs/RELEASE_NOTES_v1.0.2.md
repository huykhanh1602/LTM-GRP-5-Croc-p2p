## Tiếng Việt

# croc-p2p v1.0.2 — Sửa lỗi keepalive của relay làm hỏng bắt tay PAKE

Bản vá này khắc phục lỗi `invalid PAKE frame size 16843009` (`0x01010101`) khiến
bắt tay PAKE thất bại khi kết nối qua relay `croc`.

### Sửa lỗi

- **Lọc gói keepalive `{0x01}` của relay tại [`commFrameConn.Receive()`](internal/room/signaler_relay.go:74):**
  relay `croc` định kỳ chèn một frame keepalive 1 byte `{0x01}` vào mọi phòng,
  kể cả phòng byte-stream `<roomID>#pake`. Bốn gói liên tiếp bị đọc nhầm thành
  độ dài big-endian `0x01010101 = 16843009` và làm hỏng bắt tay PAKE. Giờ các
  gói này được bỏ qua ngay tại tầng `FrameConn`, nên không bao giờ tới
  `recvControl` hay `frameStream`.
- **Phòng thủ thêm tại [`frameStream.Read()`](internal/room/signaler_relay.go:903) và
  [`frameStream.prime()`](internal/room/signaler_relay.go:927):** bỏ qua mọi frame keepalive
  để `{0x01}` không thể lọt vào luồng byte của PAKE dù dùng `FrameConn` nào.
- **Kiểm chứng bằng unit test mới**
  [`TestRelaySignalerPAKEStreamSkipsKeepaliveFrames`](internal/room/signaler_relay_test.go:542):
  giả lập relay gửi 4 gói `{0x01}` liên tiếp trước khi PAKE bắt đầu và tiếp tục
  chèn keepalive trong suốt quá trình, xác nhận `OpenStream`/`AcceptStream` và
  bắt tay PAKE vẫn thành công 100%, hai bên sinh cùng khoá phòng.

### Ghi chú nâng cấp

Không thay đổi giao thức (vẫn `0.1.0`), không phá vỡ tương thích. Chỉ cần thay
binary bằng bản v1.0.2.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.2-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
| Linux (amd64)   | `croc-p2p-v1.0.2-linux-amd64.zip`                                                                     |
| macOS (arm64)   | `croc-p2p-v1.0.2-macos-arm64.zip`                                                                     |

---

## English

# croc-p2p v1.0.2 — Fix relay keepalive corrupting the PAKE handshake

This patch fixes `invalid PAKE frame size 16843009` (`0x01010101`), which made the
PAKE handshake fail when connecting through the `croc` relay.

### Fixes

- **Filter the relay's `{0x01}` keepalive frame in [`commFrameConn.Receive()`](internal/room/signaler_relay.go:74):**
  the `croc` relay periodically injects a 1-byte `{0x01}` keepalive frame into
  every room, including the `<roomID>#pake` byte-stream room. Four consecutive
  keepalives were misread as the big-endian length `0x01010101 = 16843009` and
  broke the PAKE handshake. They are now discarded at the `FrameConn` layer so
  they never reach `recvControl` or `frameStream`.
- **Defense-in-depth in [`frameStream.Read()`](internal/room/signaler_relay.go:903) and
  [`frameStream.prime()`](internal/room/signaler_relay.go:927):** keepalive frames are
  also skipped there, so `{0x01}` can never enter the PAKE byte stream regardless
  of the `FrameConn` implementation.
- **Regression test
  [`TestRelaySignalerPAKEStreamSkipsKeepaliveFrames`](internal/room/signaler_relay_test.go:542):**
  simulates the relay injecting four consecutive `{0x01}` frames before PAKE and
  more during the exchange, proving `OpenStream`/`AcceptStream` and the PAKE
  handshake still succeed and both ends derive the same room key.

### Upgrade notes

No protocol change (still `0.1.0`), fully backward compatible. Just replace the
binary with v1.0.2.

### Assets

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.2-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
| Linux (amd64)   | `croc-p2p-v1.0.2-linux-amd64.zip`                                                                     |
| macOS (arm64)   | `croc-p2p-v1.0.2-macos-arm64.zip`                                                                     |
