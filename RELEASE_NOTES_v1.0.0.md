## Tiếng Việt

# croc-p2p v1.0.0 — Chia sẻ tệp N–N Swarm, mã hoá đầu–cuối

Bản phát hành đầu tiên của **croc-p2p**: nâng giao thức [croc](https://github.com/schollz/croc) từ mô hình 1–1 thành mạng ngang hàng **N–N (swarm)** trong cùng một phòng, kèm ứng dụng Desktop native.

### Điểm nổi bật

- **Truyền tệp swarm N–N qua relay `croc`:** nhiều peer cùng chia sẻ và tải chéo các mảnh 512 KiB; peer tải xong có thể phục vụ lại ngay cho peer khác. Lập lịch **Rarest-First**, tối đa 8 worker song song, 4 request/peer, tự retry và loại peer gửi dữ liệu sai.
- **Bảo mật PAKE + AES-256-GCM:** bắt tay PAKE (P-256) trên kênh riêng của relay, sinh khoá phòng 32 byte bằng HKDF-SHA256, mã hoá **toàn bộ** control frame và `PeerConn` dữ liệu. Kiểm tra toàn vẹn SHA-256 từng mảnh và toàn tệp trước khi ghi đích.
- **Xuyên NAT đa tầng:** LAN trực tiếp → STUN + đục lỗ QUIC → relay fallback, có nhận diện Symmetric NAT.
- **Không điểm chết đơn:** bầu chọn coordinator dựa trên `JoinOrder` + `Term`, tự failover khi coordinator rời mạng.
- **Giao diện Desktop Master-Detail (Tokyo Night):** bảng transfers mật độ cao, sidebar lọc trạng thái, inspector 3 tab **Peers / Chunks / General**, thanh tiến trình 60fps và **Chunk Bitfield Map** vẽ bằng canvas (đã có / peer khác có / chưa có). Cập nhật tiến trình 150ms, bitfield 500ms, tách store để không re-render toàn app.
- **Hai chế độ dùng:** CLI (`croc-p2p create|join`) và app Desktop (Wails) dùng chung một backend `p2p.Node`.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                       |
| --------------- | ----------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.0-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `README.md`) |
| Linux (amd64)   | `croc-p2p-v1.0.0-linux-amd64.zip`                                                         |
| macOS (arm64)   | `croc-p2p-v1.0.0-macos-arm64.zip`                                                         |

### Cài đặt nhanh

```bash
# CLI
croc-p2p create --room demo --secret MATKHAU
croc-p2p join   --room demo --secret MATKHAU

# Desktop
croc-p2p-desktop.exe
```

Biến môi trường `CROC_P2P_RELAY` cho phép đổi relay khỏi mặc định `croc.schollz.com:9009`.

---

## English

# croc-p2p v1.0.0 — N–N swarm file sharing with end-to-end encryption

First release of **croc-p2p**, which upgrades the [croc](https://github.com/schollz/croc) protocol from 1–1 transfers into an **N–N swarm** inside a single room, shipped with a native desktop client.

### Highlights

- **N–N swarm transfers over the `croc` relay:** multiple peers share and cross-fetch 512 KiB chunks; a peer that finishes downloading immediately serves others. **Rarest-First** scheduling, up to 8 workers, 4 in-flight requests per peer, retry with backoff and automatic banning of peers that send corrupt data.
- **PAKE + AES-256-GCM security:** P-256 PAKE handshake on a dedicated relay channel, 32-byte room key derived with HKDF-SHA256, and **every** control frame and data `PeerConn` sealed end to end. Per-chunk and whole-file SHA-256 verification before anything reaches disk.
- **Multi-tier NAT traversal:** direct LAN → STUN + QUIC hole punching → relay fallback, with Symmetric NAT detection.
- **No single point of failure:** deterministic coordinator election based on `JoinOrder` + `Term`, with automatic failover when the coordinator leaves.
- **Master-Detail desktop UI (Tokyo Night):** dense transfer table, status sidebar, 3-tab inspector (**Peers / Chunks / General**), 60fps progress bars and a canvas-rendered **Chunk Bitfield Map** (owned / held by other peers / missing). Progress at 150ms, bitfield at 500ms, with isolated Zustand stores so the whole app never re-renders.
- **Two ways to use it:** CLI (`croc-p2p create|join`) and the Wails desktop app share the same `p2p.Node` backend.

### Assets

| Platform        | Package                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v1.0.0-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `README.md`) |
| Linux (amd64)   | `croc-p2p-v1.0.0-linux-amd64.zip`                                                         |
| macOS (arm64)   | `croc-p2p-v1.0.0-macos-arm64.zip`                                                         |

### Quick start

```bash
# CLI
croc-p2p create --room demo --secret PASSWORD
croc-p2p join   --room demo --secret PASSWORD

# Desktop
croc-p2p-desktop.exe
```

Set `CROC_P2P_RELAY` to override the default relay (`croc.schollz.com:9009`).
