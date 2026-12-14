# DESIGN.md — croc-p2p Desktop Client (Torrent-style Master-Detail UI)

## 1. Aesthetic & Window Layout

- **Phong cách:** Modern Desktop Swarm Client — lấy bố cục từ qBittorrent nhưng tinh gọn, sắc nét kiểu Linear/Raycast. Mật độ thông tin cao, không trang trí thừa, không làm kiểu landing page SaaS.
- **Kích thước cửa sổ Wails:** `960px` (rộng) × `640px` (cao), cho phép resize với `MinWidth: 800`, `MinHeight: 540`.
- **Kiến trúc bố cục 3 vùng (Master-Detail Split View):**
    1. **Top Action Toolbar (`44px`):** Nút hành động trực tiếp cho phòng PAKE và file (`+ Tạo phòng`, `→ Vào phòng`, `+ Share file`, `↓ Tải file`, `Tạm dừng/Hủy`) kèm ô hiển thị/copy **Mã phòng PAKE** nhanh ngay trên thanh công cụ.
    2. **Left Sidebar (`190px` cố định):** Bộ lọc trạng thái dạng danh sách gọn:
        - _Trạng thái:_ `Tất cả`, `Đang tải (Downloading)`, `Đang phát (Seeding)`, `Hoàn tất (Completed)`, `Lỗi (Error)`.
        - _Phiên làm việc (Rooms):_ Phòng đang tham gia + vai trò hiện tại (`Coordinator` / `Peer`) + số node online.
    3. **Main Workspace (chia đôi trên/dưới 55% / 45%):**
        - **Nửa trên — Bảng Transfers:** bảng dữ liệu mật độ cao (`row height 32px`), cột `Tên tệp`, `Dung lượng`, `Tiến trình` (progress bar inline + `%`), `Trạng thái`, `Peers / Seeds`, `Down Speed`, `Up Speed`, `ETA`. Bấm chọn dòng để xem chi tiết nửa dưới.
        - **Nửa dưới — Inspector Tabs** của tệp đang chọn:
            - **Peers (mặc định):** `Peer ID rút gọn`, `Vai trò (Coordinator/Seeder/Leecher)`, `Tiến trình %`, `Down Speed`, `Up Speed`, `Trạng thái/Lỗi`.
            - **Chunks (Bitfield Map):** lưới ô vuông nhỏ (`512 KiB / chunk`): đã có `#9ECE6A` (Tokyo Night Green), peer khác có `#7AA2F7` (Tokyo Night Blue, opacity 45%), chưa có `#1A1B26`.
            - **General:** đường dẫn lưu, `SHA-256`, giao thức `QUIC + AES-256-GCM`, fingerprint bảo mật.
    4. **Bottom Status Bar (`26px`):** trạng thái relay (`croc.schollz.com`), tổng tốc độ `↓ Down` / `↑ Up` toàn cục, số peer kết nối.

## 2. Color Tokens — Tokyo Night Accent trên nền đen tuyền

Nền giữ nguyên độ tối hiện tại; toàn bộ màu nhấn chuyển sang bảng màu **Tokyo Night**
(không còn Emerald).

- **Nền chính (Workspace):** `#09090B`
- **Nền Sidebar & Inspector Header:** `#0F0F12`, viền sắc nét `1px solid #232433`.
- **Nền nổi (dialog/toast/panel):** `#161821`.
- **Dòng bảng được chọn (Selected Row):** nền `#161821` + viền trái `2px solid #7AA2F7`.
- **Chữ chính:** `#C0CAF5` — **Nhãn phụ / Header cột bảng:** `#787C99` (`11px`, `font-medium`); nhãn mờ hơn (số phụ, hint): `#565F89`.
- **Primary Accent (Tokyo Night Blue):** `#7AA2F7` — nút hành động chính (nền `#7AA2F7`, chữ `#09090B`, `font-semibold`), focus border, tab active, thanh tiến trình đang tải, viền dòng chọn. Nền tint khi cần nhấn nhẹ: `#161B26` với viền `#7AA2F7`.
- **Màu trạng thái (Semantic):**
    - `Seeding / Completed / Relay Online`: `#9ECE6A` (Tokyo Night Green)
    - `Downloading / Active / Progress`: `#7AA2F7` (Tokyo Night Blue)
    - `Paused / Warning`: `#E0AF68` (Tokyo Night Amber)
    - `Error / Banned Peer`: `#F7768E` (Tokyo Night Coral)
- **Chunk Map Canvas:**
    - Đã có (Owned): `#9ECE6A`
    - Peer khác có: `#7AA2F7` — opacity 45% (`rgba(122, 162, 247, 0.45)`)
    - Chưa có: `#1A1B26`

## 3. Typography & Data Formatting

- **Font UI:** `Geist`, `Plus Jakarta Sans`, sans-serif — `12.5px` cho nội dung bảng, `11px` cho header cột và status bar, `12px medium` cho tiêu đề section.
- **Font Monospace:** `Geist Mono`, `JetBrains Mono`, monospace — bắt buộc cho mã phòng PAKE, `Peer ID`, `SHA-256`, dung lượng, tốc độ `MB/s` và `ETA`.
- **Căn chỉnh:** toàn bộ cột số (`Size`, `Progress`, `Down`, `Up`, `ETA`) căn phải (`text-right`) và dùng `tabular-nums` để thẳng hàng dọc tuyệt đối khi cập nhật mỗi `150ms`.

## 4. Anti-AI-Slop Rules

- Không gradient tím–xanh, không neon glow, không `backdrop-blur` trang trí. Tách lớp bằng viền `1px` sắc nét.
- Không lạm dụng bo góc: khung `rounded-md` (6px), nút/badge `rounded` (4px). Cấm `rounded-2xl/3xl`.
- Không bố cục 3-thẻ-đều-icon-tròn; dùng phân cấp Master-Detail.
- Không emoji. Chỉ dùng icon nét mảnh đồng bộ (`lucide-react`, `strokeWidth={1.5}`).
- Copy UI ngắn, trực diện, không sáo rỗng, không `ALL CAPS` tràn lan.
- Chuyển động: `cubic-bezier(0.22, 1, 0.36, 1)` cho reveal, `transition-colors duration-150` cho hover, nút chính `active:scale-[0.98]`.
- Tiến trình phải animate bằng `transform: scaleX()` + `transform-origin: left` (không animate `width`).

## 5. Component Tree

```text
<AppShell>
 ├─ <TopToolbar/>            // Brand · RelayDot · PAKE CodeChip+Copy · actions
 ├─ <Sidebar/>               // FilterList · RoomsSection · fingerprint footer
 ├─ <Workspace/>
 │   ├─ <TransferTable/>     // 55%, <TransferRow/> memo theo fileID
 │   └─ <Inspector/>         // 45%, tabs: Peers | Chunks | General
 │       ├─ <PeersTable/>    // <PeerRow/> memo theo peerID
 │       ├─ <ChunkMapGrid/>  // <canvas> imperative draw
 │       └─ <GeneralTab/>
 ├─ <StatusBar/>
 └─ <Toaster/>
```

## 6. State Architecture (Zustand, chống re-render)

| Store              | Nguồn cập nhật                                 | Tần suất                         | Ai subscribe                                                      |
| ------------------ | ---------------------------------------------- | -------------------------------- | ----------------------------------------------------------------- |
| `useSessionStore`  | `session:state`, `peer:event`, `file:announce` | giây/phút                        | Sidebar, StatusBar, danh sách row                                 |
| `useTransferStore` | `swarm:progress`                               | **150ms**                        | chỉ `TransferRow` (theo `fileID`) và `PeersTable` (theo `peerID`) |
| `useBitfieldStore` | `swarm:chunkmap`                               | **500ms, chỉ khi tab Chunks mở** | chỉ `ChunkMapGrid` (canvas)                                       |
| `useUiStore`       | thao tác người dùng                            | rời rạc                          | toolbar, filter, tabs, selection, toasts                          |

Nguyên tắc:

1. Row bọc `memo`, nhận `fileID` ổn định, subscribe selector hẹp với `useShallow`.
2. Không component cha nào subscribe `useTransferStore` → 150ms tick không leo lên cây.
3. Progress bar và số `%` cập nhật imperative qua `store.subscribe` + gán `style.transform` / `textContent`.
4. Bitfield vẽ bằng `<canvas>` một lần, sau đó `requestAnimationFrame`-coalesced draw; không map ra hàng nghìn `<div>`.
5. `Inspector` gọi `WatchChunks(fileID)` khi mở tab Chunks và `UnwatchChunks()` khi rời tab/đổi selection → Go chỉ emit map khi có người xem.
6. Bỏ tick trùng `sequence`; pause cả 2 nhịp khi `document.hidden`.

## 7. Screen States

- `phase: empty → room-open → transferring ⇄ paused → completed | error`
- `file.status` do Go tính: `announced`, `seeding`, `downloading`, `completed`, `error` — Sidebar filter dựa trên trạng thái này.

### 7.1 Trạng thái A — Chưa có phiên

```text
┌───────────────┬─────────────────────────────────────────────────────────────────────────┐
│ croc-p2p  ●   │ [ + Tạo phòng ] [ → Vào phòng ] [ + Share ] [ ↓ Tải ] [ Pause ]  mã —  │ 44
├───────────────┼─────────────────────────────────────────────────────────────────────────┤
│ TRẠNG THÁI    │  TÊN TỆP              DUNG LƯỢNG  TIẾN TRÌNH      PEERS   ↓       ↑     ETA│
│ Tất cả     0  │                    Chưa có tệp trong swarm                              │
│ Đang tải   0  │        Tạo phòng rồi Share file, hoặc Vào phòng bằng mã PAKE            │ 55%
│ Đang phát  0  │                                                                          │
│ Hoàn tất   0  ├──────────────────────────────────────────────────────────────────────────┤
│ Lỗi        0  │ ╭ Peers ╮ Chunks ╭ General ╮                                            │
│───────────────│ │        Chọn một tệp phía trên để xem chi tiết                        │ 45%
│ PHÒNG         │ │                                                                      │
│ Chưa tham gia │ ╰──────────────────────────────────────────────────────────────────────╯ │
├───────────────┴─────────────────────────────────────────────────────────────────────────┤
│ ● croc.schollz.com   ↓ 0.0 MB/s   ↑ 0.0 MB/s   0 peers                                 │ 26
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### 7.2 Trạng thái B — Đang truyền, đã chọn tệp

```text
┌───────────────┬─────────────────────────────────────────────────────────────────────────┐
│ croc-p2p  ●   │ [ + Tạo ] [ → Vào ] [ + Share ] [ ↓ Tải ] [ ❚❚ Pause ]  K7QX-2M9A-E4TZ ⧉ │
├───────────────┼─────────────────────────────────────────────────────────────────────────┤
│ TRẠNG THÁI    │ TÊN TỆP               DUNG LƯỢNG  TIẾN TRÌNH       PEERS  ↓       ↑    ETA│
│ Tất cả     4  │▏dataset-01.bin       512.0 MB  ███████░░ 62%  306/490  5  48.7  —  00:14│ ←sel
│ Đang tải   2  │ report-final.pdf      12.4 MB  ███░░░░░░ 31%   12/38   3   6.1  1.2 00:31│
│ Đang phát  1  │ design-kit.zip         1.2 GB  █████████100% (Seeder)  9   —   22.4  —  │
│ Hoàn tất   1  │ notes.md               3.1 KB  █████████100% (Seeder)  2   —    0.1  —  │
│───────────────├──────────────────────────────────────────────────────────────────────────┤
│ PHÒNG         │ ╭ **Peers** ╮ Chunks ╭ General ╮        dataset-01.bin · AES-256-GCM   │
│ cm3f…  ● Coord│ │ PEER ID     VAI TRÒ      ĐÃ CÓ  ↓       ↑     TRẠNG THÁI            │
│ 5 online      │ │ a91f…3c02  Coordinator  100%   12.1   —     connected             │
│───────────────│ │ c4e8…01af  Leecher        41%    6.0   3.1   connected             │
│ fp 9c1d4b7e…  │ │ f03a…55c9  Banned          0%     —     —    4 failed (hash)      │
├───────────────┴──────────────────────────────────────────────────────────────────────────┤
│ ● relay 38ms   ↓ 54.8 MB/s   ↑ 26.2 MB/s   5 peers                                     │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

### 7.3 Inspector tab Chunks

```text
│ ╭ Peers ╮ **Chunks** ╭ General ╮   Xem bitfield: [ Bản thân ▾ ]  490 chunks · 512 KiB │
│ ● đã có 306   ● đang tải 4   ● chưa có 180   ● lỗi 0        62% coverage  ███████░░░   │
│ ████████████████████████████░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░░    │
│ ██████████████████████████████████████████████████████████░░░░░░░░░░░░░▒▒░░░░░░░░░░    │
```

Hover ô → tooltip `#123 · 512 KiB · sha256 4f3a…`; chọn peer trong dropdown để so bitfield hai chiều.

## 8. Go ↔ React Binding Contract

### 8.1 Method (Frontend → Go)

| Method                                    | Trả về                      | Nguồn                                            |
| ----------------------------------------- | --------------------------- | ------------------------------------------------ |
| `PickFiles()` / `PickSaveDir()`           | paths / dir                 | Wails dialogs                                    |
| `CreateRoom(secret)`                      | `RoomState`                 | `p2p.Node.Create`                                |
| `JoinRoom(code, secret)`                  | `RoomState`                 | `p2p.Node.Join`                                  |
| `ShareFiles(paths)`                       | `[]FileMeta`                | `p2p.Node.Share`                                 |
| `LeaveRoom()`                             | `error`                     | `p2p.Node.Leave`                                 |
| `ListFiles()` / `ListPeers()`             | `[]FileMeta` / `[]PeerInfo` | `p2p.Node.Files/Peers`                           |
| `StartDownload(fileID, saveDir)`          | `jobID`                     | `p2p.Node.Download` (goroutine + cancelable ctx) |
| `PauseDownload(jobID)`                    | `error`                     | cancel ctx, giữ bitfield                         |
| `ResumeDownload(jobID)`                   | `error`                     | `StartDownload` lại, chỉ tải chunk thiếu         |
| `CancelDownload(jobID)`                   | `error`                     | cancel + xoá `.part`                             |
| `RemoveTransfer(fileID)`                  | `error`                     | `chunker.Forget`                                 |
| `GetSwarmSnapshot()`                      | `SwarmSnapshot`             | `chunker.Progress` + `Node.TransferStats`        |
| `WatchChunks(fileID)` / `UnwatchChunks()` | —                           | `chunker.ChunkMap`                               |
| `OpenInFolder(path)`                      | `error`                     | `os/exec`                                        |

### 8.2 Event (Go → React)

| Event                                                     | Nhịp                | Payload                                                                 |
| --------------------------------------------------------- | ------------------- | ----------------------------------------------------------------------- |
| `session:state`                                           | thay đổi            | `{roomID, selfID, coordinatorID, role, term, fingerprint, peersOnline}` |
| `peer:event`                                              | thay đổi            | `PeerEvent{type, peer}`                                                 |
| `file:announce`                                           | thay đổi            | `FileMeta`                                                              |
| `swarm:progress`                                          | **150ms**           | `{seq, files[], peers[], global{downBps, upBps}}`                       |
| `swarm:chunkmap`                                          | **500ms khi watch** | `{fileID, seq, total, selfBits, peers[{peerID,bits}]}`                  |
| `transfer:done` / `transfer:error` / `transfer:cancelled` | một lần             | `{fileID, path, sha256}` / `{fileID, message}`                          |
| `relay:status`                                            | ~5s                 | `{addr, online, rttMs}`                                                 |

## 9. Build & Run (Wails)

```bash
# Frontend phải build trước vì go:embed nhúng toàn bộ frontend/dist vào exe
cd frontend && npm install && npm run build && cd ..

# Wails CLI (chạy từ thư mục gốc repo: app.go + main.go là package main Wails)
wails build

# Hoặc build trực tiếp binary Windows chuẩn của Wails (tags desktop,production + windowsgui)
go build -tags "desktop,production" -ldflags "-w -s -H windowsgui" -o croc-p2p-desktop.exe .
./croc-p2p-desktop.exe

# Xem trước UI trên browser (mock backend, swarm demo ảo)
cd frontend && npm run dev
```
