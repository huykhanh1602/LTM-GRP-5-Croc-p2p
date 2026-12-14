## Tiếng Việt

# croc-p2p v2.0.0 — Icon Tokyo Night, một phiên duy nhất, khay hệ thống và làm mượt giao diện (Windows)

Bản phát hành lớn v2.0.0 tập trung vào trải nghiệm ứng dụng Desktop: biểu tượng
mới đồng bộ với khay hệ thống, khóa phiên duy nhất, khôi phục cửa sổ cũ khi mở
lại, làm mượt số liệu tốc độ và tối ưu render frontend cho tệp lớn.
**Không thay đổi logic truyền tải mạng** trong `internal/p2p`, `internal/chunker`
hay `internal/transport`. **Chỉ phát hành bản Windows (amd64)** cho v2.0.0.

### Biểu tượng & System Tray

- **Icon 1024×1024 theo bảng màu Tokyo Night** — [`build/appicon.png`](build/appicon.png):
  nền tối `#09090B` bo góc, hai nút mạng P2P nối bằng mũi tên truyền tải hai chiều
  màu xanh `#7AA2F7` và xanh lá `#9ECE6A`.
- Wails sinh `build/windows/icon.ico` và nhúng resource vào file `.exe`; bản build
  release dùng `wails build` để đóng gói icon chính thức của EXE.
- **Icon nhúng cho khay hệ thống** — [`icon.go`](icon.go:10) dùng
  `//go:embed build/appicon.png`; [`hiconFromPNG()`](tray_windows.go:328) chuyển
  PNG nhúng sang HICON 32bpp cho `Shell_NotifyIconW`, nên icon tray luôn khớp icon EXE.

### Chạy ngầm & Single-Instance

- **Khóa phiên duy nhất** — [`startSingleInstance()`](singleinstance.go:32) kết hợp
  named mutex `Local\croc-p2p-single-instance` ([`acquireInstanceLock()`](singleinstance_lock_windows.go:14))
  với IPC TCP loopback `127.0.0.1:52341`.
- [`main()`](main.go:19) tạo khóa trước khi khởi tạo `App`. Instance thứ hai gửi lệnh
  `SHOW` rồi thoát ngay, không mở thêm cửa sổ hay tạo node mạng trùng lặp.
- Instance đang chạy nhận `SHOW` qua [`(*singleInstance).Serve()`](singleinstance.go:52)
  và gọi [`restoreWindow()`](app.go:208): `WindowUnminimise`, `WindowShow` và đưa
  cửa sổ lên trên cùng màn hình.
- Đóng cửa sổ (X) vẫn ẩn xuống khay (`OnBeforeClose` → `WindowHide`); menu chuột phải
  có **Mở croc-p2p** và **Thoát hẳn** (rời phòng sạch sẽ, giải phóng lock rồi `runtime.Quit`).

### Làm mượt tốc độ & tối ưu render

- **EMA tốc độ** — [`rateEMAAlpha = 0.2`](app.go:1324) trên chu kỳ 150ms cho
  `DownBps`, `UpBps` và tốc độ từng peer qua [`emaStep()`](app.go:1365) /
  [`smooth()`](app.go:1371); tự đưa về `0 B/s` sau 1 giây không có dữ liệu mới.
- **`React.memo` cho từng dòng bảng** — [`TransferTable.tsx`](frontend/src/components/TransferTable.tsx:77):
  dòng đọc trạng thái chọn từ store và chỉ nhận prop `id` ổn định, tránh tạo closure
  mới mỗi lần render.
- **Bản đồ mảnh chịu tải lớn** — [`ChunkMapGrid.tsx`](frontend/src/components/ChunkMapGrid.tsx:99)
  vẽ qua bộ đệm `ImageData`/`Uint32Array` tái sử dụng và gộp bitfield mọi peer một lần
  bằng [`mergeBits()`](frontend/src/components/ChunkMapGrid.tsx:255).

### Kiểm thử

- [`rate_meter_test.go`](rate_meter_test.go:8): EMA `alpha=0.2` và reset về 0 sau 1 giây.
- [`singleinstance_test.go`](singleinstance_test.go:8): IPC `SHOW` tới primary và chặn phiên thứ hai.
- [`icon_windows_test.go`](icon_windows_test.go:7): PNG nhúng chuyển thành HICON hợp lệ.
- `go test -race ./...`, `npm run typecheck` và `wails build` đều đạt.

### Ghi chú nâng cấp

Phiên bản giao thức cơ bản không đổi (vẫn `0.1.0`), tương thích ngược. Bản v2.0.0
**chỉ có gói Windows (amd64)**; Linux/macOS tạm chưa phát hành trong phiên bản này.
Chỉ cần thay binary bằng bản v2.0.0.

### Tệp đính kèm

| Nền tảng        | Gói                                                                                                   |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v2.0.0-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |

---

## English

# croc-p2p v2.0.0 — Tokyo Night icon, single-instance, system tray and smoother UI (Windows)

v2.0.0 focuses on the desktop experience: a new application icon shared with the
system tray, a single-instance lock that restores the existing window, smoothed
rate readouts and frontend rendering optimizations for large files.
**The network transport logic in `internal/p2p`, `internal/chunker` and
`internal/transport` is unchanged.** **v2.0.0 ships Windows (amd64) only.**

### Icon & System Tray

- **1024×1024 Tokyo Night icon** — [`build/appicon.png`](build/appicon.png):
  rounded `#09090B` canvas with two P2P nodes and bidirectional transfer arrows
  in `#7AA2F7` / `#9ECE6A`.
- Wails generates `build/windows/icon.ico` and embeds it into the `.exe`; the
  release build uses `wails build` so the executable carries the official icon.
- **Embedded tray icon** — [`icon.go`](icon.go:10) uses `//go:embed build/appicon.png`;
  [`hiconFromPNG()`](tray_windows.go:328) converts the embedded PNG into a 32bpp
  HICON for `Shell_NotifyIconW`, keeping tray and EXE icons identical.

### Background operation & Single-Instance

- **Single-instance lock** — [`startSingleInstance()`](singleinstance.go:32) combines
  the named mutex `Local\croc-p2p-single-instance`
  ([`acquireInstanceLock()`](singleinstance_lock_windows.go:14)) with a loopback
  TCP IPC port `127.0.0.1:52341`.
- [`main()`](main.go:19) acquires the lock before creating `App`. A second launch
  sends `SHOW` and exits immediately, without a duplicate window or network node.
- The running instance handles `SHOW` via [`(*singleInstance).Serve()`](singleinstance.go:52)
  and calls [`restoreWindow()`](app.go:208): `WindowUnminimise`, `WindowShow`, and
  raises the window to the top of the screen.
- Closing the window (X) still hides to the tray (`OnBeforeClose` → `WindowHide`);
  the right-click menu offers **Mở croc-p2p** and **Thoát hẳn** (leaves rooms cleanly,
  frees the lock, then `runtime.Quit`).

### Smoothed rates & render optimizations

- **Rate EMA** — [`rateEMAAlpha = 0.2`](app.go:1324) on the 150ms cycle for
  `DownBps`, `UpBps` and per-peer speeds via [`emaStep()`](app.go:1365) /
  [`smooth()`](app.go:1371); resets to `0 B/s` after one second of silence.
- **`React.memo` transfer rows** — [`TransferTable.tsx`](frontend/src/components/TransferTable.tsx:77):
  each row reads selection from the store and receives only a stable `id` prop,
  avoiding fresh closures that would defeat memoization.
- **Large-file bitfield map** — [`ChunkMapGrid.tsx`](frontend/src/components/ChunkMapGrid.tsx:99)
  paints through a reused `ImageData`/`Uint32Array` buffer and merges all peer
  bitfields once per frame via [`mergeBits()`](frontend/src/components/ChunkMapGrid.tsx:255).

### Tests

- [`rate_meter_test.go`](rate_meter_test.go:8): EMA `alpha=0.2` and 1s idle reset.
- [`singleinstance_test.go`](singleinstance_test.go:8): `SHOW` IPC reaches the primary and blocks a second instance.
- [`icon_windows_test.go`](icon_windows_test.go:7): embedded PNG converts to a valid HICON.
- `go test -race ./...`, `npm run typecheck` and `wails build` all pass.

### Upgrade notes

Base protocol version unchanged (still `0.1.0`), fully backward compatible.
v2.0.0 **ships a Windows (amd64) package only**; Linux/macOS are not published for
this version. Just replace the binary with v2.0.0.

### Attachments

| Platform        | Package                                                                                               |
| --------------- | ----------------------------------------------------------------------------------------------------- |
| Windows (amd64) | `croc-p2p-v2.0.0-windows-amd64.zip` (`croc-p2p-desktop.exe`, `croc-p2p.exe`, `HUONG_DAN_SU_DUNG.txt`) |
