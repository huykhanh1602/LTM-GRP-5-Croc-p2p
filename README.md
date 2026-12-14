# croc-p2p

> Chia sẻ tệp tin ngang hàng **N–N (Swarm)** xuyên NAT, mã hóa đầu–cuối trên nền
> giao thức [`croc`](https://github.com/schollz/croc) — bài tập lớn môn
> **Lập trình Mạng (INT3304)**.

## 1. Tổng quan dự án

`croc` truyền thống là mô hình **1–1**: một người gửi, một người nhận, và khi
không đục lỗ được NAT thì mọi byte đều đi qua relay trung gian. `croc-p2p` nâng
cấp giao thức đó thành một **mạng ngang hàng đa điểm N–N (Swarm)** trong cùng một
"phòng" (room):

- **N–N Swarm:** nhiều peer cùng chia sẻ và tải chéo (peer-to-peer) các mảnh của
  một tệp; một người vừa tải xong có thể phục vụ lại cho người khác ngay lập tức.
- **Xuyên NAT đa tầng:** ưu tiên LAN trực tiếp → đục lỗ UDP/QUIC có STUN hỗ trợ →
  dự phòng qua relay.
- **Mã hóa đầu–cuối (E2EE):** mọi bản tin điều khiển và mọi mảnh dữ liệu đều được
  mã hóa **AES-256-GCM** bằng khóa phòng chỉ các thành viên biết.
- **Không có điểm chết đơn (No Single Point of Failure):** quyền điều phối
  (coordinator) được bầu chọn phi tập trung và tự động chuyển giao khi coordinator
  rời mạng; relay công khai chỉ đóng vai trò kênh bắt tay, không giữ dữ liệu.

### Thông tin nhóm

| Nội dung     | Chi tiết                                |
| ------------ | --------------------------------------- |
| **Nhóm**     | Nhóm 5                                  |
| **Môn học**  | Lập trình Mạng (INT3304)                |
| **Trường**   | Trường Đại học Công nghệ – ĐHQGHN (UET) |
| **Mã nguồn** | `github.com/huykhanh1602/croc-p2p`      |

### Phân công module chính

| Module                       | Thư mục phụ trách                           | Nhiệm vụ chính                                                                |
| ---------------------------- | ------------------------------------------- | ----------------------------------------------------------------------------- |
| **Transport & NAT**          | [`internal/transport/`](internal/transport) | LAN discovery, STUN, QUIC hole punching, relay fallback, E2EE stream wrapping |
| **Security & PAKE**          | [`internal/security/`](internal/security)   | PAKE (P-256) + HKDF → khóa phòng 32-byte, AES-256-GCM                         |
| **Control Plane & Election** | [`internal/room/`](internal/room)           | Relay signaling, thành viên, heartbeat, bầu chọn & chuyển giao coordinator    |
| **Chunker & Swarm**          | [`internal/chunker/`](internal/chunker)     | Chia mảnh 512 KiB, bitfield, SHA-256 từng mảnh, tải đa nguồn _Rarest-First_   |

**Dùng chung:** [`pkg/protocol/types.go`](pkg/protocol/types.go) (kiểu dữ liệu
wire + interface), [`internal/p2p/node.go`](internal/p2p/node.go) (lắp ghép các
module thành một `Node`) và [`cmd/croc-p2p/main.go`](cmd/croc-p2p/main.go) (CLI).

---

## 2. Kiến trúc hệ thống

Hệ thống tách bạch hai mặt phẳng: **Control Plane** (điều khiển, đi qua relay công
khai `croc.schollz.com:9009`) và **Data Plane** (dữ liệu, ưu tiên đường trực tiếp
P2P).

### Sơ đồ kiến trúc (Mermaid)

```mermaid
flowchart TB
    subgraph CP["Control Plane — croc relay (croc.schollz.com:9009)"]
        L["<roomID>#lobby<br/>JOIN / PEER_LIST (plaintext)"]
        P["<roomID>#pake<br/>PAKE byte stream (raw)"]
        PR["<roomID>#<minID>-<maxID><br/>unicast control (AES-256-GCM)"]
        KA["Bộ lọc keepalive {0x01}"]
    end

    A["Peer A (Coordinator)"]
    B["Peer B (member)"]
    C["Peer C (member)"]

    A <--> L
    B <--> L
    C <--> L
    B <--> P
    C <--> P
    A <--> PR
    B <--> PR
    C <--> PR

    subgraph DP["Data Plane — P2P trực tiếp"]
        LAN["1) LAN Direct (QUIC/UDP)"]
        STUN["2) STUN + Simultaneous QUIC Hole Punching"]
        REL["3) Relay Fallback <roomID>#data-<minID>-<maxID>"]
    end

    A <==>|"Ưu tiên LAN → Hole Punch → Relay"| B
    A <==>|"Ưu tiên LAN → Hole Punch → Relay"| C
    B <==>|"Tải chéo mảnh (AES-256-GCM)"| C
```

### Sơ đồ luồng (ASCII)

```text
        ┌───────────────────────────────────────────────────────────────┐
        │             croc relay  (croc.schollz.com:9009)                │
        │  Control Plane: JOIN / PEER_LIST / PING / PONG / ELECT / LEAVE │
        │  Kênh: <roomID>#lobby · <roomID>#pake · <roomID>#<min>-<max>   │
        │  (mọi frame keepalive 1-byte {0x01} đều bị loại bỏ)            │
        └───────────────┬───────────────────────────────────────────────┘
                        │ signaling (control)
        ┌───────────────┼───────────────────────────────┐
        │               │                               │
   ┌────▼─────┐    ┌────▼─────┐                    ┌────▼─────┐
   │  Peer A  │    │  Peer B  │                    │  Peer C  │
   │Coordinator│   │  member  │                    │  member  │
   └────┬─────┘    └────┬─────┘                    └────┬─────┘
        │  1. PAKE handshake trên <roomID>#pake (P-256)   │
        │◄───────────────────────────────────────────────►│
        │  2. HKDF-SHA256 → Room Key 32B → AES-256-GCM    │
        │                                                 │
        │  3. Data Plane: LAN → STUN+HolePunch → Relay    │
        │     ChunkRequest / ChunkData (AES-256-GCM)      │
        │◄═══════════════ direct N–N ════════════════════►│
        │                                                 │
        │  4. Verify SHA-256 từng mảnh → BITFIELD/HAVE    │
        │  5. AssembleFile → verify SHA-256 toàn tệp      │
        └─────────────────────────────────────────────────┘
```

### Bốn cơ chế cốt lõi đã triển khai

#### 2.1. Xác thực PAKE & E2EE — [`internal/security/security.go`](internal/security/security.go)

- Bắt tay **PAKE** (`github.com/schollz/pake/v3`, đường cong **P-256**) trên một
  luồng byte riêng biệt ở relay room `<roomID>#pake`. Danh tính PAKE được ràng
  buộc với phòng: `croc-p2p/room/v1/<roomID>` và `croc-p2p/pair/v1`, nên một lần
  bắt tay thành công không thể bị tái sử dụng sang phòng khác.
- Khóa phòng **32-byte** được sinh bằng **HKDF-SHA256** từ khóa phiên PAKE, với
  `salt = "croc-p2p/PAKE/v1"` và `info = "croc-p2p/aes-256-gcm/room-key/v1/<roomID>"`.
- **Key confirmation** (HMAC-SHA256) đảm bảo sai mật khẩu sẽ thất bại ngay trong
  bắt tay (trả `protocol.ErrUnauthorized`).
- **AES-256-GCM** được áp dụng cho cả **Control Plane** (frame unicast trên pair
  room) lẫn **Data Plane** (mọi `PeerConn`). Nonce ngẫu nhiên được ghép trước bản
  mã. `Fingerprint()` trả về 8 byte đầu SHA-256 của khóa phòng để đối chiếu giữa
  các máy.

#### 2.2. Bầu chọn Coordinator phi tập trung — [`internal/room/manager.go`](internal/room/manager.go), [`internal/room/control.go`](internal/room/control.go)

- Mỗi peer được coordinator cấp một **`JoinOrder`** tăng dần (bắt đầu từ 1) trong
  `JOIN`/`PEER_LIST`. Coordinator là peer có **`JoinOrder` nhỏ nhất** còn online;
  thứ tự này giống nhau trên mọi máy nên quyết định bầu chọn có tính tất định.
- **Heartbeat** dùng `PING`/`PONG`: `PING` mang timestamp, `PONG` echo lại để ghép
  cặp và đo RTT. Coordinator ping mọi thành viên; **successor** (thành viên kế tiếp
  theo thứ tự join) ping coordinator; còn lại giữ im lặng và theo `PEER_LIST`.
- Khi coordinator im lặng quá `PeerTimeout` (mặc định 20s), **successor** tự nhận
  vai trò, tăng `Term`, phát `ELECT_COORDINATOR` và `PEER_LIST` mới (**Failover**).
  Khi coordinator rời mạng một cách êm ái (`LEAVE`), quyền cũng được chuyển giao
  ngay với `Term + 1`. Xung đột đồng hạng được phân xử bằng `Term` lớn hơn thắng.

#### 2.3. Tải chéo N–N (Swarm Chunker) — [`internal/chunker/`](internal/chunker)

- Cắt tệp thành các mảnh cố định **512 KiB** ([`swarm.go`](internal/chunker/swarm.go)).
- Theo dõi trạng thái mảnh bằng bitfield (`github.com/bits-and-blooms/bitset`),
  cập nhật `BITFIELD_UPDATE`/`HAVE` thời gian thực để peer khác tải được cả khi
  người dùng còn đang tải dở.
- Lập lịch **Rarest-First** ([`scheduler.go`](internal/chunker/scheduler.go)):
  mảnh nào ít nguồn nhất được yêu cầu trước; tối đa `Workers` (mặc định 8) yêu
  cầu song song, `PeerInflight` (mặc định 4) mỗi nguồn; retry có backoff và loại
  bỏ peer gửi dữ liệu sai.
- **Kiểm tra toàn vẹn SHA-256 trên từng mảnh** đối chiếu với `ChunkHashes` do
  người chia sẻ công bố (không tin hash do peer gửi), và **SHA-256 toàn tệp** khi
  lắp ráp. File đích ghi nguyên tử qua `.tmp` rồi `rename`.

#### 2.4. Đục lỗ NAT đa tầng — [`internal/transport/nat.go`](internal/transport/nat.go)

Thứ tự ưu tiên cho mỗi kết nối dữ liệu (`GetPeerConn`):

1. **LAN Direct** — dial trực tiếp `LocalAddr` với timeout ngắn (500ms).
2. **STUN + Simultaneous QUIC/UDP Hole Punching** — lấy bản đồ IP:port công khai
   qua STUN (`github.com/pion/stun`, mặc định `stun.l.google.com:19302`), vừa bắt
   tay QUIC vừa bắn probe để mở lỗ NAT hai chiều (4s).
3. **Relay Fallback** — nếu cả hai cách trên thất bại (ví dụ **Symmetric NAT**),
   chuyển dữ liệu qua relay room `<roomID>#data-<minID>-<maxID>`.

Quá trình khám phá còn lấy **hai mẫu STUN** từ hai socket khác nhau để **nhận diện
Symmetric NAT** và chủ động chuyển sang Relay. Dữ liệu QUIC chạy trên ALPN
`croc-p2p-data/1` với TLS tự ký (tính xác thực do E2EE đảm nhiệm, không dựa vào
chứng chỉ TLS).

---

## 3. Cấu trúc thư mục mã nguồn

```text
croc-p2p/
├── app.go                     # Wails App bindings (package main ở root cho Wails)
├── main.go                    # wails.Run: cấu hình cửa sổ + embed frontend/dist
├── cmd/
│   └── croc-p2p/
│       ├── main.go            # CLI: create / join / version + REPL tương tác
│       └── e2e_test.go        # Bộ Full-Stack E2E test 3 node
├── docs/                      # DESIGN, CHEATSHEET, hướng dẫn sử dụng, release notes
├── internal/
│   ├── p2p/
│   │   └── node.go            # Lắp ghép control + transport + chunker thành Node; truyền mảnh E2EE
│   ├── logging/
│   │   └── logging.go         # Logger ghi song song stderr + log.txt
│   ├── room/
│   │   ├── manager.go         # Logic phòng: thành viên, heartbeat, bầu chọn coordinator, PAKE
│   │   ├── control.go         # Xử lý bản tin control (JOIN/PEER_LIST/PING/ELECT/LEAVE)
│   │   ├── signaler.go        # Interface Signaler + StreamSignaler, retry waiting-room
│   │   ├── signaler_relay.go  # Signaler trên croc relay (lobby/pake/pair rooms, keepalive filter)
│   │   ├── signaler_local.go  # LocalNetwork trong bộ nhớ (dùng cho test)
│   │   ├── croc_dialer.go     # RelayDialer croc (FrameConn) cho control plane
│   │   └── *_test.go          # Unit test handshake/heartbeat/election/file/manager/signaler
│   ├── security/
│   │   ├── security.go        # PAKE (P-256) + HKDF + AES-256-GCM + key confirmation
│   │   └── security_test.go
│   ├── transport/
│   │   ├── nat.go             # Discovery, STUN, QUIC hole punching, relay fallback, secureStream
│   │   └── nat_test.go
│   └── chunker/
│       ├── swarm.go           # 512 KiB chunk, bitfield, lưu đĩa, SHA-256, lắp ráp tệp
│       ├── scheduler.go       # Lập lịch Rarest-First, retry/backoff, ban peer xấu
│       ├── wire.go            # Đóng khung bản tin ChunkRequest/ChunkData trên PeerConn
│       ├── swarm_test.go
│       └── wire_test.go
├── pkg/
│   └── protocol/
│       └── types.go           # Kiểu wire dùng chung, hằng số, sentinel error, interface
├── go.mod
├── go.sum
└── README.md
```

| Package              | Mô tả một dòng                                                                                  |
| -------------------- | ----------------------------------------------------------------------------------------------- |
| `cmd/croc-p2p`       | Điểm vào CLI và bộ E2E test 3 node.                                                             |
| `internal/p2p`       | Ghép các module thành `Node`; điều phối swarm, truyền mảnh E2EE, thống kê tải/phục vụ.          |
| `internal/room`      | Control Plane: signaling trên relay, thành viên, heartbeat, bầu chọn & chuyển giao coordinator. |
| `internal/security`  | Xác thực PAKE và mã hóa AES-256-GCM (E2EE) cho phòng.                                           |
| `internal/transport` | Khám phá mạng, STUN, đục lỗ QUIC/UDP, dự phòng relay, bọc `PeerConn` bằng E2EE.                 |
| `internal/chunker`   | Chia mảnh 512 KiB, bitfield, lập lịch tải đa nguồn _Rarest-First_, kiểm tra SHA-256.            |
| `pkg/protocol`       | Kiểu dữ liệu wire dùng chung, hằng số, lỗi chuẩn và các interface provider.                     |

---

## 4. Yêu cầu môi trường & Cài đặt

**Yêu cầu tối thiểu:** Go **1.22+**; phiên bản đang dùng để khởi tạo và kiểm thử
dự án là **Go 1.27.4** (khai báo trong [`go.mod`](go.mod)). Cần Git và kết nối
Internet để dùng STUN và croc relay công khai.

```bash
# 1. Clone mã nguồn
git clone https://github.com/huykhanh1602/croc-p2p.git
cd croc-p2p

# 2. Tải phụ thuộc
go mod download

# 3. Build toàn bộ module (kiểm tra biên dịch)
go build ./...

# 4. Build binary CLI (Windows)
go build -o croc-p2p.exe ./cmd/croc-p2p
```

### Phụ thuộc cốt lõi

| Thư viện                            | Mục đích                                         |
| ----------------------------------- | ------------------------------------------------ |
| `github.com/schollz/pake/v3`        | Bắt tay PAKE (P-256) để xác thực phòng           |
| `golang.org/x/crypto/hkdf`          | Dẫn xuất khóa phòng 32-byte (HKDF-SHA256)        |
| `github.com/schollz/croc/v10`       | Relay client (control plane) + framing kiểu croc |
| `github.com/pion/stun`              | Khám phá địa chỉ công khai cho NAT traversal     |
| `github.com/quic-go/quic-go`        | Transport UDP/QUIC và đục lỗ NAT                 |
| `github.com/bits-and-blooms/bitset` | Bitfield trạng thái mảnh trong swarm             |

---

## 5. Hướng dẫn sử dụng CLI

### 5.1. Cờ dòng lệnh (`create` / `join` / `version`)

| Lệnh      | Cờ         | Bắt buộc | Mặc định                | Ý nghĩa                                         |
| --------- | ---------- | :------: | ----------------------- | ----------------------------------------------- |
| `create`  | `--room`   |    ✔     | —                       | ID phòng cần tạo                                |
| `create`  | `--secret` |    ✔     | —                       | Mật khẩu dùng chung cho bắt tay PAKE            |
| `create`  | `--relay`  |          | `croc.schollz.com:9009` | Địa chỉ croc relay cho control plane + fallback |
| `join`    | `--room`   |    ✔     | —                       | ID phòng cần tham gia                           |
| `join`    | `--secret` |    ✔     | —                       | Mật khẩu dùng chung cho bắt tay PAKE            |
| `join`    | `--relay`  |          | `croc.schollz.com:9009` | Địa chỉ croc relay                              |
| `version` | —          |    —     | —                       | In phiên bản giao thức (`0.1.0`)                |

> **Lưu ý:** thư mục lưu tệp khi tải về **không** đặt bằng một cờ CLI; nó được chỉ
> định theo từng lần tải qua đối số thứ hai của lệnh `get <name> [đích]`. Nếu bỏ
> trống, tệp được ghi ra thư mục hiện hành với đúng tên tệp gốc.

### 5.2. Lệnh tương tác trong phiên (`create`/`join`)

Sau khi vào phòng, chương trình mở một REPL. Các lệnh hỗ trợ:

| Lệnh                    | Mô tả                                                                 |
| ----------------------- | --------------------------------------------------------------------- |
| `peers`                 | Liệt kê thành viên phòng và đánh dấu coordinator.                     |
| `files`                 | Liệt kê các tệp đã được công bố trong phòng (`id`, `size`, `chunks`). |
| `share <đường-dẫn>`     | Chia mảnh (512 KiB) một tệp cục bộ và công bố cho cả phòng.           |
| `get <tên-file> [đích]` | Tải một tệp đã công bố (đa nguồn), ghi ra `[đích]` hoặc tên gốc.      |
| `help`                  | In lại danh sách lệnh.                                                |
| `exit` / `quit`         | Rời phòng và thoát.                                                   |

### 5.3. Kịch bản Demo 3 máy

Giả sử ba máy trên mạng khác nhau (hoặc ba terminal), cùng dùng phòng
`demo5` và mật khẩu `matkhau-phong`.

**Bước 1 — Máy A tạo phòng (trở thành coordinator):**

```bash
./croc-p2p.exe create --room demo5 --secret matkhau-phong
# room "demo5" created
# coordinator: <hostname> (<peerID>)
# room key fingerprint: <hex>
# session ready. commands: peers | files | share <path> | get <name> [out] | exit
```

**Bước 2 — Từ chối mật khẩu sai (máy D thử vào với mật khẩu khác):**

```bash
./croc-p2p.exe join --room demo5 --secret SAI-MAT-KHAU
# croc-p2p: room: PAKE authentication failed ... : protocol: unauthorized
```

Hãy chứng minh phòng vẫn dùng được: máy B và C vẫn join thành công với mật khẩu
đúng.

**Bước 3 — Máy B và C join đúng mật khẩu:**

```bash
./croc-p2p.exe join --room demo5 --secret matkhau-phong
# joined room "demo5" as <hostname> (<peerID>)
# room key fingerprint: <hex>     ← phải trùng fingerprint của máy A
# peers (N):
#   - <hostname-A> (<idA>) [coordinator]
#   ...
```

**Bước 4 — Máy A chia sẻ tệp:**

```text
demo5> share ./du-lieu.zip
# announced du-lieu.zip (52428800 bytes, 100 chunks, sha256=<hex>)
```

**Bước 5 — Máy B tải tệp (B trở thành seeder thứ hai):**

```text
demo5> get du-lieu.zip ./b-du-lieu.zip
# downloaded du-lieu.zip -> ./b-du-lieu.zip (sha256=<hex>)
```

**Bước 6 — Máy C tải chéo N–N từ nhiều seeder (A và B):**

```text
demo5> files
# files (1):
#   - du-lieu.zip  id=<hex>  size=52428800  chunks=100
demo5> get du-lieu.zip ./c-du-lieu.zip
# downloaded du-lieu.zip -> ./c-du-lieu.zip (sha256=<hex>)
```

**Bước 7 — Kiểm tra toàn vẹn SHA-256:**

```bash
# Windows PowerShell
(Get-FileHash .\du-lieu.zip  -Algorithm SHA256).Hash
(Get-FileHash .\c-du-lieu.zip -Algorithm SHA256).Hash
# Hai giá trị phải giống nhau và trùng với sha256 khi share.
```

**Bước 8 — Kiểm tra Failover (No Single Point of Failure):**

Trong khi phiên A/B/C còn chạy, nhấn `Ctrl+C` hoặc gõ `exit` trên máy A
(coordinator). Trên máy B/C, chờ heartbeat quá hạn rồi xem lại:

```text
demo5> peers
# peers (2):
#   - <hostname-B> (<idB>) [coordinator, online]   ← B kế nhiệm
#   - <hostname-C> (<idC>) [member, online]
```

B (hoặc thành viên kế nhiệm theo `JoinOrder`) tự nhận vai trò coordinator mà
không cần thao tác gì thêm; phòng tiếp tục chia sẻ/tải bình thường.

---

## 6. Giao thức bản tin dùng chung

Các bản tin control dùng envelope `ControlMessage` trong
[`pkg/protocol/types.go`](pkg/protocol/types.go):

| Loại                | Ý nghĩa                                              |
| ------------------- | ---------------------------------------------------- |
| `JOIN`              | Peer yêu cầu vào phòng (sau khi PAKE thành công)     |
| `PEER_LIST`         | Coordinator phát danh sách thành viên + danh mục tệp |
| `FILE_ANNOUNCE`     | Công bố `FileMeta` của một tệp (kèm `ChunkHashes`)   |
| `BITFIELD_UPDATE`   | Cập nhật trạng thái mảnh của một peer                |
| `PING` / `PONG`     | Kiểm tra sống/chết, đo RTT (PONG echo timestamp)     |
| `ELECT_COORDINATOR` | Chuyển giao coordinator kèm `Term` mới               |
| `LEAVE`             | Peer rời phòng                                       |
| `ERROR`             | Báo lỗi control plane                                |

Chuyển mảnh dữ liệu dùng khung `ChunkRequest`/`ChunkData` trên một `PeerConn` đã
mã hóa E2EE (xem [`internal/chunker/wire.go`](internal/chunker/wire.go) và
[`internal/p2p/node.go`](internal/p2p/node.go)).

Các `interface` chuẩn để các module tương tác độc lập:

- `SecurityProvider` — PAKE + AES-256-GCM.
- `TransportProvider` — LAN/STUN/QUIC/relay.
- `RoomManager` — quản lý phòng + heartbeat + election.
- `ChunkManager` — chia mảnh + bitfield + swarm download.

### Kênh trên croc relay

| Kênh                            | Vai trò                                                     | Mã hóa            |
| ------------------------------- | ----------------------------------------------------------- | ----------------- |
| `<roomID>#lobby`                | Waiting room: newcomer gặp coordinator (`JOIN`/`PEER_LIST`) | plaintext         |
| `<roomID>#pake`                 | Luồng byte thô cho bắt tay PAKE                             | — (chính là PAKE) |
| `<roomID>#<minID>-<maxID>`      | Kênh unicast giữa hai peer (control sau khi có khóa)        | AES-256-GCM       |
| `<roomID>#data-<minID>-<maxID>` | Dự phòng dữ liệu khi không đục lỗ được NAT                  | AES-256-GCM       |

Mọi bản tin relay đều đi qua **bộ lọc keepalive**: frame giữ 1 byte `{0x01}` do
relay phát định kỳ bị loại bỏ để không làm hỏng bộ giải mã khung.

---

## 7. Kiểm thử tự động

```bash
# Chạy toàn bộ unit test
go test ./...

# Chạy test kèm Race Detector (khuyến nghị trước khi commit)
go test -race ./...

# Chạy riêng bộ Full-Stack E2E 3 node (real LocalNetwork + QUIC loopback + AES-GCM)
go test -v -race -run TestE2E ./cmd/croc-p2p
```

Bộ E2E trong [`cmd/croc-p2p/e2e_test.go`](cmd/croc-p2p/e2e_test.go) gồm 3 kịch bản
full-stack (control plane, data plane QUIC thật trên loopback, `PeerConn` AES-256-GCM
thật và chunker swarm thật):

- `TestE2EPakeAuthenticationAndJoin` — mật khẩu sai bị từ chối, ba node cùng
  fingerprint khóa phòng, coordinator đúng.
- `TestE2ESwarmDownloadMultiSource` — A share, B tải (thành seeder), C tải chéo
  từ **cả A lẫn B**, kết quả trùng khớp byte-for-byte và SHA-256.
- `TestE2ECoordinatorFailover` — tắt coordinator đột ngột, successor kế nhiệm và
  cả phòng hội tụ về coordinator mới.

Các unit test module nằm trong từng package: `internal/room/*_test.go`
(handshake, heartbeat, election, file, manager, signaler),
`internal/security/security_test.go`, `internal/transport/nat_test.go`,
`internal/chunker/{swarm,wire}_test.go`.

---

## 8. Ghi chú thiết kế

- **Control Plane qua relay công khai** chỉ dùng để bắt tay và trao đổi metadata;
  **dữ liệu không bao giờ ở dạng plaintext** trên relay, và nếu đục lỗ NAT thành
  công thì dữ liệu đi trực tiếp P2P.
- **Tính xác thực đến từ khóa phòng** (PAKE + E2EE), không từ chứng chỉ TLS của
  kênh QUIC (TLS tự ký, `InsecureSkipVerify`), nên kẻ đứng giữa không thể giả mạo
  dữ liệu dù chặn được kênh.
- **Không có điểm chết đơn:** relay chỉ là kênh signaling; khi coordinator mất,
  bầu chọn dựa trên `JoinOrder` + `Term` đảm bảo hội tụ về một leader mới.
- **Chịu lỗi:** tải swarm giữ tiến độ trong bitfield nên có thể tải tiếp sau khi
  nguồn mới tham gia; scheduler loại peer xấu nhưng vẫn hoàn tất phần còn lại.

---

## 9. Giao diện Desktop (Wails + React)

Bản desktop dùng **Wails v2** bọc đúng `p2p.Node` của CLI, nên backend không bị
nhân bản logic. Đặc tả giao diện (bố cục qBittorrent-style, token màu, typography,
contract binding) nằm trong [`docs/DESIGN.md`](docs/DESIGN.md).

```text
app.go           # App bindings: CreateRoom/JoinRoom/ShareFiles/StartDownload...
                 # + ticker swarm:progress 150ms và swarm:chunkmap 500ms
main.go          # wails.Run: 960x640, MinWidth 800, MinHeight 540, embed frontend/dist
cmd/croc-p2p/    # CLI + REPL (main.go)
frontend/
├── src/store/    # Zustand: session, transfer (150ms), bitfield (500ms), ui
├── src/components/ # TopToolbar, Sidebar, TransferTable, Inspector (Peers/Chunks/General)
└── src/lib/bridge.ts # cầu nối window.go.main.App + mock backend cho browser preview
```

Hai nhịp cập nhật tách biệt để 150ms tick không re-render toàn app:

- **150ms** — `swarm:progress`: mỗi dòng bảng tự vẽ thanh tiến trình và các cột số
  bằng `ref` + `transform: scaleX()` ngoài React; chỉ sub-store `transfer` nhận tick.
- **500ms** — `swarm:chunkmap`: chỉ stream khi tab **Chunks** đang mở
  (`WatchChunks`/`UnwatchChunks`), vẽ lưới bitfield bằng `<canvas>`.

### Lệnh chạy

> Repo có sẵn `frontend/dist/.gitkeep` nên `go build ./...` / `go test ./...` chạy được
> ngay sau khi clone; asset thật trong `frontend/dist` (đã ignore) chỉ được tạo khi
> chạy `npm run build` (cần cho bản desktop đầy đủ UI).

```bash
# 1. Build frontend rồi build binary desktop (frontend/dist được nhúng vào exe)
cd frontend && npm install && npm run build
cd ..

# 2. Wails CLI chạy từ thư mục gốc repo (app.go + main.go là package main Wails)
wails build

# Hoặc binary Windows chuẩn của Wails (tags desktop,production + windowsgui)
go build -tags "desktop,production" -ldflags "-w -s -H windowsgui" -o croc-p2p-desktop.exe .

# 3. Chạy app
./croc-p2p-desktop.exe

# Xem trước giao diện trên browser (mock backend, có swarm demo ảo)
cd frontend && npm run dev

# Nếu đã cài Wails CLI: go install github.com/wailsapp/wails/v2/cmd/wails@latest
wails dev
```

Biến môi trường `CROC_P2P_RELAY` cho phép đổi relay khỏi mặc định
`croc.schollz.com:9009`.
