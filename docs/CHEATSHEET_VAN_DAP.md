# CHEAT SHEET VẤN ĐÁP — croc-p2p (Nhóm 5, INT3304)

> Tài liệu ôn thi vấn đáp: cơ chế hoạt động, sơ đồ, con số cần nhớ, và bộ câu hỏi bắt bẻ kèm câu trả lời ngắn.
> Nguồn chuẩn: [`README.md`](../README.md), [`DESIGN.md`](DESIGN.md) và mã nguồn trong [`internal/`](../internal).

---

## 0. Câu chốt 30 giây (elevator pitch)

> **croc-p2p** biến giao thức truyền file 1–1 của [`croc`](https://github.com/schollz/croc) thành mạng **N–N (swarm)** trong một "phòng": nhiều peer cùng chia sẻ và tải chéo các mảnh **512 KiB** của một tệp. Control plane (bắt tay, danh sách thành viên) đi qua relay công khai `croc.schollz.com:9009`; **data plane** ưu tiên **LAN → đục lỗ QUIC/STUN → relay fallback**. Mọi frame control unicast và mọi mảnh dữ liệu đều **AES-256-GCM E2EE** bằng khóa phòng sinh từ **PAKE P-256**. Quyền coordinator được **bầu tất định** theo `JoinOrder` và tự failover, nên relay không phải điểm chết đơn và không bao giờ thấy plaintext dữ liệu.

---

## 1. Kiến trúc tổng thể

### 1.1 Sơ đồ khối (module)

```mermaid
flowchart TB
    subgraph CLI["cmd/croc-p2p (CLI)"]
      REPL["create / join / share / get"]
    end
    subgraph DESK["desktop (Wails + React)"]
      APP["app.go bindings"]
    end
    NODE["internal/p2p · Node\n(ghép 3 module + truyền mảnh E2EE)"]
    ROOM["internal/room · Manager\ncontrol plane + election + heartbeat"]
    SEC["internal/security · PAKE\nP-256 + HKDF + AES-256-GCM"]
    TR["internal/transport · Transport\nLAN / STUN / QUIC / relay"]
    CH["internal/chunker · Manager\n512 KiB + bitfield + swarm"]
    PROTO["pkg/protocol · types\nwire types + interfaces"]

    CLI --> NODE
    DESK --> NODE
    NODE --> ROOM
    NODE --> TR
    NODE --> CH
    ROOM --> SEC
    TR --> SEC
    CH --> PROTO
    ROOM --> PROTO
    TR --> PROTO
```

### 1.2 Hai mặt phẳng (Control vs Data)

```text
        ┌───────────────────────────────────────────────────────────────┐
        │             croc relay  (croc.schollz.com:9009)                │
        │  <roomID>#lobby   : JOIN / PEER_LIST (plaintext)              │
        │  <roomID>#pake    : luồng byte PAKE (chính là bắt tay)         │
        │  <roomID>#A-B     : unicast control  (AES-256-GCM)            │
        │  <roomID>#data-A-B: dự phòng dữ liệu (AES-256-GCM)            │
        │  Lọc bỏ frame keepalive 1 byte {0x01}                          │
        └───────────────┬───────────────────────────────────────────────┘
                        │ signaling
        ┌───────────────┼───────────────────────────────┐
   ┌────▼─────┐    ┌────▼─────┐                    ┌────▼─────┐
   │  Peer A  │    │  Peer B  │                    │  Peer C  │
   │Coordinator│   │  member  │                    │  member  │
   └────┬─────┘    └────┬─────┘                    └────┬─────┘
        │  1. PAKE trên #pake → 2. HKDF → RoomKey 32B    │
        │  3. Data Plane: LAN → STUN+HolePunch → Relay    │
        │◄══════════ ChunkRequest/ChunkData (E2EE) ══════►│
        │  4. Verify SHA-256 từng mảnh → BITFIELD/HAVE    │
        │  5. AssembleFile → verify SHA-256 toàn tệp       │
```

### 1.3 Luồng một phiên tải (sequence)

```mermaid
sequenceDiagram
    participant A as Peer A (Coordinator)
    participant R as croc relay
    participant B as Peer B
    A->>R: CreateRoom → giữ #lobby
    B->>R: dial #pake
    A->>R: Accept #pake
    Note over A,B: PAKE P-256 + key confirmation (HMAC)
    A-->>B: RoomKey (sau HKDF) — hai bên tự tính, không truyền khóa
    B->>R: JOIN + AuthToken=HMAC(RoomKey, roomID:peerID)
    R->>A: JOIN (qua lobby)
    A->>R: PEER_LIST (roster + file catalog), flags coordinator
    A->>B: FILE_ANNOUNCE (FileMeta + ChunkHashes)
    B->>A: get file → GetPeerConn (LAN→STUN→relay)
    B->>A: ChunkRequest[index] (qua PeerConn E2EE)
    A-->>B: ChunkData + SHA256
    B->>B: verify hash → setBit → BITFIELD_UPDATE/HAVE
    B->>B: AssembleFile → .tmp → rename (verify SHA-256)
```

---

## 2. Các con số & hằng số phải nhớ

| Hằng số                 | Giá trị                   | Nơi khai báo                                              |
| ----------------------- | ------------------------- | --------------------------------------------------------- |
| Kích thước mảnh         | **512 KiB**               | [`ChunkSize`](../pkg/protocol/types.go:26)                |
| Khóa phòng              | **32 byte** (AES-256)     | [`RoomKeySize`](../pkg/protocol/types.go:29)              |
| Heartbeat               | **5 s**                   | [`DefaultHeartbeatInterval`](../pkg/protocol/types.go:32) |
| Peer timeout (failover) | **20 s**                  | [`DefaultPeerTimeout`](../pkg/protocol/types.go:33)       |
| Relay mặc định          | `croc.schollz.com:9009`   | [`DefaultRelay`](../pkg/protocol/types.go:23)             |
| Worker tải song song    | **8**                     | [`defaultWorkers`](../internal/chunker/swarm.go:39)       |
| Request/peer tối đa     | **4**                     | [`defaultPeerInflight`](../internal/chunker/swarm.go:40)  |
| Dial timeout tổng       | **10 s**                  | [`defaultDialTimeout`](../internal/transport/nat.go:52)   |
| LAN direct timeout      | ~**500 ms**               | [`nat.go`](../internal/transport/nat.go)                  |
| Cửa sổ hole punch       | ~**4 s**                  | [`nat.go`](../internal/transport/nat.go)                  |
| STUN server             | `stun.l.google.com:19302` | [`nat.go`](../internal/transport/nat.go:42)               |
| ALPN QUIC data          | `croc-p2p-data/1`         | [`nat.go`](../internal/transport/nat.go)                  |
| Protocol version        | `0.1.0`                   | [`ProtocolVersion`](../pkg/protocol/types.go:19)          |

---

## 3. Bốn cơ chế cốt lõi (nói to, rõ, có số)

### 3.1 PAKE + E2EE — [`internal/security/security.go`](../internal/security/security.go)

- Bắt tay **PAKE** (`schollz/pake/v3`, đường cong **P-256**) trên luồng byte riêng `#pake`.
- Danh tính PAKE ràng buộc phòng: `croc-p2p/room/v1/<roomID>` và `croc-p2p/pair/v1` → **không tái sử dụng** bắt tay sang phòng khác.
- **HKDF-SHA256**(sharedSecret, salt=`croc-p2p/PAKE/v1`, info=`.../room-key/v1/<roomID>`) → **khóa phòng 32 B**.
- **Key confirmation** bằng HMAC-SHA256 → sai mật khẩu fail ngay với `protocol.ErrUnauthorized`.
- **AES-256-GCM**: nonce ngẫu nhiên **ghép trước** ciphertext; dùng cho **cả control frame unicast lẫn `PeerConn` dữ liệu**.
- `Fingerprint()` = 8 byte đầu SHA-256 của khóa phòng → để 2 máy so khớp.
- **JOIN authentication**: `AuthToken = HMAC-SHA256(RoomKey, roomID + ":" + peer.ID)` — chứng minh đã hoàn tất PAKE, chặn kẻ chèn JOIN giả ([`control.go:231`](../internal/room/control.go:231)).

### 3.2 Bầu coordinator phi tập trung — [`internal/room/manager.go`](../internal/room/manager.go)

- Mỗi peer nhận `JoinOrder` tăng dần (từ 1) trong JOIN/PEER_LIST. **Coordinator = JoinOrder nhỏ nhất còn online**; hòa thì so `PeerID` nhỏ hơn → **tất định trên mọi máy**.
- Heartbeat PING/PONG: coordinator ping tất cả; **chỉ successor** (người kế tiếp theo thứ tự) ping coordinator → traffic **tuyến tính O(N)**, không bùng nổ O(N²).
- Coordinator im lặng > `PeerTimeout` (20 s) → successor tự nhận vai, **Term+1**, phát `ELECT_COORDINATOR` + `PEER_LIST` mới.
- **Xung đột/split-brain**: `Term` cao hơn thắng, coordinator cũ tự xuống vai. LEAVE êm ái → chuyển giao ngay, không phải chờ timeout.

### 3.3 Swarm chunker — [`internal/chunker/`](../internal/chunker)

- Cắt tệp **512 KiB**, theo dõi bằng **bitfield** (`bits-and-blooms/bitset`).
- Cập nhật `BITFIELD_UPDATE`/`HAVE` thời gian thực → peer vừa tải xong mảnh có thể phục vụ ngay (multi-source).
- Lập lịch **Rarest-First**: mảnh ít nguồn nhất ưu tiên trước; tối đa **8 worker**, **4 request/peer**; retry có backoff; **ban peer gửi dữ liệu sai**.
- **Tin hash của chủ tệp, không tin hash của peer gửi**: so từng mảnh với `ChunkHashes` do sharer công bố, và SHA-256 toàn tệp khi lắp ráp. Ghi **nguyên tử** `.tmp` → `rename`.

### 3.4 NAT traversal — [`internal/transport/nat.go`](../internal/transport/nat.go)

Thứ tự cho mỗi kết nối dữ liệu:

1. **LAN direct** — dial `LocalAddr`, timeout ngắn (~500 ms).
2. **STUN + simultaneous QUIC/UDP hole punching** — lấy IP:port công khai, vừa bắt tay QUIC vừa bắn probe mở NAT hai chiều (~4 s).
3. **Relay fallback** — nếu thất bại (điển hình **Symmetric NAT**) → đi qua `<roomID>#data-A-B`.

- Lấy **2 mẫu STUN** từ 2 socket để **nhận diện Symmetric NAT** và chủ động chuyển relay.
- QUIC dùng TLS tự ký (`InsecureSkipVerify`), **tính xác thực đến từ E2EE room key**, không từ chứng chỉ TLS.

### 3.5 Keepalive {0x01}

- Relay croc phát frame 1 byte `{0x01}` định kỳ để giữ NAT.
- **Control plane**: [`recvControl()`](../internal/room/signaler_relay.go:694) bỏ qua qua `isKeepaliveFrame`.
- **Data plane**: [`commStream.Read`](../internal/transport/nat.go:1002) bỏ `len==1 && b[0]==0x01`.
- Nếu không lọc → bộ giải mã length-prefixed JSON sẽ hiểu nhầm 0x01 là kích thước frame → hỏng handshake.

---

## 4. Cấu trúc dữ liệu wire (nhớ tên + ý nghĩa)

| Kiểu                     | Ý nghĩa                                                                       | File                                           |
| ------------------------ | ----------------------------------------------------------------------------- | ---------------------------------------------- |
| `ControlMessage`         | Envelope control: `Version/Type/RoomID/SenderID/Term/Seq/Timestamp` + payload | [`types.go:181`](../pkg/protocol/types.go:181) |
| `PeerInfo`               | Thành viên: `ID/Addr/LocalAddr/NAT/JoinOrder/Coordinator/Status`              | [`types.go:99`](../pkg/protocol/types.go:99)   |
| `FileMeta`               | Metadata tệp: `Size/ChunkSize/NumChunks/SHA256/ChunkHashes[]`                 | [`types.go:117`](../pkg/protocol/types.go:117) |
| `BitfieldUpdate`         | Trạng thái mảnh của một peer                                                  | [`types.go:136`](../pkg/protocol/types.go:136) |
| `JoinPayload`            | `Peer + AuthToken` (HMAC)                                                     | [`types.go:174`](../pkg/protocol/types.go:174) |
| `ChunkRequest/ChunkData` | Yêu cầu/trả một mảnh trên `PeerConn`                                          | [`types.go:150`](../pkg/protocol/types.go:150) |
| `ElectionInfo`           | `CoordinatorID + Term + Reason`                                               | [`types.go:143`](../pkg/protocol/types.go:143) |

Message types: `JOIN`, `JOIN_ACK`, `PEER_LIST`, `FILE_ANNOUNCE`, `BITFIELD_UPDATE`, `PING`, `PONG`, `ELECT_COORDINATOR`, `LEAVE`, `ERROR`.

---

## 5. Bảng "module → file → một dòng"

| Package              | File chính                                                                                                                                                                                               | Trách nhiệm                                                   |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `pkg/protocol`       | [`types.go`](../pkg/protocol/types.go)                                                                                                                                                                   | Kiểu wire, hằng số, sentinel error, interface provider        |
| `internal/security`  | [`security.go`](../internal/security/security.go)                                                                                                                                                        | PAKE P-256, HKDF, AES-256-GCM, fingerprint                    |
| `internal/room`      | [`manager.go`](../internal/room/manager.go), [`control.go`](../internal/room/control.go), [`signaler_relay.go`](../internal/room/signaler_relay.go), [`croc_dialer.go`](../internal/room/croc_dialer.go) | Thành viên, heartbeat, election, PAKE stream, relay signaling |
| `internal/transport` | [`nat.go`](../internal/transport/nat.go)                                                                                                                                                                 | LAN/STUN/QUIC/relay, secureStream                             |
| `internal/chunker`   | [`swarm.go`](../internal/chunker/swarm.go), [`scheduler.go`](../internal/chunker/scheduler.go), [`wire.go`](../internal/chunker/wire.go)                                                                 | Chia mảnh, bitfield, rarest-first, hash verify                |
| `internal/p2p`       | [`node.go`](../internal/p2p/node.go)                                                                                                                                                                     | Ghép 3 module, truyền mảnh E2EE, thống kê                     |
| `cmd/croc-p2p`       | [`main.go`](../cmd/croc-p2p/main.go)                                                                                                                                                                     | CLI + REPL                                                    |
| root (Wails app)     | [`app.go`](../app.go), [`main.go`](../main.go)                                                                                                                                                           | Wails app, bindings, ticker progress                          |

---

## 6. BỘ CÂU HỎI BẮT BẺ (kèm đáp án ngắn)

### A. Kiến trúc & lựa chọn thiết kế

1. **Tại sao vẫn dùng relay của croc mà không tự viết signaling?**
   → Tận dụng relay NAT-friendly ổn định của croc làm kênh bắt tay; ta chỉ cần "gặp nhau" để PAKE, dữ liệu đi P2P. Tự viết server signaling là điểm chết đơn mới.
2. **Relay có thấy nội dung tệp không?**
   → Không. Data mặc định đi direct; kể cả khi fallback `#data-A-B`, mọi byte đã AES-256-GCM. Relay chỉ thấy ciphertext và metadata kênh.
3. **Vì sao tách control plane và data plane?**
   → Control nhỏ, cần tin cậy/nhất quán (roster, election) nên đi relay; data lớn, cần băng thông nên ưu tiên direct. Tách ra để tối ưu cả hai.
4. **N–N khác gì so với BitTorrent?**
   → Cùng ý tưởng swarm/rarest-first/bitfield, nhưng có thêm **PAKE room key** cho phép "phòng riêng có mật khẩu" và coordinator/roster tất định; không có tracker/DHT.

### B. Bảo mật (hay bị xoáy nhất)

5. **Vì sao dùng PAKE mà không hash mật khẩu rồi so sánh?**
   → Hash-and-compare phải gửi hash qua mạng → lộ để offline brute-force và dễ bị replay. PAKE chứng minh "cùng biết mật khẩu" **mà không lộ mật khẩu/hash**, chống nghe lén và MITM offline.
6. **Nếu relay độc hại (MITM) thì sao?**
   → Relay có thể chặn kênh nhưng không tạo được khóa phòng: PAKE bind với `roomID`, key confirmation HMAC sẽ fail nếu hai bên không cùng secret. TLS của QUIC tự ký nên ta **không** tin TLS, ta tin room key.
7. **Kẻ chèn JOIN giả vào lobby thì sao?**
   → JOIN phải kèm `AuthToken = HMAC(RoomKey, roomID:peerID)`; không chạy được PAKE thì không tính được token → coordinator từ chối `ErrUnauthorized` ([`control.go:231`](../internal/room/control.go:231), test [`handshake_test.go`](../internal/room/handshake_test.go:64)).
8. **Nonce AES-GCM có bị trùng không?**
   → Nonce ngẫu nhiên 12 B sinh từ `crypto/rand` cho mỗi lần mã hóa, ghép trước ciphertext. Xác suất trùng trong một khóa là cực nhỏ; hướng nâng cấp là counter nonce nếu cần tuyệt đối.
9. **Tại sao `InsecureSkipVerify=true` mà vẫn an toàn?**
   → Vì xác thực và toàn vẹn nằm ở lớp E2EE phía trên (AES-GCM với room key), không dựa vào chứng chỉ TLS. QUIC/TLS chỉ là ống dẫn.
10. **Fingerprint để làm gì? Nó có lộ khóa không?**
    → Để người dùng 2 máy đối chiếu "cùng phòng" (out-of-band). Chỉ là 8 byte đầu SHA-256 của khóa, không đủ để khôi phục khóa.

### C. Đồng thuận & chịu lỗi

11. **Ai là coordinator? Làm sao mọi máy thống nhất?**
    → Peer có `JoinOrder` nhỏ nhất còn online; hòa thì `PeerID` nhỏ hơn. Roster giống nhau ⇒ kết quả giống nhau trên mọi máy.
12. **Nếu coordinator chết đột ngột?**
    → Successor phát hiện coordinator im > 20 s → tự nhận vai, `Term+1`, phát `ELECT_COORDINATOR`; các peer cập nhật theo Term cao hơn.
13. **Split-brain khi coordinator chỉ chậm (không chết)?**
    → Successor đã tăng Term; coordinator cũ thấy Term cao hơn thì **tự xuống vai** thay vì tranh chấp → hội tụ về một leader.
14. **Heartbeat có gây bão O(N²) không?**
    → Không. Coordinator ping mọi người, nhưng **chỉ successor** ping lại coordinator → O(N) message mỗi chu kỳ.
15. **`JoinOrder=0` (chưa biết) thì sao?**
    → Bị xếp **cuối** (coi như join trễ nhất) để không "vô tình" thừa kế quyền coordinator ([`manager.go:984`](../internal/room/manager.go:984)).

### D. Swarm & toàn vẹn dữ liệu

16. **Sao biết peer gửi mảnh sai?**
    → So SHA-256 mảnh với `ChunkHashes` do **sharer gốc** công bố, không tin hash peer gửi. Sai nhiều lần → **ban peer** đó, chunk trả lại pool.
17. **Rarest-first để làm gì?**
    → Tránh mảnh hiếm bị bỏ sót đến cuối (long tail), cân bằng tải và tăng khả năng hoàn tất khi nguồn rời mạng.
18. **Tải dở thì tắt máy, mất tiến độ không?**
    → Không. Bitfield + file `.part` giữ trạng thái; mở lại tải tiếp các mảnh còn thiếu. Ghi đích nguyên tử qua `.tmp` rồi `rename`.
19. **Một peer vừa tải vừa phục vụ được không?**
    → Được, đó là **multi-source**: mỗi mảnh tải xong phát `HAVE`/`BITFIELD_UPDATE`, peer khác fetch ngay từ nó.
20. **File rất lớn (nhiều GB) thì sao?**
    → Bitfield nén theo bit (bitset), chunk 512 KiB; bộ nhớ bitfield ~N/8 byte. Điểm nghẽn là I/O và số chunk, không phải RAM bitfield.

### E. NAT & mạng

21. **Khi nào phải dùng relay cho dữ liệu?**
    → Khi LAN và hole-punch đều fail, điển hình **Symmetric NAT** hoặc firewall chặn UDP → fallback `#data-A-B`.
22. **Làm sao phát hiện Symmetric NAT?**
    → Lấy 2 mẫu STUN từ 2 socket; nếu ánh xạ cổng khác nhau cho cùng nguồn ⇒ symmetric ⇒ chủ động chuyển relay.
23. **Vì sao dùng QUIC/UDP thay vì TCP?**
    → Hole punching dễ hơn với UDP, ít head-of-line blocking, hợp nhiều luồng song song; QUIC có sẵn TLS 1.3 và multiplex.

### F. Kiểm thử & chất lượng

24. **Đã test những gì?**
    → Unit test từng module (`room`, `security`, `transport`, `chunker`, `p2p`, `protocol`) + **E2E 3 node** full-stack: `TestE2EPakeAuthenticationAndJoin`, `TestE2ESwarmDownloadMultiSource`, `TestE2ECoordinatorFailover`, chạy `go test -race`.
25. **E2E có dùng mạng thật không?**
    → Không cần Internet: dùng `LocalNetwork` in-process + QUIC loopback + AES-GCM thật, nên test ổn định và tất định.
26. **Đo độ phủ test?**
    → `pkg/protocol` 100%; phần network của `internal/p2p` được phủ bởi E2E `cmd/croc-p2p`.

### G. Câu hỏi "khó" / giới hạn (trả lời trung thực sẽ ghi điểm)

27. **Hệ thống chịu được tối đa bao nhiêu peer?**
    → Thiết kế hướng O(N) control; nhưng mỗi cặp peer có kênh unicast và coordinator giữ lobby. Với N lớn, coordinator thành điểm nóng → giới hạn thực tế ở mức hàng chục peer/phòng; hướng mở rộng là gossip/multi-lobby.
28. **Nếu chính coordinator là kẻ tấn công?**
    → Nó biết room key (vì biết mật khẩu) nên là thành viên hợp lệ; nó có thể làm sai roster nhưng **không thể giả mạo dữ liệu** vượt qua SHA-256 của sharer gốc. Mô hình tin cậy là "trust the room members".
29. **Không có mật khẩu mạnh thì sao?**
    → PAKE chống nghe lén nhưng **không** chống brute-force online nếu kẻ tấn công thử join nhiều lần. Cần rate-limit / mật khẩu mạnh (hướng nâng cấp).
30. **Relay chết hẳn thì sao?**
    → Không tạo được phòng mới (không có signaling) và mất fallback cho Symmetric NAT; các kết nối direct đang có vẫn tiếp tục. Đây là phụ thuộc duy nhất vào hạ tầng ngoài.
31. **Tại sao không mã hóa cả lobby (JOIN/PEER_LIST)?**
    → JOIN cần gặp coordinator **trước khi** có room key; lobby là plaintext có kiểm soát, còn JOIN mang AuthToken HMAC để chứng minh tính hợp lệ. Sau khi có khóa, unicast đã mã hóa.
32. **Term/Seq để làm gì?**
    → `Term` chống message cũ của coordinator trước; `Seq` phát hiện trùng/đảo thứ tự frame trong một sender.

---

## 7. Kịch bản demo 3 phút (nếu được yêu cầu chạy)

```text
Terminal A: croc-p2p create --room demo5 --secret matkhau-phong
Terminal B: croc-p2p join   --room demo5 --secret matkhau-phong
Terminal D: croc-p2p join   --room demo5 --secret SAI        → phải bị từ chối (ErrUnauthorized)
A> share ./du-lieu.zip
B> get du-lieu.zip ./b.zip        (B thành seeder thứ 2)
C> get du-lieu.zip ./c.zip        (tải chéo từ A và B)
So SHA-256 3 bản phải trùng.
Ctrl+C trên A → trên B/C gõ peers → successor thành [coordinator].
```

---

## 8. Mẹo trả lời khi bị bắt bẻ

- Luôn **nói bằng con số** (512 KiB, 8 worker, 20 s, P-256, 32 B key) — thể hiện nắm code.
- Phân biệt rạch ròi **"tin TLS" vs "tin room key"** — đây là điểm ăn tiền nhất.
- Khi bị hỏi "tại sao không...", trả lời theo cấu trúc: **mục tiêu → đánh đổi → hướng nâng cấp**.
- Nếu bí, quy về **bất biến bảo mật**: chỉ thành viên biết mật khẩu mới có room key; mọi thứ khác (relay, TLS, coordinator) đều không đáng tin.
- Thừa nhận giới hạn (scale, brute-force online, relay là phụ thuộc ngoài) — giám khảo đánh giá cao sự trung thực + hiểu biết.
