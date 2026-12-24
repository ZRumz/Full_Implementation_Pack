# Kiến trúc hệ thống agentnet

*Tiếng Việt · [English](ARCHITECTURE.en.md)*

Tài liệu này mô tả toàn bộ kiến trúc của Full_Implementation_Pack: một sổ cái
blockchain viết bằng Rust, mạng ngang hàng (p2p) giữa các node, và lớp quản
lý mạng bằng tác tử AI viết bằng Python. Mọi con số và tên trong tài liệu khớp
với mã nguồn ở nhánh này; khi mã thay đổi, hãy cập nhật tài liệu cùng lúc.

## Mục lục

1. [Mục tiêu và phạm vi](#1-mục-tiêu-và-phạm-vi)
2. [Tổng quan các thành phần](#2-tổng-quan-các-thành-phần)
3. [Lõi sổ cái: `chain-core`](#3-lõi-sổ-cái-chain-core)
4. [Mạng ngang hàng: `chain-node`](#4-mạng-ngang-hàng-chain-node)
5. [Cầu nối Python: `chain-py`](#5-cầu-nối-python-chain-py)
6. [Lớp tác tử: `agentnet`](#6-lớp-tác-tử-agentnet)
7. [Các luồng xử lý chính](#7-các-luồng-xử-lý-chính)
8. [Mô hình tin cậy và an toàn](#8-mô-hình-tin-cậy-và-an-toàn)
9. [Cấu hình và tham số mặc định](#9-cấu-hình-và-tham-số-mặc-định)
10. [Kiểm thử và CI](#10-kiểm-thử-và-ci)
11. [Giới hạn hiện tại và lộ trình](#11-giới-hạn-hiện-tại-và-lộ-trình)
12. [Bảng vận hành và cụm Docker](#12-bảng-vận-hành-và-cụm-docker)

---

## 1. Mục tiêu và phạm vi

**Mục tiêu**

- Một sổ cái nhỏ, dễ đọc, đủ thật để nghiên cứu: giao dịch có chữ ký, khối,
  trạng thái tài khoản, đồng thuận proof-of-authority (PoA).
- Một mạng p2p để nhiều node cùng giữ một chuỗi.
- Một lớp tác tử AI quan sát sức khỏe mạng và **đề xuất** thay đổi (phí tối
  thiểu, tập validator), trong đó mọi đề xuất phải qua một bộ luật cố định
  trước khi được áp dụng.

**Nguyên tắc thiết kế**

| Nguyên tắc | Cách thể hiện trong mã |
| --- | --- |
| Lõi không có I/O | `chain-core` không mở socket, không đọc đồng hồ, không ghi đĩa. Thời gian được truyền vào từ bên ngoài. |
| Không tin peer nào | Khối từ mạng đi qua đúng `Chain::import_block`, cùng các kiểm tra như khối tự tạo. |
| Tác tử chỉ đề xuất | Tác tử trả về `Action`; chỉ `Coordinator` áp dụng, và chỉ sau khi `Policy` duyệt. |
| Bộ luật là mã thường | `Policy` không chứa mô hình nào, nên một tác tử sai hoặc bị thao túng không vượt được giới hạn. |
| Thay đổi trạng thái là tất cả hoặc không | Khối được áp dụng trên bản sao sổ cái; chỉ khi mọi giao dịch hợp lệ thì bản sao mới thay bản gốc. |

**Ngoài phạm vi (hiện tại):** lưu trữ bền vững, đồng thuận chịu lỗi Byzantine
(BFT), truyền tải mã hóa, quản trị on-chain. Xem [mục 11](#11-giới-hạn-hiện-tại-và-lộ-trình).

---

## 2. Tổng quan các thành phần

```mermaid
flowchart TB
    subgraph PY["Python: agentnet"]
        AG["Tác tử<br/>LivenessAgent · FeeAgent · ModelAgent"]
        POL["Policy<br/>(giới hạn cứng)"]
        CO["Coordinator<br/>+ nhật ký kiểm toán"]
        AD1["RustChainAdapter<br/>(trong tiến trình)"]
        AD2["ObserverAdapter + NodeClient<br/>(mạng thật, chế độ tư vấn)"]
        SIM["sim.py<br/>(mô phỏng cục bộ)"]
        AG -- "đề xuất Action" --> CO
        CO -- "review()" --> POL
        CO -- "apply()" --> AD1
        CO -- "metrics()" --> AD2
        SIM --> CO
    end

    subgraph RS["Rust"]
        CPY["chain-py<br/>(PyO3: agentnet._chain)"]
        CORE["chain-core<br/>Chain · Ledger · Mempool · ValidatorSet"]
        NODE["chain-node<br/>Node · giao thức · binary agentnet-node"]
        CPY --> CORE
        NODE --> CORE
    end

    AD1 --> CPY
    AD2 -- "TCP: get_metrics" --> NODE
    NODE <-- "TCP: hello · tx · block · get_blocks" --> PEERS["Các node khác"]
```

| Đường dẫn | Ngôn ngữ | Vai trò |
| --- | --- | --- |
| `crates/chain-core` | Rust | Kiểu dữ liệu, mật mã, luật hợp lệ, trạng thái, mempool, lịch validator. |
| `crates/chain-node` | Rust (tokio) | Node p2p: kết nối TCP, gossip, đồng bộ khối, vòng sản xuất khối; binary `agentnet-node`. |
| `crates/chain-py` | Rust (PyO3) | Mở `chain-core` cho Python dưới tên `agentnet._chain`. |
| `python/agentnet` | Python | Tác tử, `Policy`, `Coordinator`, adapter, client mạng, mô phỏng. |
| `tests/python` | Python | Kiểm thử đơn vị và đầu-cuối (qua extension và qua node thật). |
| `.github/workflows/ci.yml` | YAML | CI cho cả Rust và Python. |

---

## 3. Lõi sổ cái: `chain-core`

### 3.1 Mô-đun

| Mô-đun | Nội dung |
| --- | --- |
| `crypto` | `Hash` (SHA-256), `Address` (khóa công khai ed25519 32 byte), `Keypair`. Hash và địa chỉ tuần tự hóa thành chuỗi hex. |
| `tx` | `Transaction`: chuyển giá trị có chữ ký. |
| `block` | `BlockHeader`, `Block`, `merkle_root`. |
| `state` | `Ledger`: số dư và nonce của từng tài khoản. |
| `mempool` | `Mempool`: giao dịch chờ, có giới hạn kích thước và phí tối thiểu. |
| `consensus` | `ValidatorSet`: lịch đề xuất khối xoay vòng. |
| `chain` | `Chain`, `GenesisConfig`, `ChainMetrics`: ghép tất cả lại. |
| `error` | `ChainError`: mọi lỗi nghiệp vụ, có tên rõ ràng. |

### 3.2 Mô hình dữ liệu

```mermaid
classDiagram
    class Transaction {
        from: Address
        to: Address
        amount: u64
        fee: u64
        nonce: u64
        signature: Bytes64
        id() Hash
    }
    class BlockHeader {
        height: u64
        parent: Hash
        timestamp_ms: u64
        tx_root: Hash
        proposer: Address
        hash() Hash
    }
    class Block {
        header: BlockHeader
        txs: Vec~Transaction~
        signature: Bytes64
    }
    class Account {
        balance: u64
        nonce: u64
    }
    class Chain {
        blocks: Vec~Block~
        ledger: Ledger
        validators: ValidatorSet
        mempool: Mempool
    }
    Block *-- BlockHeader
    Block *-- Transaction
    Chain *-- Block
    Chain --> Account : Ledger
```

### 3.3 Chữ ký và băm

- **Byte được ký** có bố cục cố định (không phải JSON) và mở đầu bằng nhãn
  miền, để chữ ký của loại này không bao giờ hợp lệ cho loại kia:
  - Giao dịch: `"agentnet/tx/v1" ‖ from ‖ to ‖ amount ‖ fee ‖ nonce` (số nguyên big-endian).
  - Header khối: `"agentnet/block/v1" ‖ height ‖ parent ‖ timestamp_ms ‖ tx_root ‖ proposer`.
- **Mã giao dịch** `tx.id()` = SHA-256 của byte được ký nối với chữ ký.
- **Hash khối** = SHA-256 của byte được ký của header.
- **Xác minh** dùng `verify_strict` của ed25519 để từ chối chữ ký dị dạng.
- **Merkle root** trên các mã giao dịch: lá mang tiền tố `0x00`, nút trong
  mang `0x01` (chống giả lá thành nút trong); nút lẻ ghép với chính nó; danh
  sách rỗng cho `Hash::ZERO`.

### 3.4 Khối genesis

Khối 0 không có chữ ký. Trường `parent` của nó không trỏ tới khối nào mà
chứa **cam kết cấu hình genesis**: SHA-256 của `"agentnet/genesis/v1"` nối
với JSON chuẩn của `GenesisConfig` (danh sách phân bổ được sắp xếp trước).
Vì vậy hai node có cùng hash genesis khi và chỉ khi chúng bắt đầu từ cùng tập
validator, cùng phân bổ số dư và cùng giới hạn. Mạng p2p dựa vào điều này để
loại peer thuộc chuỗi khác.

### 3.5 Đồng thuận: proof-of-authority xoay vòng

- Người đề xuất khối ở độ cao `h` là `validators[(h + round) % số_validator]`.
  `round` tính từ timestamp của khối: bằng 0 cho tới
  `min_block_interval_ms + proposer_timeout_ms` sau khối cha, rồi tăng một
  sau mỗi `proposer_timeout_ms`. Vì vậy khi validator tới lượt im lặng, validator
  kế tiếp nhận lượt sau thời hạn chờ. Với `proposer_timeout_ms = 0` (mặc định
  của thư viện) lịch là xoay vòng nghiêm ngặt.
- Tập validator không bao giờ rỗng: `ValidatorSet::remove` từ chối xóa thành
  viên cuối cùng, và không cho thêm trùng.
- `agentnet-node` đặt thời hạn chờ là 3 slot (`--proposer-timeout-slots`), nên
  một validator im lặng chỉ làm chuỗi chậm lại: mỗi lượt của nó tốn khoảng 4
  giây thay vì 1. Chuỗi vẫn dừng nếu mọi validator có thể nhận lượt đều ngừng.
  `LivenessAgent` (mục 6.3) vẫn theo dõi trường hợp đó; bảng vận hành báo thêm
  các lượt bị bỏ.
- **Chọn nhánh:** có thể có hai khối hợp lệ cho cùng một độ cao, ví dụ khi khối
  của validator chậm tới sau khi validator kế tiếp đã nhận lượt. Node giữ khối
  có round thấp hơn, hòa thì giữ hash nhỏ hơn (`Chain::prefers_over_tip`,
  `Chain::replace_tip`). Chỉ thay được khối đỉnh; nhánh lệch sâu hơn một khối
  chưa được xử lý.

### 3.6 Trạng thái và luật giao dịch

`Ledger::check` (và `apply`) yêu cầu:

1. Chữ ký hợp lệ.
2. `nonce` bằng đúng nonce hiện tại của người gửi (chống phát lại).
3. Số dư ≥ `amount + fee`, có kiểm tra tràn số.
4. Số dư người nhận không tràn sau khi cộng.

Khi áp dụng: người gửi bị trừ `amount + fee` và tăng nonce; người nhận được
cộng `amount`; **phí được trả cho người đề xuất khối**. Tổng cung không đổi
(có kiểm thử khẳng định điều này).

### 3.7 Mempool

- **Nhận vào** (`insert`): phí ≥ phí tối thiểu, chữ ký hợp lệ, chưa có trong
  mempool, chưa đầy. Nonce và số dư *chưa* được kiểm tra ở đây vì chúng phụ
  thuộc vào thứ tự đưa vào khối.
- **Chọn giao dịch cho khối** (`select`): gom theo người gửi; xét người gửi có
  phí cao nhất trước; trong mỗi người gửi đi theo nonce tăng dần; chạy thử trên
  bản sao sổ cái và dừng ở người gửi đó khi gặp khoảng trống nonce hoặc thiếu
  số dư. Giao dịch có nonce đã cũ được trả về để loại bỏ.
- Phí tối thiểu có thể thay đổi lúc chạy (`set_fee_floor`), là đòn bẩy của
  `FeeAgent`.

### 3.8 `Chain`: nhập và sản xuất khối

`import_block` kiểm tra theo thứ tự, và chỉ ghi khi tất cả đều qua:

| # | Kiểm tra | Lỗi |
| --- | --- | --- |
| 1 | `height == tip + 1` | `BadHeight` |
| 2 | `parent == hash(tip)` | `BadParent` |
| 3 | `timestamp_ms > timestamp của tip` | `BadTimestamp` |
| 3b | `timestamp_ms ≥ timestamp của tip + min_block_interval_ms` (thiết lập genesis, mặc định `0`; node đặt bằng `--slot-ms`) | `TooEarly` |
| 4 | `proposer` giữ lượt của round của khối (mục 3.5) | `WrongProposer` |
| 5 | Chữ ký khối hợp lệ | `InvalidSignature` |
| 6 | Số giao dịch ≤ `max_block_txs` | `BlockTooLarge` |
| 7 | `tx_root` khớp thân khối | `BadTxRoot` |
| 8 | Mọi giao dịch áp dụng được, theo thứ tự, trên bản sao sổ cái | lỗi của giao dịch |

Sau khi ghi: thay sổ cái bằng bản sao, xóa các giao dịch đã vào khối khỏi
mempool, cộng bộ đếm khối theo người đề xuất.

`produce_block(kp, timestamp_ms)` từ chối nếu `kp` không đến lượt, chọn giao
dịch từ mempool, ký khối, rồi **tự đi qua `import_block`**: khối tự tạo không
có đường tắt.

Các thao tác quản trị: `add_validator`, `remove_validator`, `set_fee_floor`.

### 3.9 `ChainMetrics`

Ảnh chụp sức khỏe chuỗi, đầu vào chính của tác tử: `height`, `tip_hash`,
`tip_timestamp_ms`, `mempool_size`, `mempool_capacity`, `fee_floor`,
`max_block_txs`, `validators`, `next_proposer`, `blocks_by_proposer`,
`total_supply`. Riêng `total_supply` (`u128`) được tuần tự hóa thành **chuỗi
thập phân**, vì nhiều bộ giải mã JSON mất chính xác trên 2^53 và enum có tag
của serde không chứa được `u128`.

---

## 4. Mạng ngang hàng: `chain-node`

### 4.1 Cấu trúc bên trong một node

```mermaid
flowchart LR
    L["Vòng accept<br/>TcpListener"] --> C1["Kết nối peer 1<br/>đọc + ghi"]
    D["Vòng dial<br/>(kết nối lại, backoff)"] --> C2["Kết nối peer 2<br/>đọc + ghi"]
    P["Vòng sản xuất khối<br/>(nếu là validator)"]
    subgraph S["Shared (Arc)"]
        CH["Mutex(Chain)"]
        PE["Mutex(peers)<br/>id → hàng đợi gửi"]
        SE["Mutex(Seen)<br/>mã đã thấy"]
        BH["best_peer_height<br/>(atomic)"]
    end
    C1 & C2 & P --> S
```

- Mỗi kết nối có một tác vụ đọc và một tác vụ ghi; tác vụ ghi lấy thông điệp
  từ một hàng đợi `mpsc` có giới hạn (1024). Gửi dùng `try_send`: peer chậm
  bị bỏ lỡ gossip và sẽ bắt kịp bằng đồng bộ, thay vì làm tắc cả node.
- Khóa là `std::sync::Mutex`, không bao giờ giữ qua `await`. Thứ tự khóa
  luôn là `chain` trước `seen` (hoặc tách rời), nên không có deadlock.
- Mọi tác vụ nằm trong một `JoinSet`; hủy `Node` sẽ dừng tất cả.

### 4.2 Giao thức trên dây

Mỗi khung (frame) = **4 byte độ dài big-endian** + **JSON** có trường `type`.
Khung lớn hơn **4 MiB** bị từ chối trước khi đọc thân, rồi đóng kết nối.

| `type` | Trường | Ý nghĩa |
| --- | --- | --- |
| `hello` | `version`, `genesis`, `height` | Thông điệp đầu tiên, theo cả hai chiều. |
| `tx` | `tx` | Gossip một giao dịch. |
| `block` | `block` | Gossip một khối mới. |
| `get_blocks` | `from`, `limit` | Xin các khối từ độ cao `from`. |
| `blocks` | `blocks` | Trả lời, tối đa **128** khối mỗi lần. |
| `get_metrics` | — | Xin số liệu; được phép **trước** `hello`. |
| `metrics` | `metrics` | Trả `ChainMetrics`. |
| `get_node_info` | — | Xin mô tả node; được phép **trước** `hello`. |
| `node_info` | `info` | Trả `NodeInfo`: phiên bản giao thức, genesis, địa chỉ khóa validator (nếu có), danh sách peer, độ cao cao nhất peer báo, `slot_ms`, thời điểm khởi động. Chỉ mô tả node này, không qua đồng thuận. |

Phiên bản giao thức hiện tại: `PROTOCOL_VERSION = 1`.

### 4.3 Bắt tay

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B
    A->>B: hello {version, genesis, height}
    B->>A: hello {version, genesis, height}
    Note over A,B: Sai version hoặc genesis → đóng kết nối
    Note over A,B: Quá max_peers → đóng kết nối
    alt height của B > height của A
        A->>B: get_blocks {from: tipA+1, limit: 128}
        B->>A: blocks [...]
    end
```

- Phải nhận `hello` (hoặc một yêu cầu chỉ đọc) trong **10 giây**, nếu không thì
  đóng.
- Trước `hello`, chỉ ba yêu cầu chỉ đọc được trả lời: `get_metrics`,
  `get_node_info` và `get_blocks`; mọi thông điệp khác đóng kết nối. Nhờ đó
  client giám sát (Python, bảng vận hành) đọc được node mà không cần tham gia
  làm peer, và không gửi được giao dịch hay khối.
- `hello` thứ hai trên cùng kết nối cũng đóng kết nối.

### 4.4 Gossip và chống lặp

- Giao dịch và khối mới được chuyển tiếp tới **mọi peer khác** (trừ peer gửi
  đến).
- Bộ nhớ `Seen` có giới hạn **50 000** mã (hash khối, mã giao dịch); mã cũ nhất
  bị quên trước. Một mã đã thấy thì không xử lý và không chuyển tiếp lại, nên
  gossip không lặp vô hạn trong mạng có chu trình.

### 4.5 Xử lý khối nhận được

```mermaid
flowchart TD
    R["Nhận block"] --> S{"Đã thấy?"}
    S -- có --> X["Bỏ qua"]
    S -- chưa --> T{"timestamp > now + 5s?"}
    T -- có --> X
    T -- không --> H{"So với tip"}
    H -- "h ≤ tip" --> X
    H -- "h > tip + 1" --> G["Quên mã khối<br/>gửi get_blocks cho peer đó"]
    H -- "h = tip + 1" --> I["Chain::import_block"]
    I -- hợp lệ --> F["Chuyển tiếp cho các peer khác"]
    I -- không hợp lệ --> W["Ghi cảnh báo, giữ trong Seen"]
```

### 4.6 Đồng bộ

- Khi nhận `blocks`, node nhập lần lượt các khối có độ cao `tip + 1`, dừng ở
  khối lỗi đầu tiên. Nếu lô đầy (128 khối) và không lỗi, node xin tiếp lô sau.
- Khối ở cùng độ cao với tip mà thắng luật chọn nhánh sẽ thay tip. Nếu khối đầu
  tiên lỗi vì khối cha không phải tip của mình, node xin các khối của peer từ
  độ cao của tip, để so hai tip với nhau.
- Với `--data-dir`, mỗi khối nhập vào cũng được ghi ra
  `<dir>/blocks/<độ cao>.json`, và khi khởi động các khối đã lưu được nhập lại
  qua `import_block`. Thư mục ghi lại hash genesis; node chạy trên thư mục của
  chuỗi khác sẽ từ chối khởi động. Validator có cấu hình peer chờ tối đa 10
  slot để nghe một peer chào trước khi sản xuất, nên sau khi khởi động lại nó
  đồng bộ thay vì tạo khối trên tip cũ.
- Khối đồng bộ không được gossip lại (chúng đã cũ).

### 4.7 Sản xuất khối

Bốn lần mỗi `slot` (mặc định 1 giây) validator kiểm tra:

1. Mình có phải `next_proposer` không.
2. Chiều cao của mình có ≥ `best_peer_height` không. Nếu đang tụt lại thì chờ
   đồng bộ, **không** sản xuất khối trên tip cũ (tránh tự rẽ nhánh).
3. Đã qua ít nhất một `slot` kể từ timestamp của tip chưa. Nhờ vậy các khối
   cách nhau ít nhất một slot kể cả khi bộ đếm giờ của các validator lệch pha,
   ví dụ ngay sau khi chuỗi dừng. Node đưa slot vào genesis
   (`min_block_interval_ms`), nên mọi node cũng từ chối khối từ peer tới sớm
   hơn một slot sau khối cha (`TooEarly`), và node chạy với `--slot-ms` khác
   nhau không kết nối với nhau.
4. Timestamp = `max(now, timestamp_tip + 1)`.

Khối mới được đánh dấu đã thấy rồi phát cho mọi peer.

### 4.8 Binary `agentnet-node`

| Tham số | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `--listen` | `127.0.0.1:7000` | Địa chỉ lắng nghe. |
| `--peer` | — | Peer để dial, dạng `ip:port` hoặc `host:port` (ví dụ tên service Docker), lặp lại được; node tự kết nối lại và phân giải lại tên ở mỗi lần dial. |
| `--validators` | `v0,v1,v2` | Nhãn validator theo thứ tự lịch; phải giống nhau trên mọi node. |
| `--key` | — | Nhãn khóa của node này; bỏ trống để chạy node chỉ theo dõi. |
| `--alloc` | `alice=1000000` | Số dư genesis dạng `NHÃN=SỐ` (lặp lại được). |
| `--slot-ms` | `1000` | Độ dài slot: khoảng tối thiểu giữa một khối và khối kế tiếp validator này tạo trên nó. |
| `--fee-floor` | `1` | Phí tối thiểu ban đầu. |
| `--proposer-timeout-slots` | `3` | Số slot trước khi lượt chuyển sang validator kế tiếp; nằm trong genesis; `0` giữ lịch nghiêm ngặt. |
| `--data-dir` | — | Lưu khối ở đây để giữ qua khởi động lại. |
| `--metrics-every` | `10` | Số giây giữa các dòng log trạng thái; `0` để tắt. |

Khóa sinh từ nhãn (`insecure_from_label`) **chỉ dùng cho mạng phát triển**:
ai biết nhãn đều ký được.

---

## 5. Cầu nối Python: `chain-py`

Crate `cdylib` build bằng **maturin** thành `agentnet._chain` (ABI3, Python ≥
3.10). Dữ liệu đi qua ranh giới dưới dạng chuỗi hex, số nguyên và chuỗi JSON,
để lớp bind mỏng; phía Python tự phân tích JSON thành dataclass.

| Đối tượng | API chính |
| --- | --- |
| `Keypair` | `from_seed(bytes32)`, `insecure_from_label(str)`, `.address` |
| `Chain` | `Chain(validators, allocations, *, timestamp_ms, max_block_txs, mempool_size, fee_floor)`, `.height`, `.next_proposer`, `balance`, `nonce`, `submit_transfer`, `produce_block` → JSON, `import_block(json)`, `block_json`, `metrics_json`, `add_validator`, `remove_validator`, `set_fee_floor` |
| `ChainError` | Kế thừa `ValueError`; mọi `ChainError` của Rust được ánh xạ sang đây. |

Kiểu cho mypy nằm trong `python/agentnet/_chain.pyi`.

---

## 6. Lớp tác tử: `agentnet`

### 6.1 Vòng điều khiển

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Agent
    participant P as Policy
    participant X as ChainAdapter
    loop mỗi bước (step)
        C->>X: metrics()
        C->>A: observe(metrics, now_ms)
        A-->>C: [Action, ...]
        loop mỗi Action
            C->>X: metrics()  (đọc lại trạng thái mới nhất)
            C->>P: review(action, metrics, now_ms)
            alt được duyệt
                C->>X: apply(action)
                C->>P: record_applied(action, now_ms)
            end
            C->>C: ghi AuditEntry
        end
    end
```

- Metrics được đọc lại trước mỗi tác tử và mỗi hành động, nên `Policy` luôn
  xét trên trạng thái hiện tại (kể cả thay đổi vừa được áp dụng trong cùng
  bước).
- Tác tử ném ngoại lệ thì bị bỏ qua ở bước đó; các tác tử khác vẫn chạy.
- Chuỗi từ chối khi áp dụng thì lỗi được ghi vào `AuditEntry.error`.
- `AuditEntry` ghi: thời điểm, độ cao, tên tác tử, hành động, quyết định (kèm
  lý do), đã áp dụng hay chưa, lỗi.

### 6.2 Hành động (`Action`)

| Kiểu | Trường | Tác dụng trên chuỗi |
| --- | --- | --- |
| `SetFeeFloor` | `floor`, `reason` | `set_fee_floor` |
| `RemoveValidator` | `address`, `reason` | `remove_validator` |
| `AddValidator` | `address`, `reason` | `add_validator` |

Thêm kiểu hành động mới nghĩa là phải thêm luật tương ứng trong `Policy`;
kiểu không biết đều bị từ chối.

### 6.3 Các tác tử

| Tác tử | Quan sát | Đề xuất |
| --- | --- | --- |
| `LivenessAgent` | Tuổi của tip (`now - tip_timestamp_ms`) và `next_proposer`. | Sau `strikes` lần quan sát liên tiếp mà tip cũ hơn `stall_ms` với cùng một validator đến lượt: đề xuất xóa validator đó. Tip mới thì đếm lại từ đầu. |
| `FeeAgent` | Tỷ lệ lấp đầy mempool. | ≥ `high_water`: tăng phí tối thiểu theo hệ số `step`. ≤ `low_water` và phí > `base_floor`: giảm dần về `base_floor`. |
| `ModelAgent` | Metrics dạng JSON trong một prompt cố định. | Gọi bất kỳ hàm `str -> str` nào (SDK LLM, mô hình cục bộ, stub). Trả lời được phân tích **nghiêm ngặt**: chỉ danh sách JSON, chỉ ba loại hành động, `floor` phải là số nguyên thật (không phải bool hay chuỗi), địa chỉ phải là 64 ký tự hex, lý do cắt ở 500 ký tự, tối đa `max_actions` hành động. Đầu vào của prompt chỉ là trạng thái của chính chuỗi. |

### 6.4 `Policy`: bộ luật cố định

| Luật | Tham số (`PolicyLimits`) | Mặc định |
| --- | --- | --- |
| Phí nằm trong khoảng | `min_fee_floor`, `max_fee_floor` | 1, 1000 |
| Mỗi lần đổi phí không vượt hệ số | `max_fee_step_factor` | ×2.0 |
| Phí phải thật sự thay đổi | — | — |
| Không xóa validator không tồn tại | — | — |
| Không để tập validator dưới mức tối thiểu | `min_validators` | 3 |
| Giới hạn tần suất xóa | `max_removals_per_window` trong `removal_window_ms` | 1 trong 60 000 ms |
| Chỉ thêm validator trong danh sách cho phép | `validator_allowlist` | rỗng (không cho thêm) |
| Kiểu hành động không biết | — | luôn từ chối |

### 6.5 Adapter

| Adapter | Nguồn | `apply` |
| --- | --- | --- |
| `RustChainAdapter` | `agentnet._chain.Chain` trong cùng tiến trình | Áp dụng thật. Dùng cho mô phỏng và kiểm thử. |
| `ObserverAdapter` | `NodeClient` → `get_metrics` qua TCP tới node thật | Ném `NotImplementedError` (**chế độ tư vấn**): hành động được duyệt chỉ được ghi vào nhật ký. Áp dụng một thay đổi quản trị trên một node duy nhất sẽ làm các node lệch lịch validator. |

`NodeClient` tự cài khung giao thức (`encode_frame`, `read_frame`), kiểm tra
giới hạn 4 MiB, và bỏ qua `hello` của node trước khi nhận `metrics`.

### 6.6 Mô phỏng (`agentnet.sim`)

Năm validator, tám người dùng gửi giao dịch ngẫu nhiên (có seed), một
validator ngừng hoạt động từ tick 10. `LivenessAgent` phát hiện chuỗi dừng,
`Policy` duyệt việc xóa, chuỗi chạy tiếp. Chạy bằng
`python -m agentnet.sim --ticks 40 -v` hoặc `agentnet-sim`.

---

## 7. Các luồng xử lý chính

### 7.1 Vòng đời một giao dịch trên mạng

```mermaid
sequenceDiagram
    participant U as Người dùng
    participant N1 as Node C
    participant N2 as Node B
    participant V as Validator đến lượt
    U->>N1: submit_transaction(tx)
    N1->>N1: Mempool.insert (phí, chữ ký, trùng, đầy)
    N1->>N2: tx
    N2->>V: tx (chuyển tiếp)
    V->>V: Mempool.select → produce_block → import_block
    V->>N2: block
    N2->>N2: import_block (8 kiểm tra)
    N2->>N1: block
    N1->>N1: import_block, xóa tx khỏi mempool
```

### 7.2 Phục hồi khi một validator ngừng hoạt động

```mermaid
sequenceDiagram
    participant Ch as Chuỗi
    participant L as LivenessAgent
    participant P as Policy
    participant Co as Coordinator
    Note over Ch: Validator 2 offline → chuỗi dừng ở độ cao h
    Co->>L: observe (tip cũ, next = V2) → lần 1
    Co->>L: observe (tip cũ, next = V2) → lần 2
    L-->>Co: RemoveValidator(V2)
    Co->>P: review → đủ validator, chưa vượt tần suất → duyệt
    Co->>Ch: remove_validator(V2)
    Note over Ch: Lịch xoay vòng bỏ V2, chuỗi chạy tiếp
```

Trên mạng thật (chế độ tư vấn), bước cuối chỉ được ghi vào nhật ký; xem
[mục 11](#11-giới-hạn-hiện-tại-và-lộ-trình) về quản trị on-chain.

---

## 8. Mô hình tin cậy và an toàn

### 8.1 Ranh giới tin cậy

| Nguồn | Mức tin | Biện pháp |
| --- | --- | --- |
| Peer trên mạng | Không tin | Giới hạn khung 4 MiB; bắt tay trong 10 s; kiểm tra genesis và version; mọi khối qua `import_block`; khối từ tương lai > 5 s bị bỏ; giới hạn `max_peers`; hàng đợi gửi có giới hạn. |
| Trả lời của mô hình ngôn ngữ | Không tin | Phân tích nghiêm ngặt; mọi hành động còn lại vẫn qua `Policy`. |
| Tác tử (kể cả tác tử viết tay) | Không tin | Chỉ đề xuất; `Policy` có giới hạn cứng và giới hạn tần suất. |
| `Policy` và `chain-core` | Tin cậy | Mã xác định, không phụ thuộc mô hình, có kiểm thử. |

### 8.2 Bất biến được kiểm thử

- Tổng cung không đổi qua mọi giao dịch (phí chuyển cho người đề xuất).
- Khối có bất kỳ giao dịch lỗi nào không làm thay đổi trạng thái.
- Mọi node trong mạng giữ cùng một khối ở mỗi độ cao.
- Node có genesis khác bị từ chối.
- Thông điệp gossip trước `hello` bị từ chối và không vào mempool.

### 8.3 Điều chưa được bảo vệ

- Kết nối chưa xác thực và chưa mã hóa; peer chưa có điểm uy tín hoặc bị cấm.
- Chưa phát hiện validator ký hai khối khác nhau cùng độ cao (equivocation)
  và chưa có luật chọn nhánh.
- Thời gian dựa trên đồng hồ hệ thống của từng node.

---

## 9. Cấu hình và tham số mặc định

| Thành phần | Tham số | Mặc định |
| --- | --- | --- |
| `GenesisConfig` | `max_block_txs` | 500 |
| | `mempool_size` | 10 000 |
| | `fee_floor` | 1 |
| | `timestamp_ms` | 0 |
| | `min_block_interval_ms` | 0 (`agentnet-node`: `--slot-ms`) |
| `NodeConfig` | `slot` | 1 000 ms |
| | `max_peers` | 32 |
| Giao thức | `MAX_FRAME_BYTES` | 4 MiB |
| | `MAX_BLOCKS_PER_REPLY` | 128 |
| | `HANDSHAKE_TIMEOUT` | 10 s |
| | `MAX_CLOCK_DRIFT_MS` | 5 000 |
| | hàng đợi gửi mỗi peer | 1 024 |
| | bộ nhớ `Seen` | 50 000 mã |
| | backoff kết nối lại | 200 ms → tối đa 5 s |
| `LivenessAgent` | `stall_ms`, `strikes` | 10 000, 3 |
| `FeeAgent` | `high_water`, `low_water`, `step`, `base_floor` | 0.8, 0.2, 1.5, 1 |
| `ModelAgent` | `max_actions` | 3 |
| `PolicyLimits` | xem [mục 6.4](#64-policy-bộ-luật-cố-định) | |

---

## 10. Kiểm thử và CI

| Tầng | Ở đâu | Nội dung |
| --- | --- | --- |
| Đơn vị Rust | `#[cfg(test)]` trong từng mô-đun | Chữ ký, hex, Merkle, lịch validator, sổ cái, mempool, nhập khối, genesis, metrics JSON, khung giao thức. |
| Mạng Rust | `crates/chain-node/tests/network.rs` | TCP thật trên localhost: 3 validator xếp thành hàng đồng thuận từng khối; node đến muộn đồng bộ; genesis khác bị từ chối; `get_metrics`, `get_node_info`, `get_blocks` trước `hello` mà không thành peer, gossip trước `hello` bị từ chối; peer theo tên máy. |
| Đơn vị Python | `tests/python/test_policy.py`, `test_agents.py`, `test_coordinator.py` | Luật `Policy`, hành vi tác tử, phân tích trả lời mô hình, coordinator chỉ áp dụng hành động được duyệt. |
| Đầu-cuối Python | `test_integration.py` | Qua extension Rust: chuyển tiền, lỗi, node khác nhập khối, mô phỏng phục hồi. |
| Mạng Python | `test_net.py` | `NodeClient` với node giả và với tiến trình `agentnet-node` thật; chế độ tư vấn. |
| Bảng vận hành | `test_console.py` | Bộ phát hiện sự cố, đề xuất bị chính sách chặn, xoá cache khi genesis đổi, API HTTP và từ chối mọi phương thức ghi, hash khối và mã giao dịch khớp Rust, đọc node thật. |

CI (`.github/workflows/ci.yml`), chạy trên mỗi pull request và mỗi lần đẩy lên `main`:

- **rust:** `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test --workspace`.
- **python** (3.10 và 3.13): `pip install -e ".[dev]"`, `ruff check`,
  `ruff format --check`, `mypy` (strict), `cargo build -p chain-node`, `pytest`,
  chạy thử mô phỏng.
- **docker:** build hai image, chạy `docker compose up`, chờ bảng vận hành đọc
  được cả 4 node và chuỗi vượt độ cao 5.

---

## 11. Giới hạn hiện tại và lộ trình

| Hạng mục | Hiện trạng | Bước tiếp theo |
| --- | --- | --- |
| Quản trị | Tác tử chỉ tư vấn trên mạng thật. | Ghi hành động đã duyệt thành giao dịch quản trị có chữ ký trong khối, để mọi node áp dụng cùng thay đổi ở cùng độ cao. Đây là điều kiện để tác tử hành động trên mạng thật. |
| Đồng thuận | Xoay vòng có thời hạn chờ người đề xuất và chọn nhánh một khối; chưa có finality. | Giao thức BFT (ví dụ kiểu Tendermint/HotStuff) có finality, như mục 4 của ARCH-BASELINE-002. |
| An toàn mạng | TCP thường, không xác thực. | Truyền tải mã hóa và xác thực (ví dụ Noise), điểm uy tín và cấm peer, khám phá peer, phát hiện equivocation. |
| Lưu trữ | Với `--data-dir`: mỗi độ cao một tệp JSON; trạng thái dựng lại bằng cách nhập lại khối. | Kho thật (ví dụ RocksDB hoặc sled) có snapshot trạng thái. |
| Đánh giá tác tử | Một kịch bản mô phỏng. | Chạy mô phỏng trên nhiều seed và kịch bản lỗi để chấm điểm các tổ hợp tác tử và `Policy`. |
| Bảng vận hành | Chỉ đọc, không đăng nhập, chỉ mở trên `127.0.0.1`. | SSO và phân quyền trước read API; đường ký ActionToken (ARCH-BASELINE-002 mục 6.2, 6.3) khi có quản trị trên chuỗi. |

---

## 12. Bảng vận hành và cụm Docker

Bảng vận hành (`python/agentnet/console`) là giao diện của người vận hành theo
mục 17 của ARCH-BASELINE-002, áp vào những gì node hiện có. Nó **chỉ đọc**:

```mermaid
flowchart LR
    subgraph Docker["mạng Docker chain"]
        N0[node-0 v0] --- N1[node-1 v1] --- N2[node-2 v2] --- F[follower]
    end
    C[console: Collector] -- "get_metrics, get_node_info, get_blocks (TCP, trước hello)" --> N0 & N1 & N2 & F
    C -- "chính sách + agent, chế độ tư vấn" --> P[đề xuất, sự cố, nhật ký]
    U[Trình duyệt 127.0.0.1:8080] -- "GET /api/v1/*" --> C
```

- **Đường đọc:** `Collector` đọc từng node mỗi 2 giây bằng ba yêu cầu chỉ đọc
  của giao thức, chọn node tham chiếu là node có genesis theo đa số và độ cao lớn
  nhất, rồi phục vụ `GET /api/v1/state`, `GET /api/v1/blocks`,
  `GET /api/v1/blocks/{h}` và trang `/`. Các node được đọc song song; node trả lời
  chậm không giữ các node khác lại, kết quả của nó được dùng ở lượt đọc sau.
- **Không có đường ghi:** máy chủ HTTP chỉ có `GET` và `HEAD`; phương thức khác
  trả 405. Console không giữ khóa. Agent chạy qua `Coordinator` với adapter luôn
  từ chối `apply`, nên đề xuất chỉ được ghi lại cùng quyết định của `Policy`.
  Nút ký duyệt bị khóa vì đường ActionToken chưa có trong node.
- **Bộ phát hiện sự cố:** node không trả lời, chuỗi dừng (đỉnh cũ hơn 5 slot và
  ít nhất 10 giây), node chậm hơn 5 khối, hai node khác hash ở cùng độ cao,
  genesis khác, node không có peer, validator bị bỏ lượt, mempool vượt 70% / 90%. Sự cố tự đóng khi
  điều kiện hết; mọi lần mở, đóng và quyết định chính sách vào nhật ký kiểm toán
  kèm `policy_version`.
- **Khác với bản mẫu mục 17:** node hiện chạy PoA xoay vòng, chưa có DAG,
  checkpoint PBFT, epoch, stake hay ActionToken. Console không vẽ dữ liệu giả cho
  các phần đó mà ghi rõ là chưa có; block được hiển thị ở mức COMMITTED, không
  bao giờ là hoàn tất.
- **Quyết định còn mở (mục 17.3)** được để cấu hình hoặc ghi chú, không chốt ở
  đây: số chữ ký (`CONSOLE_APPROVALS`, mặc định `2-of-3`, hiển thị "chưa chốt"),
  slashing (không có), tự duyệt rủi ro thấp (luôn tắt), ADR cho read API.

Chạy cụm: `docker compose up --build -d` rồi mở `http://127.0.0.1:8080`. Thử
một validator ngừng: `docker compose stop node-2`; bảng báo node-2 không trả lời
và bị bỏ lượt, trong khi node-0 và node-1 nhận các lượt đó nên chuỗi vẫn chạy.
`docker compose start node-2` nạp lại khối từ volume của nó, đồng bộ phần còn
thiếu, và các sự cố tự đóng. Khối được giữ qua `docker compose down`;
`docker compose down -v` xoá volume và bắt đầu chuỗi mới.
