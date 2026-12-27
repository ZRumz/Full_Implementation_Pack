# Kiến trúc hệ thống agentnet

*Tiếng Việt · [English](ARCHITECTURE.en.md)*

Tài liệu này mô tả toàn bộ kiến trúc của Full_Implementation_Pack: một sổ cái
blockchain viết bằng Rust, mạng ngang hàng (p2p) giữa các node, quản trị
on-chain, và lớp quản lý mạng bằng tác tử AI viết bằng Python. Mọi con số và
tên trong tài liệu khớp với mã nguồn ở nhánh này; khi mã thay đổi, hãy cập
nhật tài liệu cùng lúc.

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
  trạng thái tài khoản, đồng thuận proof-of-authority (PoA) theo khe thời
  gian (slot) với luật chọn nhánh.
- Một mạng p2p để nhiều node cùng giữ một chuỗi.
- Một lớp tác tử AI quan sát sức khỏe mạng và **đề xuất** thay đổi (phí tối
  thiểu, tập validator). Mọi đề xuất phải qua một bộ luật cố định, rồi trở
  thành **phiếu bầu** của một validator: thay đổi chỉ xảy ra khi đa số
  validator bỏ phiếu cho nó trên chuỗi.

**Nguyên tắc thiết kế**

| Nguyên tắc | Cách thể hiện trong mã |
| --- | --- |
| Lõi không có I/O | `chain-core` không mở socket, không đọc đồng hồ, không ghi đĩa. Thời gian được truyền vào từ bên ngoài. |
| Không tin peer nào | Khối từ mạng đi qua đúng `Chain::import_block`, cùng các kiểm tra như khối tự tạo. |
| Tác tử chỉ đề xuất | Tác tử trả về `Action`; chỉ `Coordinator` chuyển tiếp, và chỉ sau khi `Policy` duyệt. |
| Không một nhà vận hành nào tự đổi được mạng | Một hành động được duyệt là phiếu có chữ ký của một validator. Chuỗi chỉ thi hành khi có đa số tuyệt đối validator. |
| Bộ luật là mã thường | `Policy` không chứa mô hình nào, nên một tác tử sai hoặc bị thao túng không vượt được giới hạn. |
| Thay đổi trạng thái là tất cả hoặc không | Khối được áp dụng trên bản sao trạng thái của khối cha; bản sao chỉ được giữ khi mọi luật đều qua. |

**Ngoài phạm vi (hiện tại):** lưu trữ bền vững, tính chung cuộc (finality)
chịu lỗi Byzantine (BFT), truyền tải mã hóa. Xem
[mục 11](#11-giới-hạn-hiện-tại-và-lộ-trình).

---

## 2. Tổng quan các thành phần

```mermaid
flowchart TB
    subgraph PY["Python: agentnet (mỗi nhà vận hành validator một bộ)"]
        AG["Tác tử<br/>LivenessAgent · FeeAgent · ModelAgent"]
        POL["Policy<br/>(giới hạn cứng)"]
        CO["Coordinator<br/>+ nhật ký kiểm toán"]
        AD1["VotingAdapter<br/>(trong tiến trình)"]
        AD2["NodeVotingAdapter + NodeClient<br/>(mạng thật)"]
        SIM["sim.py<br/>(mô phỏng cục bộ)"]
        AG -- "đề xuất Action" --> CO
        CO -- "review()" --> POL
        CO -- "apply() = bỏ phiếu" --> AD1
        CO -- "apply() = bỏ phiếu" --> AD2
        SIM --> CO
    end

    subgraph RS["Rust"]
        CPY["chain-py<br/>(PyO3: agentnet._chain)"]
        CORE["chain-core<br/>Chain (cây khối) · Ledger · Mempool<br/>ValidatorSet (slot) · Governance"]
        NODE["chain-node<br/>Node · giao thức · binary agentnet-node"]
        CPY --> CORE
        NODE --> CORE
    end

    AD1 --> CPY
    AD2 -- "TCP: get_metrics · submit_vote" --> NODE
    NODE <-- "TCP: hello · tx · vote · block · get_blocks" --> PEERS["Các node khác"]
```

| Đường dẫn | Ngôn ngữ | Vai trò |
| --- | --- | --- |
| `crates/chain-core` | Rust | Kiểu dữ liệu, mật mã, luật hợp lệ, trạng thái, mempool, lịch slot, luật chọn nhánh, quản trị. |
| `crates/chain-node` | Rust (tokio) | Node p2p: kết nối TCP, lan truyền (gossip), đồng bộ có xử lý nhánh, sản xuất khối theo slot; binary `agentnet-node`. |
| `crates/chain-py` | Rust (PyO3) | Đưa `chain-core` sang Python dưới tên `agentnet._chain`. |
| `python/agentnet` | Python | Tác tử, `Policy`, `Coordinator`, adapter, client mạng, mô phỏng. |
| `tests/python` | Python | Kiểm thử đơn vị và đầu-cuối (qua extension và với node thật). |
| `.github/workflows/ci.yml` | YAML | CI cho cả Rust và Python. |

---

## 3. Lõi sổ cái: `chain-core`

### 3.1 Các module

| Module | Nội dung |
| --- | --- |
| `crypto` | `Hash` (SHA-256), `Address` (khóa công khai ed25519 32 byte), `Keypair`. Hash và địa chỉ tuần tự hóa thành chuỗi hex. |
| `tx` | `Transaction`: giao dịch chuyển giá trị có chữ ký. |
| `block` | `BlockHeader`, `Block`, `BlockTemplate`, `tx_root`, `gov_root`, `merkle_root`. |
| `state` | `Ledger`: số dư và nonce của từng tài khoản. |
| `mempool` | `Mempool`: giao dịch chờ và phiếu quản trị chờ. |
| `consensus` | `ValidatorSet`: ai sở hữu mỗi slot, và mỗi validator sở hữu bao nhiêu slot trong một khoảng. |
| `governance` | `GovAction`, `GovVote`, `Governance` (đề xuất đang chờ, thi hành), `GovEvent`. |
| `chain` | `Chain` (cây khối và luật chọn nhánh), `ChainState`, `GenesisConfig`, `ChainMetrics`, `ImportOutcome`. |
| `error` | `ChainError`: mọi lỗi nghiệp vụ, mỗi lỗi có tên rõ ràng. |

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
    class GovVote {
        action: GovAction
        voter: Address
        expires_at: u64
        signature: Bytes64
        id() Hash
    }
    class BlockHeader {
        height: u64
        parent: Hash
        slot: u64
        timestamp_ms: u64
        tx_root: Hash
        gov_root: Hash
        proposer: Address
        hash() Hash
    }
    class Block {
        header: BlockHeader
        txs: Vec~Transaction~
        votes: Vec~GovVote~
        signature: Bytes64
    }
    class ChainState {
        ledger: Ledger
        validators: ValidatorSet
        fee_floor: u64
        governance: Governance
        missed_in_a_row: Map
        blocks_by_proposer: Map
    }
    class Chain {
        entries: Map~Hash, Block + ChainState~
        canonical: Vec~Hash~
        mempool: Mempool
        slot_ms: u64
    }
    Block *-- BlockHeader
    Block *-- Transaction
    Block *-- GovVote
    Chain *-- Block
    Chain *-- ChainState : mỗi khối một trạng thái
```

### 3.3 Chữ ký và băm

- **Bytes được ký** có bố cục cố định (không phải JSON) và mở đầu bằng thẻ
  miền, nên chữ ký cho loại đối tượng này không bao giờ hợp lệ cho loại khác:
  - Giao dịch: `"agentnet/tx/v1" ‖ from ‖ to ‖ amount ‖ fee ‖ nonce` (số nguyên big-endian).
  - Header khối: `"agentnet/block/v2" ‖ height ‖ parent ‖ slot ‖ timestamp_ms ‖ tx_root ‖ gov_root ‖ proposer`.
  - Phiếu: `"agentnet/vote/v1" ‖ action ‖ voter ‖ expires_at`, trong đó
    `action` là một byte loại (1 phí tối thiểu, 2 thêm, 3 xóa) rồi đến trường
    của nó.
- **Id giao dịch** và **id phiếu** = SHA-256 của bytes được ký nối với chữ ký.
- **Id đề xuất** = SHA-256 của `"agentnet/gov-action/v1" ‖ action`: mọi phiếu
  cho cùng một hành động được tính vào cùng một đề xuất.
- **Hash khối** = SHA-256 của bytes được ký của header.
- **Xác minh** dùng `verify_strict` của ed25519 để từ chối chữ ký dị dạng.
- **Gốc Merkle** (`tx_root` trên id giao dịch, `gov_root` trên id phiếu): lá
  có tiền tố `0x00`, nút trong `0x01` (lá không giả làm nút trong được); nút lẻ
  được ghép với chính nó; danh sách rỗng cho `Hash::ZERO`.

### 3.4 Khối genesis

Khối 0 không có chữ ký. Trường `parent` của nó không trỏ tới khối nào mà chứa
**cam kết cấu hình genesis**: SHA-256 của `"agentnet/genesis/v2"` nối với JSON
chuẩn hóa của `GenesisConfig` (phân bổ được sắp xếp trước). Vì vậy hai node có
cùng hash genesis khi và chỉ khi khởi đầu từ cùng tập validator, cùng số dư,
cùng độ dài slot và cùng giới hạn. Mạng p2p dựa vào điều này để loại peer
thuộc chuỗi khác.

### 3.5 Đồng thuận: khe thời gian và luật chọn nhánh

- **Slot.** Thời gian được chia thành các slot dài `slot_ms` (thuộc genesis).
  Slot `s` phủ `[s·slot_ms, (s+1)·slot_ms)` và thuộc về `validators[s % n]`,
  theo tập validator của khối được xây tiếp lên.
- **Khối ghi rõ slot của nó.** `slot` phải bằng `timestamp_ms / slot_ms` và
  lớn hơn slot của khối cha. Vì vậy một validator ngừng hoạt động chỉ để
  trống các slot của chính nó; chủ slot kế tiếp xây trên khối cuối cùng và
  **chuỗi vẫn chạy tiếp**.
- **Tập validator không bao giờ rỗng:** xóa thành viên cuối cùng sẽ thất bại,
  và không cho thêm trùng.
- **Luật chọn nhánh.** Mọi khối hợp lệ được giữ trong một cây. Đỉnh chính tắc
  (canonical tip) là khối có độ cao lớn nhất; nếu hòa, chọn khối có slot sớm
  hơn, rồi hash nhỏ hơn. Mọi node xếp hạng các nhánh giống nhau, nên các node
  đã thấy cùng các khối sẽ thống nhất về đỉnh.
- **Tổ chức lại (reorg).** Khi một nhánh khác trở thành tốt nhất, chuỗi
  chuyển sang nhánh đó. Giao dịch và phiếu của các khối bị bỏ được trả lại
  mempool, và những cái đã nằm trong nhánh mới được xóa khỏi mempool.
- **Dữ liệu hoạt động.** Với mỗi validator, trạng thái đếm số slot nó đã
  **bỏ lỡ liên tiếp** kể từ khối cuối của nó. Khi một khối ở slot `s` theo
  sau khối cha ở slot `p`, mỗi chủ của một slot trong `(p, s)` bị cộng một
  lần bỏ lỡ cho mỗi slot sở hữu, chỉ tính tối đa `n` slot cuối của khoảng
  trống (để sau một sự cố toàn mạng kéo dài, không ai trông như vắng mặt
  thường xuyên). Bộ đếm của người đề xuất trở về 0. `LivenessAgent` đọc các
  con số này.

### 3.6 Trạng thái và luật giao dịch

`Ledger::check` (và `apply`) yêu cầu:

1. Chữ ký hợp lệ.
2. `nonce` bằng đúng nonce hiện tại của người gửi (chống phát lại).
3. Số dư ≥ `amount + fee`, có kiểm tra tràn số.
4. Số dư người nhận không tràn sau khi cộng.

Khi áp dụng: người gửi bị trừ `amount + fee` và tăng nonce; người nhận được
cộng `amount`; **phí được trả cho người đề xuất khối**. Tổng cung không đổi
(có kiểm thử khẳng định điều này).

### 3.7 Quản trị on-chain

| Hành động (`GovAction`, JSON `kind`) | Tác dụng khi được thi hành |
| --- | --- |
| `set_fee_floor {floor}` | Phí tối thiểu của mempool trở thành `floor`. |
| `add_validator {address}` | Địa chỉ được thêm vào tập validator. |
| `remove_validator {address}` | Địa chỉ bị xóa khỏi tập validator. |

- **Phiếu.** Một `GovVote` được một validator ký và còn hiệu lực đến hết khối
  `expires_at`. Phiếu đi trong thân khối (tối đa **64** phiếu mỗi khối). Phiếu
  của một khối được kiểm tra theo trạng thái của khối cha: chữ ký hợp lệ,
  người bỏ phiếu là validator hiện tại, chưa hết hạn, `expires_at` không quá
  **1 000** khối phía trước, và chưa được ghi cho cặp người bỏ phiếu và hành
  động này. Một phiếu sai làm cả khối không hợp lệ.
- **Đa số.** Sau khi ghi phiếu của một khối, mỗi đề xuất đang chờ có phiếu
  còn hiệu lực từ ít nhất `n/2 + 1` trong `n` validator hiện tại sẽ được
  **thi hành** ngay trong khối đó, theo thứ tự id đề xuất. Tập validator dùng
  để đếm là tập trước khối, nên việc thi hành này không làm đổi ngưỡng của
  việc thi hành khác trong cùng khối.
- **Giới hạn cố định (`GovRules`, trong genesis).** Mỗi thi hành được kiểm tra
  trước khi áp dụng: phí trong khoảng `[min, max]`; mỗi lần đổi phí không vượt
  hệ số `max_fee_step_factor`; xóa không được để số validator dưới
  `min_validators`; chỉ thêm địa chỉ trong `validator_allowlist`. Vi phạm được
  ghi như một thất bại (`enacted: false`). Các giới hạn là một phần của
  genesis commitment, nên đổi chúng là đổi chuỗi.
- **Thất bại được ghi lại, không làm hỏng khối.** Nếu thi hành thất bại (ví
  dụ, xóa validator cuối cùng), khối vẫn hợp lệ và một `GovEvent` với
  `enacted: false` cùng lỗi được lưu lại. Mọi kết quả được giữ dưới dạng
  `GovEvent {height, action, voters, enacted, error}` (**32** cái gần nhất).
- **Dọn dẹp.** Phiếu hết hạn và phiếu của validator đã bị xóa được loại bỏ;
  đề xuất đã thi hành bị xóa; validator rời đi cũng bị xóa khỏi
  `missed_in_a_row`.
- **Có hiệu lực từ khối sau.** Thay đổi áp dụng cho các khối sau khối thi
  hành, nên mọi node đổi lịch và phí tối thiểu ở cùng một độ cao.

### 3.8 Mempool

- **Giao dịch** (`insert(tx, fee_floor)`): phí ≥ phí tối thiểu theo trạng
  thái của đỉnh chính tắc, chữ ký hợp lệ, chưa có trong mempool, chưa đầy.
  Nonce và số dư *chưa* được kiểm tra ở đây vì chúng phụ thuộc vào thứ tự đưa
  vào khối.
- **Chọn giao dịch cho khối** (`select`): gom theo người gửi; xét người gửi có
  phí cao nhất trước; trong mỗi người gửi đi theo nonce tăng dần; chạy thử trên
  bản sao sổ cái và dừng ở người gửi đó khi gặp khoảng trống nonce hoặc thiếu
  số dư. Giao dịch có nonce đã cũ được trả về để loại bỏ.
- **Phiếu** (`insert_vote`): chữ ký hợp lệ, chưa có trong kho, tối đa
  **4 096** phiếu chờ. Tư cách validator và hạn của phiếu được kiểm tra khi
  dựng khối và khi nhập khối.
- **Chọn phiếu cho khối** (`select_votes`): với mỗi cặp (hành động, người bỏ
  phiếu) giữ phiếu sống lâu nhất; bỏ phiếu đã hết hạn và phiếu đã được ghi
  trên chuỗi; bỏ qua phiếu của người không phải validator và phiếu vượt giới
  hạn thời hạn.

### 3.9 `Chain`: nhập và sản xuất khối

`import_block` trả về `Known`, `Extended`, `Reorg {depth}` hoặc `SideChain`.
Khối có khối cha chưa biết bị từ chối với `UnknownParent` (node sẽ đi lấy các
khối còn thiếu). Ngược lại, khối được kiểm tra theo trạng thái **của khối
cha**, theo thứ tự:

| # | Kiểm tra | Lỗi |
| --- | --- | --- |
| 1 | `height == độ cao khối cha + 1` | `BadHeight` |
| 2 | `slot == timestamp_ms / slot_ms` và `slot > slot khối cha` | `BadSlot` |
| 3 | `proposer` sở hữu `slot` theo tập validator của khối cha | `WrongProposer` |
| 4 | Chữ ký khối hợp lệ | `InvalidSignature` |
| 5 | Số giao dịch ≤ `max_block_txs` | `BlockTooLarge` |
| 6 | `tx_root` khớp các giao dịch | `BadTxRoot` |
| 7 | `gov_root` khớp các phiếu | `BadGovRoot` |
| 8 | Mọi giao dịch áp dụng được, theo thứ tự | lỗi của giao dịch |
| 9 | Cập nhật bộ đếm hoạt động (mục 3.5) | — |
| 10 | Ghi phiếu, rồi thi hành đề xuất đạt đa số (mục 3.7) | lỗi của phiếu |

Kết quả là một `ChainState` mới lưu kèm khối. Sau đó luật chọn nhánh quyết
định đỉnh chính tắc có dịch chuyển hay không (mục 3.5).

`produce_block(kp, timestamp_ms)` từ chối nếu slot không sau slot của đỉnh
hoặc `kp` không sở hữu slot đó, chọn giao dịch và phiếu từ mempool, ký khối,
rồi **tự đi qua `import_block`**: khối tự tạo không có đường tắt.

Không có cách trực tiếp nào để đổi phí tối thiểu hay tập validator: con
đường duy nhất là phiếu trong khối.

### 3.10 `ChainMetrics`

Ảnh chụp sức khỏe chuỗi, đầu vào chính của tác tử:

| Trường | Ý nghĩa |
| --- | --- |
| `height`, `tip_hash`, `tip_slot`, `tip_timestamp_ms`, `slot_ms` | Đỉnh chính tắc và độ dài slot. |
| `mempool_size`, `mempool_capacity`, `pending_votes` | Tải của kho chờ. |
| `fee_floor`, `max_block_txs`, `validators` | Tham số hiện tại. |
| `blocks_by_proposer`, `missed_in_a_row` | Số khối đã sản xuất và mức vắng mặt của từng validator. |
| `pending_proposals` | Mỗi đề xuất đang mở: `action`, `voters` có phiếu còn hiệu lực, `votes_needed`. |
| `governance_events` | Các đề xuất gần đây đã thi hành hoặc thất bại. |
| `total_supply` | Tổng số dư, tuần tự hóa thành **chuỗi thập phân** (nhiều bộ giải mã JSON mất chính xác trên 2^53, và enum có tag của serde không chứa được `u128`). |

---

## 4. Mạng ngang hàng: `chain-node`

### 4.1 Cấu trúc bên trong một node

```mermaid
flowchart LR
    L["Vòng accept<br/>TcpListener"] --> C1["Kết nối peer 1<br/>đọc + ghi"]
    D["Vòng dial<br/>(kết nối lại, backoff)"] --> C2["Kết nối peer 2<br/>đọc + ghi"]
    P["Bộ sản xuất theo slot<br/>(nếu là validator)"]
    subgraph S["Shared (Arc)"]
        CH["Mutex(Chain)"]
        PE["Mutex(peers)<br/>id → hàng đợi gửi"]
        SE["Mutex(Seen)<br/>id đã thấy"]
    end
    C1 & C2 & P --> S
```

- Mỗi kết nối có một tác vụ đọc và một tác vụ ghi; tác vụ ghi lấy thông điệp
  từ hàng đợi `mpsc` có giới hạn (1024). Gửi dùng `try_send`: peer chậm sẽ lỡ
  gossip và bắt kịp qua đồng bộ, thay vì làm treo cả node.
- Khóa là `std::sync::Mutex` và không bao giờ giữ qua `await`. Thứ tự khóa
  luôn là `chain` trước `seen` (hoặc tách riêng), nên không có deadlock.
- Mọi tác vụ nằm trong một `JoinSet`; hủy `Node` sẽ dừng tất cả.

### 4.2 Giao thức truyền

Mỗi khung = **độ dài 4 byte big-endian** + **JSON** có trường `type`. Khung
lớn hơn **4 MiB** bị từ chối trước khi đọc thân, và kết nối bị đóng.

| `type` | Trường | Ý nghĩa |
| --- | --- | --- |
| `hello` | `version`, `genesis`, `height` | Thông điệp đầu tiên giữa hai peer, cả hai chiều. |
| `tx` | `tx` | Lan truyền giao dịch. |
| `vote` | `vote` | Lan truyền phiếu quản trị. |
| `block` | `block` | Lan truyền khối. |
| `get_blocks` | `from`, `limit` | Xin các khối chính tắc bắt đầu từ độ cao `from`. |
| `blocks` | `blocks` | Trả lời, tối đa **128** khối một lần. |
| `get_metrics` | — | Client: xin metrics. |
| `metrics` | `metrics` | Trả về `ChainMetrics`. |
| `submit_tx` | `tx` | Client: gửi một giao dịch đã ký. |
| `submit_vote` | `vote` | Client: gửi một phiếu đã ký. |
| `submitted` | `id` | Đã nhận; id của giao dịch hoặc phiếu. |
| `rejected` | `reason` | Bị từ chối, kèm nội dung lỗi. |
| `get_node_info` | — | Client: xin mô tả về node. |
| `node_info` | `info` | Trả về `NodeInfo`: phiên bản giao thức, genesis, địa chỉ khóa validator (nếu có), số peer (không kèm địa chỉ của họ), độ cao lớn nhất peer báo, `slot_ms`, thời điểm khởi động. Nó chỉ mô tả node này; không phần nào đi qua đồng thuận. |

Phiên bản giao thức hiện tại: `PROTOCOL_VERSION = 2`.

### 4.3 Bắt tay

```mermaid
sequenceDiagram
    participant A as Node A
    participant B as Node B
    A->>B: hello {version, genesis, height}
    B->>A: hello {version, genesis, height}
    Note over A,B: Sai phiên bản hoặc genesis → đóng kết nối
    Note over A,B: Vượt max_peers → đóng kết nối
    alt Độ cao của B > độ cao của A
        A->>B: get_blocks {from: độ cao A − 16, limit: 128}
        B->>A: blocks [...]
    end
```

- `hello` (hoặc một thông điệp client) phải đến trong **10 giây**, nếu không
  kết nối bị đóng.
- Trước `hello`, chỉ các thông điệp client được trả lời: các yêu cầu chỉ đọc
  `get_metrics`, `get_node_info` và `get_blocks`, cùng `submit_tx` và
  `submit_vote`; thông điệp khác làm đóng kết nối. Nhờ đó client (tác tử
  Python, bảng vận hành) đọc được node và gửi phiếu đã ký mà không cần tham
  gia làm peer. Thứ được gửi lên do chính tác giả ký và được kiểm tra đúng như
  gossip, rồi được lan truyền tiếp.
- `hello` thứ hai trên cùng kết nối cũng làm đóng kết nối.

### 4.4 Lan truyền và chống lặp

- Giao dịch, phiếu và khối mới và hợp lệ được chuyển tiếp tới **mọi peer
  khác** (không gửi ngược lại người gửi). Khối nhánh phụ cũng được chuyển
  tiếp, để mọi node tự áp dụng luật chọn nhánh.
- Bộ nhớ `Seen` giữ tối đa **50 000** id (hash khối, id giao dịch, id phiếu);
  id cũ nhất bị quên trước. Id đã thấy sẽ không được xử lý hay chuyển tiếp
  lại, nên gossip không lặp vô hạn trong mạng có vòng.

### 4.5 Xử lý một khối nhận được

```mermaid
flowchart TD
    R["Nhận khối"] --> S{"Đã thấy?"}
    S -- có --> X["Bỏ qua"]
    S -- chưa --> T{"timestamp > now + 5s?"}
    T -- có --> X
    T -- không --> I["Chain::import_block"]
    I -- "extended / reorg / side_chain" --> F["Chuyển tiếp tới các peer khác"]
    I -- "known" --> X
    I -- "khối cha chưa biết" --> G["Quên id khối<br/>get_blocks từ khoảng 16 khối dưới<br/>chỗ hai nhánh có thể tách"]
    I -- "không hợp lệ" --> W["Ghi cảnh báo, giữ trong Seen"]
```

### 4.6 Đồng bộ

- Khi nhận `blocks`, node lần lượt nhập từng khối và dừng ở khối không hợp lệ
  đầu tiên. Nếu lô đầy (128 khối), node xin lô tiếp theo.
- Nếu khối **đầu tiên** của lô có khối cha chưa biết, điểm rẽ nhánh còn xa
  hơn: node xin cửa sổ 128 khối trước đó, cho tới khi hai nhánh gặp nhau.
- Khối đồng bộ không được gossip lại.
- **Lưu trữ:** với `--data-dir`, node ghi các khối chính tắc vào
  `<dir>/blocks/<độ cao>.json` (ghi ra tên tạm rồi đổi tên). Sau một reorg,
  node ghi lại các độ cao bị thay và xoá khối đã lưu nằm trên đỉnh mới. Khi
  khởi động, các khối đã lưu được nhập lại qua `import_block`, nên tệp hỏng
  hoặc bị sửa bị bắt như khối từ peer, và việc nạp dừng ở đó. Thư mục ghi
  lại hash genesis của nó; node khởi động trên thư mục của chuỗi khác sẽ từ
  chối chạy.

### 4.7 Sản xuất khối

Validator thức dậy khoảng bốn lần mỗi slot. Khi slot hiện tại sau slot của
đỉnh và validator này sở hữu nó (theo tập validator trong trạng thái của
đỉnh), nó gọi `produce_block(kp, now)`, đánh dấu khối là đã thấy và phát tới
mọi peer. Không node nào chờ theo điều peer tuyên bố, nên một peer nói dối
không thể làm dừng việc sản xuất. Có một ngoại lệ cho lúc khởi động lại:
validator được cấu hình peer mà chưa có peer nào sẽ chờ tối đa 10 slot cho
một peer hoàn tất `hello`, để đồng bộ trước khi xây trên đỉnh cũ của chính nó.

### 4.8 Binary `agentnet-node`

| Cờ | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `--listen` | `127.0.0.1:7000` | Địa chỉ lắng nghe. |
| `--peer` | — | Peer cần kết nối, dạng `ip:port` hoặc `host:port` (ví dụ tên service Docker); lặp lại được. Node tự kết nối lại và phân giải lại tên ở mỗi lần kết nối. |
| `--validators` | `v0,v1,v2` | Nhãn các validator theo thứ tự lịch; phải giống nhau trên mọi node. |
| `--key` | — | Nhãn khóa của node này; bỏ trống để chạy node chỉ theo dõi chuỗi. |
| `--alloc` | `alice=1000000` | Số dư genesis dạng `NHÃN=SỐ_LƯỢNG` (lặp lại được). |
| `--slot-ms` | `1000` | Độ dài slot; thuộc genesis nên phải giống nhau trên mọi node. |
| `--fee-floor` | `1` | Phí tối thiểu ban đầu. |
| `--data-dir` | — | Giữ khối ở đây qua các lần khởi động lại (mục 4.6). |
| `--metrics-every` | `10` | Số giây giữa các dòng log trạng thái; `0` để tắt. |

Node dừng khi nhận Ctrl-C và SIGTERM, tín hiệu mà `docker stop` gửi.

Khóa dẫn xuất từ nhãn (`insecure_from_label`) **chỉ dùng cho mạng phát
triển**: ai biết nhãn đều ký được.

---

## 5. Cầu nối Python: `chain-py`

Crate `cdylib` được build bằng **maturin** thành `agentnet._chain` (ABI3,
Python ≥ 3.10). Dữ liệu qua ranh giới dưới dạng chuỗi hex, số nguyên và chuỗi
JSON, giúp lớp bọc mỏng; phía Python tự phân tích JSON thành dataclass.

| Đối tượng | API chính |
| --- | --- |
| `Keypair` | `from_seed(bytes32)`, `insecure_from_label(str)`, `.address` |
| `Chain` | `Chain(validators, allocations, *, timestamp_ms, slot_ms, max_block_txs, mempool_size, fee_floor)`, `.height`, `.slot_ms`, `slot_owner(slot)`, `balance`, `nonce`, `submit_transfer`, `cast_vote(kp, action_json, expires_at)`, `submit_vote(vote_json)`, `produce_block` → JSON, `import_block(json)` → `"known"`/`"extended"`/`"reorg"`/`"side_chain"`, `block_json`, `metrics_json` |
| `sign_vote(kp, action_json, expires_at)` | Trả về phiếu đã ký dạng JSON, sẵn sàng cho `submit_vote` của node. |
| `ChainError` | Lớp con của `ValueError`; mọi `ChainError` của Rust đều ánh xạ sang. |

Kiểu cho mypy nằm ở `python/agentnet/_chain.pyi`.

---

## 6. Lớp tác tử: `agentnet`

### 6.1 Vòng điều khiển

Mỗi nhà vận hành validator chạy `Coordinator` riêng, với tác tử, `Policy` và
khóa riêng.

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant A as Tác tử
    participant P as Policy
    participant X as Adapter bỏ phiếu
    participant Ch as Chuỗi
    loop mỗi bước
        C->>X: metrics()
        C->>A: observe(metrics, now_ms)
        A-->>C: [Action, ...]
        loop mỗi Action
            C->>X: metrics()  (đọc lại trạng thái mới nhất)
            C->>P: review(action, metrics, now_ms)
            alt được duyệt
                C->>X: apply(action)
                X->>Ch: phiếu đã ký (trừ khi vẫn còn phiếu hiệu lực)
                C->>P: record_applied(action, now_ms)
            end
            C->>C: ghi AuditEntry
        end
    end
    Note over Ch: Được thi hành khi đa số validator đã bỏ phiếu
```

- Metrics được đọc lại trước mỗi tác tử và mỗi hành động, nên `Policy` luôn
  xét trên trạng thái hiện tại.
- Tác tử ném ngoại lệ sẽ bị bỏ qua ở bước đó; các tác tử khác vẫn chạy.
- Nếu phiếu bị từ chối, lỗi được ghi vào `AuditEntry.error`.
- `AuditEntry` ghi: thời điểm, độ cao, tên tác tử, hành động, quyết định (kèm
  lý do), đã áp dụng (đã bỏ phiếu) hay chưa, và lỗi nếu có.

### 6.2 Hành động (`Action`)

| Kiểu | Trường | Dạng trên chuỗi |
| --- | --- | --- |
| `SetFeeFloor` | `floor`, `reason` | `{"kind": "set_fee_floor", "floor": …}` |
| `RemoveValidator` | `address`, `reason` | `{"kind": "remove_validator", "address": …}` |
| `AddValidator` | `address`, `reason` | `{"kind": "add_validator", "address": …}` |

`reason` nằm trong nhật ký kiểm toán và không thuộc phiếu, nên các phiếu cho
cùng một thay đổi được tính chung dù tác tử của mỗi nhà vận hành đưa lý do
khác nhau. Thêm kiểu hành động mới nghĩa là thêm luật tương ứng trong
`Policy` và một nhánh `GovAction` trong Rust; kiểu không biết luôn bị từ chối.

### 6.3 Các tác tử

| Tác tử | Quan sát | Đề xuất |
| --- | --- | --- |
| `LivenessAgent` | `missed_in_a_row` của từng validator. | Xóa validator đã bỏ lỡ `max_missed` (3) slot gần nhất liên tiếp; cùng một đề xuất xóa không được đưa lại trong `cooldown_ms` (30 giây). Mọi node tính cùng con số từ cùng các khối, nên tác tử của các nhà vận hành khác nhau đi đến cùng kết luận. |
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

`Policy` là giới hạn riêng của nhà vận hành này. Chuỗi áp luật riêng của nó
ở trên, và các luật đó nằm trong genesis (`GovRules`, xem mục 3.7): đa số
tuyệt đối; khoảng phí; bước đổi phí; số validator tối thiểu; allowlist cho
việc thêm validator. Một thi hành vi phạm luật chuỗi được ghi là `enacted:
false` với lý do. Phần giới hạn tần suất xóa chỉ có trong `Policy`.

### 6.5 Adapter

| Adapter | Nguồn | `apply` |
| --- | --- | --- |
| `VotingAdapter` | `agentnet._chain.Chain` trong cùng tiến trình | Bỏ phiếu của validator này bằng `cast_vote`. Dùng cho mô phỏng và kiểm thử. |
| `NodeVotingAdapter` | `NodeClient` qua TCP tới node của nhà vận hành | Ký phiếu tại chỗ bằng `sign_vote` và gửi bằng `submit_vote`; node lan truyền tiếp. |
| `ObserverAdapter` | `NodeClient` tới node không phải validator | Ném `NotImplementedError` (**chế độ quan sát**): hành động được duyệt chỉ được ghi vào nhật ký, vì chỉ phiếu của validator mới được tính. |

Cả hai adapter bỏ phiếu đều kế thừa `VoteCaster`: phiếu còn hiệu lực sẽ không
được bỏ lại, nên tác tử đề xuất cùng một điều ở mỗi bước cũng không làm ngập
kho phiếu. Một phiếu sống `ttl_blocks` khối (mặc định 20).

`NodeClient` tự cài khung giao thức (`encode_frame`, `read_frame`), kiểm tra
giới hạn 4 MiB, bỏ qua `hello` của node, và ném `SubmissionRejected` khi node
trả lời `rejected`.

### 6.6 Mô phỏng (`agentnet.sim`)

Năm validator, mỗi validator có nhà vận hành riêng (`Coordinator`, tác tử,
`Policy`, khóa); tám người dùng gửi giao dịch ngẫu nhiên (có seed); mỗi tick
một slot. Từ tick 10, validator 2 và nhà vận hành của nó ngừng hoạt động.
Chuỗi bỏ qua các slot của validator đó, `missed_in_a_row` của nó tăng dần,
`LivenessAgent` của mọi nhà vận hành còn hoạt động đề xuất xóa, mỗi `Policy`
duyệt, bốn phiếu đến chuỗi và việc xóa được thi hành. Chạy bằng
`python -m agentnet.sim --ticks 40 -v` hoặc `agentnet-sim`.

---

## 7. Các luồng xử lý chính

### 7.1 Vòng đời một giao dịch trên mạng

```mermaid
sequenceDiagram
    participant U as Người dùng
    participant N1 as Node C
    participant N2 as Node B
    participant V as Chủ slot
    U->>N1: submit_tx(tx)
    N1->>N1: Mempool.insert (phí, chữ ký, trùng, đầy)
    N1-->>U: submitted {id}
    N1->>N2: tx
    N2->>V: tx (chuyển tiếp)
    V->>V: Mempool.select → produce_block → import_block
    V->>N2: block
    N2->>N2: import_block (kiểm tra theo trạng thái khối cha)
    N2->>N1: block
    N1->>N1: import_block, xóa tx khỏi mempool
```

### 7.2 Bỏ phiếu loại một validator ngừng hoạt động

```mermaid
sequenceDiagram
    participant Ch as Chuỗi (mọi node)
    participant O1 as Nhà vận hành 1 (tác tử + Policy)
    participant O2 as Nhà vận hành 2
    participant O3 as Nhà vận hành 3
    Note over Ch: V4 ngừng hoạt động → slot của nó bị bỏ qua, chuỗi vẫn chạy
    Note over Ch: missed_in_a_row[V4] tăng một với mỗi slot bị bỏ qua
    O1->>Ch: LivenessAgent → Policy duyệt → phiếu RemoveValidator(V4)
    O2->>Ch: phiếu RemoveValidator(V4)
    Note over Ch: 2 trên 5 phiếu: đề xuất đang chờ
    O3->>Ch: phiếu RemoveValidator(V4)
    Note over Ch: 3 trên 5 = đa số → thi hành trong khối này
    Note over Ch: Từ khối sau, lịch còn 4 validator
```

---

## 8. Mô hình tin cậy và an toàn

### 8.1 Ranh giới tin cậy

| Nguồn | Mức tin | Biện pháp |
| --- | --- | --- |
| Peer trên mạng | Không tin | Giới hạn khung 4 MiB; bắt tay 10 giây; kiểm tra genesis và phiên bản; mọi khối qua `import_block`; khối có thời gian vượt hiện tại quá 5 giây bị bỏ; giới hạn `max_peers`; hàng đợi gửi có giới hạn. |
| Client (trước `hello`) | Không tin | Chỉ được đọc metrics và gửi thứ đã ký, được kiểm tra như gossip. |
| Trả lời của mô hình ngôn ngữ | Không tin | Phân tích nghiêm ngặt; mọi hành động còn lại vẫn qua `Policy`. |
| Tác tử (kể cả tác tử viết tay) | Không tin | Chỉ đề xuất; `Policy` có giới hạn cứng và giới hạn tần suất. |
| Một nhà vận hành validator đơn lẻ | Tin một phần | Phiếu của nó là một trong `n`; thay đổi cần đa số tuyệt đối. |
| `Policy` và `chain-core` | Tin | Mã tất định, không phụ thuộc mô hình, có kiểm thử. |

### 8.2 Bất biến đã được kiểm thử

- Tổng cung không đổi qua mọi giao dịch (phí chuyển cho người đề xuất).
- Khối chứa bất kỳ giao dịch hay phiếu không hợp lệ nào thì không làm đổi
  trạng thái.
- Một validator ngừng hoạt động không làm dừng chuỗi; các slot của nó bị bỏ qua.
- Thiểu số phiếu không thi hành gì; đa số thi hành đúng một lần, ở cùng độ cao
  trên mọi node.
- Các node xây nhánh riêng sẽ hội tụ về cùng một đỉnh sau khi kết nối; reorg
  trả giao dịch bị bỏ về mempool.
- Node có genesis khác bị từ chối.
- Thông điệp gossip gửi trước `hello` bị từ chối và không vào kho chờ.

### 8.3 Chưa được bảo vệ

- Kết nối chưa xác thực và chưa mã hóa; chưa có điểm uy tín hay cấm peer.
- Chưa có tính chung cuộc: về nguyên tắc, khối nào cũng có thể bị một nhánh
  dài hơn thay thế.
- Chưa phát hiện hay phạt validator ký hai khối cho cùng một slot
  (equivocation).
- Thời gian lấy từ đồng hồ hệ thống của từng node; quyền sở hữu slot giả định
  các đồng hồ gần khớp nhau (khối vượt trước quá 5 giây bị từ chối).
- Mỗi khối giữ một bản sao đầy đủ trạng thái trong bộ nhớ; chưa có cắt tỉa.

---

## 9. Cấu hình và tham số mặc định

| Thành phần | Tham số | Mặc định |
| --- | --- | --- |
| `GenesisConfig` | `slot_ms` | 1 000 (0 bị từ chối) |
| | `max_block_txs` | 500 |
| | `mempool_size` | 10 000 |
| | `fee_floor` | 1 |
| | `timestamp_ms` | 0 |
| Quản trị | `votes_needed(n)` | `n/2 + 1` |
| | `GovRules` (mặc định) | phí 1–1 000, bước ×2, tối thiểu 3 validator, allowlist rỗng |
| | `MAX_VOTE_TTL` | 1 000 khối |
| | `MAX_BLOCK_VOTES` | 64 |
| | `MAX_GOV_EVENTS` | 32 |
| Mempool | `MAX_PENDING_VOTES` | 4 096 |
| `NodeConfig` | `max_peers` | 32 |
| Giao thức | `MAX_FRAME_BYTES` | 4 MiB |
| | `MAX_BLOCKS_PER_REPLY` | 128 |
| | `HANDSHAKE_TIMEOUT` | 10 giây |
| | `MAX_CLOCK_DRIFT_MS` | 5 000 |
| | độ chồng khi đồng bộ | 16 khối |
| | hàng đợi gửi mỗi peer | 1 024 |
| | bộ nhớ `Seen` | 50 000 id |
| | backoff kết nối lại | 200 ms → tối đa 5 giây |
| `LivenessAgent` | `max_missed`, `cooldown_ms` | 3, 30 000 |
| `FeeAgent` | `high_water`, `low_water`, `step`, `base_floor` | 0.8, 0.2, 1.5, 1 |
| `ModelAgent` | `max_actions` | 3 |
| Adapter bỏ phiếu | `ttl_blocks` | 20 |
| `PolicyLimits` | xem [mục 6.4](#64-policy-bộ-luật-cố-định) | |

---

## 10. Kiểm thử và CI

| Tầng | Vị trí | Nội dung |
| --- | --- | --- |
| Đơn vị Rust | `#[cfg(test)]` trong từng module | Chữ ký, hex, Merkle, quyền sở hữu slot, sổ cái, mempool và chọn phiếu, quản trị (đa số, hết hạn, luật phiếu, thi hành thất bại), nhập khối, slot bị bỏ qua, luật chọn nhánh và reorg, genesis, JSON metrics, khung giao thức. |
| Mạng Rust | `crates/chain-node/tests/network.rs` | TCP thật trên localhost: 3 validator nối thành hàng thống nhất và node đến muộn đồng bộ được; khi một validator ngừng hoạt động chuỗi vẫn chạy và hai validator còn lại bỏ phiếu loại nó; hai validator bị chia cắt hội tụ sau khi kết nối; genesis khác bị từ chối; client đọc và gửi được trước `hello`, gossip trước `hello` bị từ chối; `get_node_info` và `get_blocks` trước `hello`, câu trả lời không kèm địa chỉ peer; peer cho bằng tên máy; khởi động lại từ `--data-dir`, thư mục của chuỗi khác, tệp hỏng, validator khởi động lại từ đĩa rồi đuổi kịp, reorg ghi lại các khối đã lưu. |
| Đơn vị Python | `tests/python/test_policy.py`, `test_agents.py`, `test_coordinator.py` | Luật `Policy`, hành vi tác tử, phân tích trả lời mô hình, coordinator chỉ chuyển tiếp hành động đã duyệt. |
| Đầu-cuối Python | `test_integration.py` | Qua extension Rust: chuyển tiền, lỗi, nhập khối, reorg, bỏ phiếu đa số, adapter bỏ phiếu, toàn bộ mô phỏng. |
| Mạng Python | `test_net.py` | `NodeClient` với node giả; hai tiến trình `agentnet-node` thật, trong đó tác tử Python của mỗi validator bỏ phiếu đưa một thay đổi phí vào hiệu lực. |
| Bảng vận hành | `test_console.py` | Bộ phát hiện sự cố, đề xuất loại validator bị chính sách chặn, xoá bộ đệm khi genesis đổi, API HTTP và việc từ chối mọi phương thức ghi, hash khối và id giao dịch khớp với Rust, đọc node thật, node chậm không giữ các node khác. |

CI (`.github/workflows/ci.yml`), chạy trên mọi pull request và mọi push vào `main`:

- **rust:** `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test --workspace`.
- **python** (3.10 và 3.13): `pip install -e ".[dev]"`, `ruff check`,
  `ruff format --check`, `mypy` (strict), `cargo build -p chain-node`, `pytest`,
  chạy một lần mô phỏng.
- **docker:** build cả hai image, chạy `docker compose up`, rồi chờ tới khi
  bảng đọc được cả 4 node và chuỗi vượt độ cao 5.

---

## 11. Giới hạn hiện tại và lộ trình

| Lĩnh vực | Hiện tại | Bước tiếp theo |
| --- | --- | --- |
| Tính chung cuộc | Chuỗi dài nhất theo slot; khối có thể bị nhánh dài hơn thay thế. | Một lớp BFT (ví dụ kiểu Tendermint hay HotStuff) hoặc cơ chế chung cuộc phủ lên chuỗi slot. |
| Bảo mật mạng | TCP trần, không xác thực. | Truyền tải mã hóa và xác thực (ví dụ Noise), chấm điểm và cấm peer, khám phá peer, phát hiện và lưu bằng chứng equivocation. |
| Lưu trữ | Khối chính tắc lưu thành một tệp JSON mỗi độ cao với `--data-dir`; trạng thái dựng lại bằng cách nhập lại các khối. Trong bộ nhớ, mỗi khối một trạng thái đầy đủ. | Kho lưu trữ thật (ví dụ RocksDB hoặc sled) với ảnh chụp trạng thái; cắt tỉa nhánh phụ và trạng thái cũ. |
| Quản trị | Ba loại hành động; đa số tuyệt đối; giới hạn cố định trong genesis. | Giới hạn tần suất xóa on-chain (theo khối); thêm tham số (kích thước khối, độ dài slot ở ranh giới epoch), ngưỡng khác nhau cho từng hành động. |
| Đánh giá tác tử | Một kịch bản mô phỏng. | Chạy mô phỏng trên nhiều seed và kịch bản lỗi để chấm điểm các tổ hợp tác tử và `Policy`. |
| Bảng vận hành | Chỉ đọc, không đăng nhập, chỉ mở trên `127.0.0.1`. Đã có `sso.py`: tin header người dùng chỉ từ proxy khai báo, vai trò lấy từ file tường minh; chưa có proxy và IdP. | SSO và vai trò trước read API; đường ký ActionToken (ARCH-BASELINE-002 mục 6.2, 6.3). |

---

## 12. Bảng vận hành và cụm Docker

Bảng vận hành (`python/agentnet/console`) là giao diện của người vận hành theo
mục 17 của ARCH-BASELINE-002, áp vào những gì node hiện có. Nó **chỉ đọc**:

```mermaid
flowchart LR
    subgraph Docker["mạng Docker chain"]
        N0[node-0 v0] --- N1[node-1 v1] --- N2[node-2 v2] --- F[follower]
        N0 --- N2
        N0 --- F
        N1 --- F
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
  Nút ký duyệt bị khóa vì đường ActionToken chưa có trong node. Module
  `agentnet.action_token`, `agentnet.rbap` và `agentnet.risk` đã có trong mã
  console. `GET /api/v1/action-tokens` đọc danh sách và nhật ký qua RBAP, nhưng
  không có đăng nhập nên hiện trả 403 cho mọi yêu cầu. Chưa có đường ghi, và các
  module chưa nối với node.
- **Bộ phát hiện sự cố:** node không trả lời, chuỗi dừng (đỉnh cũ hơn 5 slot và
  ít nhất 10 giây), node chậm hơn 5 khối, hai node khác hash ở cùng độ cao,
  genesis khác, node không có peer, validator lỡ ít nhất 2 slot liên tiếp của mình (theo số đếm
  của chính chuỗi, `missed_in_a_row`), mempool vượt 70% / 90%. Sự cố tự đóng khi
  điều kiện hết; mọi lần mở, đóng và quyết định chính sách vào nhật ký kiểm toán
  kèm `policy_version`.
- **Khác với bản mẫu mục 17:** node hiện chạy PoA theo slot với luật chọn nhánh dài nhất và
  phiếu quản trị trên chuỗi, chưa có DAG,
  checkpoint PBFT, epoch, stake hay ActionToken. Console không vẽ dữ liệu giả cho
  các phần đó mà ghi rõ là chưa có; block được hiển thị ở mức COMMITTED, không
  bao giờ là hoàn tất.
- **Quyết định còn mở (mục 17.3)** được để cấu hình hoặc ghi chú, không chốt ở
  đây: số chữ ký (`CONSOLE_APPROVALS`, mặc định `2-of-3`, hiển thị "chưa chốt"),
  slashing (không có), tự duyệt rủi ro thấp (luôn tắt), ADR cho read API.

Chạy cụm: `docker compose up --build -d` rồi mở `http://127.0.0.1:8080`. Thử
một validator ngừng: `docker compose stop node-2`; bảng báo node-2 không trả lời
và, sau hai slot của nó, báo lỡ slot, trong khi node-0 và node-1 vẫn tạo khối
ở slot của họ. Agent theo dõi hoạt động của bảng đề xuất loại node-2, và chính
sách chặn đề xuất đó vì ba validator là mức tối thiểu.
`docker compose start node-2` nạp lại khối từ volume của nó, đồng bộ phần còn
thiếu, và các sự cố tự đóng. Khối được giữ qua `docker compose down`;
`docker compose down -v` xoá volume và bắt đầu chuỗi mới.
