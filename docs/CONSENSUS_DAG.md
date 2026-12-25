# Consensus DAG-BFT + PBFT cho agentnet

*Trạng thái: giai đoạn 1 (thứ tự), giai đoạn 2 (lan truyền đỉnh và chứng chỉ khả dụng), giai đoạn 3 (quyết định cuối cùng và checkpoint FINAL) đã xong trong `chain-core`, chỉ là logic thuần, chưa qua mạng TCP thật. Thiết kế đầy đủ: ARCH-BASELINE-002, mục 4.*

## 1. Đã có

| Giai đoạn | Mã | Nội dung |
| --- | --- | --- |
| 1. Thứ tự | `crates/chain-core/src/dag.rs` | Đỉnh có chữ ký; lưu trữ với kiểm tra; chống equivocation (giữ bằng chứng); anchor ở vòng chẵn; anchor *trực tiếp* khi có f+1 phiếu đủ điều kiện |
| 2. Lan truyền | `crates/chain-core/src/gossip.rs` | Đệm đỉnh thiếu parent; ack có chữ ký; chứng chỉ khả dụng khi đủ quorum ack; `tick` gửi lại mọi thứ chưa xong |
| 3a. Quyết định cuối | `dag.rs` (`order`) | Anchor trực tiếp là *monotone*: đã có f+1 phiếu thì mãi có. Không còn "bỏ qua" theo thời gian. Thứ tự là tiền tố tăng dần, không phụ thuộc thời điểm gọi |
| 3b. Checkpoint FINAL | `crates/chain-core/src/finality.rs`, `gossip.rs` (`checkpoint_step`, chạy trong `tick`) | Mỗi K đỉnh có thứ tự, checkpoint ở bội số K, digest chuỗi của tiền tố (cộng dồn O(1)); chứng chỉ khi đủ quorum chữ ký; mỗi validator chỉ ký một digest cho mỗi chiều cao |
| 3c. Liveness | `gossip.rs` (`tick`) | Checkpoint tự tiến theo thứ tự, không cần gọi tay; gửi lại mọi chứng chỉ đang giữ; node chậm nhận chứng chỉ từ peer |
| 4. Vận chuyển TCP | `crates/chain-node/src/dagnet.rs` | Chạy `gossip::Node` qua TCP, tách khỏi giao thức PoA ở `node.rs`. Bắt tay: mỗi bên ký nonce của bên kia bằng khoá validator; peer ngoài tập validator, khác hash tập, hoặc không có khoá bị ngắt. Hàng đợi mỗi peer có giới hạn (256), đầy thì bỏ và gửi lại ở tick. Bộ đệm đỉnh mồ côi giới hạn 4096 |

### Vì sao quyết định là cuối cùng

- Chỉ anchor ở **vòng chẵn** có phiếu (vòng kế tiếp). Hai anchor liên tiếp cách nhau ít nhất 2 vòng.
- Nếu `b` trực tiếp và `a` trực tiếp với `a ≥ b+2`, thì `b` nằm trong lịch sử nhân quả của `a`. Lý do: lịch sử của `a` chứa ít nhất `n−f` đỉnh mỗi vòng; f+1 phiếu cho `b` không thể nằm hết ngoài tập đó (chỉ có tối đa f validator ngoài), nên ít nhất một phiếu nằm trong lịch sử và trỏ tới `b`.
- Vì vậy đầu ra là tiền tố tăng dần: mỗi anchor trực tiếp, theo thứ tự vòng, thêm phần lịch sử chưa được xếp. Có test: gọi `order` sau từng vòng cho cùng kết quả như gọi một lần.

### Checkpoint FINAL: đây không phải PBFT đầy đủ

- Có: chữ ký quorum trên `(chiều cao, digest tiền tố)`, luật "một digest mỗi chiều cao", chứng chỉ kiểm được.
- An toàn: hai chứng chỉ cùng chiều cao sẽ có ít nhất `n−2f ≥ f+1` người ký chung, trong đó có một validator trung thực đã ký cả hai digest. Điều này không xảy ra. Có test.
- Liveness (đã làm):
  - Trước đây checkpoint chỉ ký khi gọi `finalize()` bằng tay, nên node xếp thứ tự sau sẽ không bao giờ bỏ phiếu. Nay `tick` ký theo thứ tự đã đạt. Test: `checkpoints_reach_final_without_any_manual_trigger`.
  - Chứng chỉ chỉ do tác giả gửi lại. Nếu tác giả crash sau khi một số node đã nhận, các node khác không bao giờ có chứng chỉ, và thứ tự tách nhau. Nay mọi node gửi lại mọi chứng chỉ đang giữ. Test: `a_crashed_node_does_not_stop_the_live_quorum_from_finalizing` (test này đỏ trước khi sửa).
  - Partition dưới quorum: không node nào FINAL trong lúc cắt; sau khi nối lại tất cả đạt cùng chiều cao. Test: `a_partition_below_quorum_stalls_and_resumes_after_it_heals`.
- **Không làm view change, và vì sao**: giá trị checkpoint là digest của tiền tố thứ tự, mọi node trung thực tự tính giống nhau. Không có leader đề xuất giá trị nào để thay thế. Quorum n−f đã sống khi f node im lặng. View change cần khi leader đề xuất một giá trị có thể sai (state root, block). Phần đó chưa có.
- **Chưa có**: pha pre-prepare/commit, view change, và timeout theo chế độ leader. Cần khi thực thi/state root do leader chọn.

## 2. Kiểm thử

`cargo test -p chain-core -p chain-node`: chain-core 45 test, chain-node 6 unit + 9 integration (cả hai pass). Clippy sạch.

- Mô phỏng 4 node, mất 30–40% gói, đổi thứ tự: mọi node có đủ đỉnh, mọi đỉnh có chứng chỉ, thứ tự giống tham chiếu, và mọi node đạt cùng chiều cao FINAL.
- TCP (loopback): 4 validator kết nối, đề xuất 4 vòng, mọi node cùng thứ tự và cùng FINAL. Impostor không có khoá và tập validator khác bị ngắt kết nối.
- Liveness: một node crash vĩnh viễn (3/4 còn lại vẫn FINAL); cắt 2/4 node (không FINAL trong lúc cắt, FINAL sau khi nối lại).
- Lỗi đã tìm thấy khi viết test và đã sửa:
  - Chứng chỉ đến trước đỉnh rồi yêu cầu bị mất: không bao giờ xin lại. Sửa: `tick` xin lại mọi đỉnh có chứng chỉ chưa có.
  - Quyết định "bỏ qua anchor" theo quorum tại một thời điểm có thể khác với node khác. Sửa: bỏ hẳn quyết định bỏ qua; chỉ commit trực tiếp khi có f+1 phiếu.
  - Checkpoint không bao giờ ký nếu không gọi `finalize()` bằng tay. Sửa: `tick` tự ký.
  - Tác giả crash làm mất chứng chỉ ở các node còn lại (chỉ tác giả gửi lại). Sửa: gửi lại mọi chứng chỉ đang giữ.

## 3. Chưa có

1. **Vận chuyển đã có nhưng chưa nối vào chuỗi**: `dagnet.rs` chạy DAG qua TCP, đã kiểm thử 4 validator trên loopback đạt FINAL. Chưa có trong `chain-node` chính; chưa có đường từ mempool sang `propose`; chưa có cấu hình trong `main.rs`/compose. Tần suất gửi lại là 200 ms và gửi lại toàn bộ chứng chỉ, chưa đo băng thông.
2. **Chứng minh** an toàn đầy đủ cho luật ordering dưới bất đồng bộ, và cho việc chỉ dùng chữ ký trên checkpoint. Hiện mới là kiểm thử và lập luận trong tài liệu.
3. **Leader-based PBFT** (pha pre-prepare/commit, view change) khi giá trị checkpoint do leader đề xuất, ví dụ state root hay block. Hiện chưa cần vì giá trị do thứ tự quyết định (mục 1, phần liveness).
4. **Thực thi**: nối thứ tự và checkpoint vào `Chain` để sinh block; thay PoA round-robin ở `consensus.rs`. Hiện `state_root` chưa có, digest mới là digest của tiền tố thứ tự.
5. **Recovery, pruning, và gỡ validator khi có bằng chứng** (mục 4.3, 4.4, 4.8 của ARCH-BASELINE-002).

## 4. Ghi chú

- Mã Python DAG/PBFT ở repo chính (`Full_Implementation_Pack`, `core/consensus/bullshark.py`, `pbft.py`) đang chạy trên cụm 14 validator. Các giai đoạn ở đây độc lập, không tái sử dụng mã đó.
- Console `agentnet` vẫn hiển thị DAG-BFT là "Một phần", đúng với trạng thái này.
