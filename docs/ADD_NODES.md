# Thêm node cho cụm agentnet (kế hoạch)

*Trạng thái: kế hoạch. Đã kiểm tra cấu hình bằng `docker compose config`, chưa khởi động node nào.*

## 1. Hai loại node, hai mức rủi ro

| Loại | Có `--key`? | Ảnh hưởng tới chuỗi | Cách thêm |
| --- | --- | --- | --- |
| Follower (theo dõi) | Không | Không. Không đề xuất khối, chỉ đồng bộ và đọc | Thêm service, cùng genesis, `--peer` tới node đã có |
| Validator | Có | Có. Thay đổi lịch đề xuất và quorum | Cần thay đổi genesis hoặc governance `add_validator`, cùng allowlist và chữ ký duyệt |

Kế hoạch này chỉ thêm **follower**. Thêm validator là quyết định riêng (mục 5).

## 2. Ràng buộc đã xác nhận trong mã

- Genesis phải giống nhau trên mọi node: `--validators`, `--alloc`, `--slot-ms`,
  `--proposer-timeout-slots`. Hash genesis lệch thì node từ chối kết nối (ARCHITECTURE.md mục 4).
- `--key` bỏ trống là node không đề xuất khối (`crates/chain-node/src/main.rs`, dòng 29).
- Validator tới lượt im lặng làm chuỗi chậm (mỗi lượt khoảng 4 giây thay vì 1), và
  `ValidatorSet::remove` không cho tập rỗng.
- `ObserverAdapter` của agentnet là **chế độ tư vấn**: đề xuất được duyệt chỉ ghi nhật ký,
  không áp dụng lên node, vì áp dụng trên một node sẽ làm các node lệch lịch validator.
- `validator_allowlist` mặc định rỗng, nên không có validator nào được thêm qua governance.

## 3. Thay đổi đề xuất (đã tạo, chưa áp dụng)

File `docker-compose.followers.yml` thêm hai follower:

| Service | Peer | Volume |
| --- | --- | --- |
| `follower-2` | `node-0`, `node-1` | `follower-2-data` |
| `follower-3` | `node-0`, `node-2` | `follower-3-data` |

Kiểm tra đã chạy: `docker compose -f docker-compose.yml -f docker-compose.followers.yml config --quiet` → OK.
Hiện không có container `follower-2` hay `follower-3` nào đang chạy.

Không đổi `docker-compose.yml`, không đổi genesis, không đổi `console`.

## 4. Cách chạy (khi bạn duyệt)

```powershell
docker compose -f docker-compose.yml -f docker-compose.followers.yml config --quiet
docker compose -f docker-compose.yml -f docker-compose.followers.yml up --build -d follower-2 follower-3
docker compose -f docker-compose.yml -f docker-compose.followers.yml ps
```

Kiểm tra sau khi chạy:

1. `follower-2` và `follower-3` ở trạng thái `running`, log có dòng `status height=...` và `peers=` khác 0.
2. Chiều cao của hai follower bám theo `node-0` (chênh lệch vài khối là bình thường vì đang đồng bộ).
3. Hash tip khớp với `node-0` cùng chiều cao.
4. Trên console, thêm hai node vào `CONSOLE_NODES` (sửa `.env`, không sửa mã) rồi kiểm tra `/api/v1/state` đếm đúng `nodes_total`.

Rollback: `docker compose -f docker-compose.yml -f docker-compose.followers.yml rm -sf follower-2 follower-3`.
Volume giữ block, xoá bằng `docker volume rm` nếu muốn bỏ hẳn.

## 5. Ngoài phạm vi: thêm validator

Muốn thêm validator thật cần một trong hai đường:

- **Chuỗi mới:** đổi `--validators` cho mọi node, tức là genesis mới. Chuỗi hiện tại bị bỏ.
- **Governance:** `add_validator` qua ApprovalGate. Cần nới `validator_allowlist`, đủ chữ ký duyệt
  (`CONSOLE_APPROVALS` đang là `2-of-3`, chưa chốt), và đường ActionToken, hiện là `not-implemented`.

Khoá validator hiện sinh từ nhãn (`insecure_from_label`), chỉ dùng cho thử nghiệm. Trước khi có validator
thật phải thay bằng khoá ngẫu nhiên có quản lý.

## 6. Quyết định cần chốt

1. Có chạy follower ngay không? Khuyến nghị: có, vì không ảnh hưởng đồng thuận.
2. Có cần publish cổng follower ra host không? Mặc định không (đúng với `docker-compose.ports.yml`).
3. Thêm validator: chuỗi mới hay governance? Đây là quyết định kiến trúc, chưa làm ở bước này.
