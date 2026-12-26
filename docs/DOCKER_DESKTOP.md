# Chạy bảng vận hành trên Docker Desktop

Các lệnh dưới đây giống nhau trên macOS (Terminal) và Windows (PowerShell),
chạy ở thư mục gốc của repo.

## Chạy

1. Mở Docker Desktop và chờ nó báo đang chạy. Kiểm tra:

   ```bash
   docker compose version
   ```

2. Lấy nhánh có bảng vận hành:

   ```bash
   git fetch origin
   ```

   ```bash
   git checkout claude/operator-console-docker
   ```

3. Build và chạy 3 validator, 1 node theo dõi và bảng. Lần đầu mất vài phút để
   build Rust:

   ```bash
   docker compose up --build -d
   ```

4. Mở <http://127.0.0.1:8080>.

5. Kiểm tra bảng đọc được node nào:

   ```bash
   docker compose run --rm --no-deps console --check
   ```

   Kết quả đúng có 4 dòng `OK` và dòng `Đọc được 4/4 node.` Mỗi dòng `LỖI` ghi
   lý do; xem mục "Khi có lỗi" bên dưới.

Thử một validator ngừng: chuỗi vẫn chạy, vì mỗi slot thuộc về một validator và
node-0, node-1 vẫn tạo block ở slot của họ; chỉ slot của node-2 bị trống. Bảng
báo node-2 không trả lời, rồi sau hai slot báo node-2 lỡ slot liên tiếp.

```bash
docker compose stop node-2
```

Bật lại: node-2 nạp các block đã lưu trong volume của nó, rồi đồng bộ phần còn
thiếu từ các node khác.

```bash
docker compose start node-2
```

Dừng cả cụm. Block vẫn nằm trong volume, lần `up` sau chạy tiếp từ đó:

```bash
docker compose down
```

Xoá hết dữ liệu và bắt đầu chuỗi mới. Cần làm khi đổi `--validators`,
`--alloc` hoặc `--slot-ms`, vì các giá trị này tạo
nên genesis; node báo lỗi có `down -v` nếu dữ liệu cũ thuộc genesis khác:

```bash
docker compose down -v
```

## Đổi cấu hình

Mọi cấu hình nằm trong một tệp `.env` cạnh `docker-compose.yml`. Tạo nó từ mẫu:

```bash
cp .env.example .env
```

Trên Windows PowerShell, `cp` cũng chạy được. Sửa `.env` rồi chạy lại
`docker compose up -d`.

- `CONSOLE_PORT=8090` khi cổng 8080 trên máy đã bị dùng.
- `CONSOLE_NODES=...` khi muốn bảng đọc node khác với 4 node của compose, ví dụ
  node bạn tự chạy và đã publish cổng ra máy:
  `CONSOLE_NODES=host.docker.internal:7000-7002`. Trong Docker Desktop, tên
  `host.docker.internal` trỏ về máy của bạn.

Dạng viết của `CONSOLE_NODES`, ngăn cách bằng dấu phẩy:

| Viết | Nghĩa |
| --- | --- |
| `node-0:7000` | một node, tên hiển thị là `node-0` |
| `may-a=host.docker.internal:7000` | một node, tự đặt tên hiển thị |
| `host.docker.internal:7000-7003` | bốn node trên các cổng 7000 tới 7003 |

Node bạn tự chạy phải nghe trên `0.0.0.0` trong container
(`--listen 0.0.0.0:7000`) và phải có cùng `--validators` và `--alloc` với các
node khác.

## Khi có lỗi

| Dòng `LỖI` ghi | Cách sửa |
| --- | --- |
| không phân giải được tên máy | Container node đã dừng hoặc tên sai. Xem `docker compose ps`; với node chạy ngoài compose, dùng `host.docker.internal`. |
| bị từ chối kết nối | Node chưa chạy, sai cổng, chưa publish cổng, hoặc node nghe trên `127.0.0.1`. Xem `docker compose logs node-0`. |
| quá thời gian chờ | Không có đường mạng tới node, thường do VPN hoặc tường lửa. |
| Node không khởi động, log có `docker compose down -v` | Dữ liệu trong volume thuộc genesis cũ. Chạy `docker compose down -v` rồi `docker compose up -d`. |
| node trả lời không đúng giao thức | Cổng đó không phải node agentnet, hoặc image cũ. Chạy `docker compose build`. |

Trang không mở được: `docker compose ps` phải cho thấy `console` ở trạng thái
`healthy`; xem thêm `docker compose logs console`.

## Thêm: chạy bảng bằng Python ngoài Docker

Để sửa mã của bảng mà không build lại image, mở cổng các node ra máy rồi chạy
bảng bằng Python 3.10 trở lên (không cần cài gì thêm):

```bash
docker compose -f docker-compose.yml -f docker-compose.ports.yml up --build -d node-0 node-1 node-2 follower
```

macOS:

```bash
PYTHONPATH=python python3 -m agentnet.console --nodes 127.0.0.1:7000-7003
```

Windows PowerShell:

```powershell
$env:PYTHONPATH = "python"; python -m agentnet.console --nodes 127.0.0.1:7000-7003
```

Bảng chỉ mở trên `127.0.0.1` vì chưa có đăng nhập. Đừng mở cho máy khác khi
chưa có SSO đứng trước.
