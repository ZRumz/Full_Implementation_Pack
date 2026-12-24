# Chạy bảng vận hành với node trên Docker Desktop

Hướng dẫn này dùng được cho Docker Desktop trên macOS (Intel và Apple Silicon),
Windows (WSL 2) và Docker Engine trên Linux. Mọi lệnh chạy ở thư mục gốc của
repo.

Bảng vận hành đọc node qua cổng TCP của giao thức peer (`get_metrics`,
`get_node_info`, `get_blocks`). Trang web và API do chính bảng phục vụ trên
cùng một địa chỉ, nên không cần bật CORS. Bảng không ghi gì vào node.

Chọn một trong ba cách, tùy node của bạn đang chạy ở đâu.

| Cách | Node chạy ở | Bảng chạy ở | Bảng tìm node bằng |
| --- | --- | --- | --- |
| 1 | Docker (compose của repo) | Docker (cùng compose) | tên service: `node-0:7000` |
| 2 | Docker (compose của repo) | Máy của bạn, bằng Python | cổng publish: `127.0.0.1:7000` |
| 3 | Docker, bạn tự khởi động | Docker (service `console`) | `host.docker.internal:<cổng>` |

## Chuẩn bị

- Docker Desktop đang chạy. Lần build đầu cần mạng để tải crate Rust và mất
  vài phút; nên để Docker Desktop dùng từ 4 GB RAM trở lên
  (Settings > Resources).
- Cách 2 cần thêm Python 3.10 trở lên. Bảng chỉ dùng thư viện chuẩn, không cần
  `pip install` hay build extension Rust.

## Cách 1: tất cả trong compose (nên dùng)

```bash
docker compose up --build -d
```

Mở <http://127.0.0.1:8080>. Kiểm tra từ dòng lệnh:

```bash
python3 docker/smoke.py
```

Nếu cổng 8080 trên máy đã bị dùng, chọn cổng khác. macOS, Linux:

```bash
CONSOLE_PORT=8090 docker compose up -d
```

Windows PowerShell:

```powershell
$env:CONSOLE_PORT = "8090"; docker compose up -d
```

Hoặc ghi `CONSOLE_PORT=8090` vào tệp `.env` cạnh `docker-compose.yml`; compose
tự đọc tệp này trên mọi hệ điều hành.

Thử một validator ngừng rồi chạy lại:

```bash
docker compose stop node-2
```

```bash
docker compose start node-2
```

Dừng cả cụm:

```bash
docker compose down
```

## Cách 2: node trong Docker, bảng chạy trên máy

Chạy bốn node và publish cổng của chúng ra `127.0.0.1` (node-0 → 7000,
node-1 → 7001, node-2 → 7002, follower → 7003):

```bash
docker compose -f docker-compose.yml -f docker-compose.ports.yml up --build -d node-0 node-1 node-2 follower
```

Chạy bảng trên máy. macOS, Linux:

```bash
PYTHONPATH=python python3 -m agentnet.console --listen 127.0.0.1:8080 --node node-0=127.0.0.1:7000 --node node-1=127.0.0.1:7001 --node node-2=127.0.0.1:7002 --node follower=127.0.0.1:7003
```

Windows PowerShell:

```powershell
$env:PYTHONPATH = "python"; python -m agentnet.console --listen 127.0.0.1:8080 --node node-0=127.0.0.1:7000 --node node-1=127.0.0.1:7001 --node node-2=127.0.0.1:7002 --node follower=127.0.0.1:7003
```

Mở <http://127.0.0.1:8080>. Cách này tiện khi bạn sửa mã của bảng: chỉ cần
chạy lại lệnh Python, không phải build lại image.

## Cách 3: node bạn tự chạy, bảng trong Docker

Dùng khi node chạy trong container khác (lệnh `docker run` riêng hoặc một
compose khác). Mỗi node cần:

- nghe trên `0.0.0.0` bên trong container (`--listen 0.0.0.0:7000`); nghe trên
  `127.0.0.1` thì bên ngoài container không vào được;
- publish cổng ra máy, ví dụ `-p 127.0.0.1:7000:7000`;
- cùng `--validators` và `--alloc` với các node khác, vì hai giá trị này tạo
  nên genesis.

Ví dụ ba validator chạy bằng `docker run` từ image của repo:

```bash
docker compose build node-0
```

```bash
docker network create agentnet-own
```

```bash
docker run -d --name own-0 --network agentnet-own -p 127.0.0.1:7100:7000 agentnet-node:dev --listen 0.0.0.0:7000 --key v0
```

```bash
docker run -d --name own-1 --network agentnet-own -p 127.0.0.1:7101:7000 agentnet-node:dev --listen 0.0.0.0:7000 --key v1 --peer own-0:7000
```

```bash
docker run -d --name own-2 --network agentnet-own -p 127.0.0.1:7102:7000 agentnet-node:dev --listen 0.0.0.0:7000 --key v2 --peer own-1:7000
```

Rồi chạy riêng service `console`, chỉ tới các cổng đó qua
`host.docker.internal`. macOS, Linux:

```bash
CONSOLE_NODES=own-0=host.docker.internal:7100,own-1=host.docker.internal:7101,own-2=host.docker.internal:7102 docker compose up --build -d --no-deps console
```

Windows PowerShell:

```powershell
$env:CONSOLE_NODES = "own-0=host.docker.internal:7100,own-1=host.docker.internal:7101,own-2=host.docker.internal:7102"; docker compose up --build -d --no-deps console
```

Docker Desktop tự có tên `host.docker.internal`, và nó tới được cả cổng
publish trên `127.0.0.1` của máy. Trên Linux, compose của repo thêm tên này
cho service `console`, nhưng nó trỏ tới cầu mạng Docker, nên cổng publish chỉ
trên `127.0.0.1` không tới được. Trên Linux, hoặc khi không muốn publish cổng,
nối bảng vào cùng mạng với node và dùng tên container. macOS, Linux:

```bash
CONSOLE_NODES=own-0=own-0:7000,own-1=own-1:7000,own-2=own-2:7000 docker compose up --build -d --no-deps console
```

```bash
docker network connect agentnet-own full_implementation_pack-console-1
```

Tên container của bảng theo tên thư mục repo; xem đúng tên bằng
`docker compose ps`.

## Khi bảng không đọc được node

Mục **Hạ tầng** của bảng ghi lý do dưới từng node. Ý nghĩa và cách sửa:

| Bảng ghi | Thường do | Cách sửa |
| --- | --- | --- |
| không phân giải được tên máy | Container node đã dừng, tên trong `CONSOLE_NODES` hoặc `--node` sai, hoặc bảng chạy trên máy mà lại dùng tên service | Trong compose dùng `node-0:7000`; trên máy dùng `127.0.0.1:7000`; từ container tới cổng trên máy dùng `host.docker.internal:7000`. |
| bị từ chối kết nối | Node chưa chạy, sai cổng, chưa publish cổng, hoặc node nghe trên `127.0.0.1` trong container | `docker compose ps`, `docker compose logs node-0`; với cách 2 nhớ thêm `-f docker-compose.ports.yml`; node trong container phải `--listen 0.0.0.0:7000`. |
| quá thời gian chờ | Không có đường mạng tới node, thường do tường lửa hoặc VPN | Thử `127.0.0.1` thay cho địa chỉ khác; tắt VPN rồi thử lại. |
| node trả lời không đúng giao thức | Cổng đó không phải node agentnet, hoặc node bản cũ chưa có `get_node_info` | Build lại image: `docker compose build`. |
| Genesis khác | Các node chạy với `--validators` hoặc `--alloc` khác nhau | Khởi động lại mọi node với cùng hai giá trị. |

Trang không mở được ở <http://127.0.0.1:8080>: xem `docker compose ps` (service
`console` phải là `healthy`) và `docker compose logs console`. Nếu cổng đã bị
dùng, đổi `CONSOLE_PORT` như ở cách 1.

Bảng chỉ mở trên `127.0.0.1` vì chưa có đăng nhập. Đừng đổi sang `0.0.0.0` để
mở cho máy khác khi chưa có SSO đứng trước.
