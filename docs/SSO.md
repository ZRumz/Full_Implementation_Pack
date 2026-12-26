# SSO cho bảng vận hành: quyết định và cách dựng

Trạng thái: **đã chọn, chưa dựng**. Tài liệu này ghi quyết định và các bước còn lại.

## Quyết định

- **IdP: Keycloak, tự host** (OIDC). Chạy trong Docker trên máy vận hành.
- **Proxy đăng nhập: oauth2-proxy** đứng trước console. Console không tự xử lý mật khẩu hay token.
- **Console:** chỉ nhận danh tính từ header do proxy đặt, và chỉ khi request đến từ IP proxy đã khai báo (`--trusted-proxies`). Vai trò lấy từ `--roles-file`.

## Vì sao Keycloak

- Không cần tài khoản bên thứ ba, và danh sách người vận hành không rời khỏi máy.
- Chuẩn OIDC, nên đổi sang Entra ID, Google Workspace hay IdP nội bộ sau này chỉ cần đổi issuer và client.
- Hỗ trợ vai trò và nhóm, nhưng console vẫn dùng file vai trò của nó làm nguồn chân lý (xem mục dưới).

Phương án đã loại: Entra ID hay Google cần tenant hoặc tài khoản thật của tổ chức. Tự viết xác thực trong console là không chấp nhận được (ARCH-BASELINE-002, mục 17.2).

## Hợp đồng header

| Thành phần | Trách nhiệm |
| --- | --- |
| Keycloak | Xác thực người dùng, phát token OIDC |
| oauth2-proxy | Bắt buộc đăng nhập; **đặt** header người dùng cho mọi request đã xác thực |
| Console | Chỉ tin header khi request đến từ `--trusted-proxies`; vai trò từ `--roles-file` |

- Tên header phải khớp giữa proxy và console: `--user-header` (mặc định `X-Auth-User`). Nên dùng email làm định danh, và khóa trong `--roles-file` phải là đúng giá trị đó.
- Console **không** được publish trực tiếp. Chỉ proxy được publish, và console nằm trên mạng nội bộ của Docker.
- Proxy phải xóa header người dùng do client gửi vào trước khi đặt header của chính nó.

## Các bước còn lại (cần bạn làm)

1. **Dựng Keycloak** trong Docker, bind `127.0.0.1`. Tạo realm `agentnet-ops`, một client OIDC cho oauth2-proxy, và đặt mật khẩu admin. Tôi không tạo tài khoản quản trị thay bạn.
2. **Tạo người vận hành** trong Keycloak, kèm email làm tên đăng nhập.
3. **Tạo cookie secret và client secret** cho oauth2-proxy. Lưu trong `.env` cục bộ, không commit.
4. **Viết file vai trò** `roles.json`, ví dụ:

```json
{
  "ops@example.org": ["viewer"],
  "approver@example.org": ["approver"]
}
```

5. **Chạy oauth2-proxy** trước console, rồi khởi động console với:

```powershell
python -m agentnet.console --nodes "<danh sách node>" --listen 0.0.0.0:8080 `
  --trusted-proxies <IP-container-oauth2-proxy> `
  --roles-file roles.json --user-header X-Auth-User
```

Cấu hình oauth2-proxy cần đối chiếu với phiên bản đang dùng, vì tên tham số thay đổi giữa các bản. Trước khi dựng, hãy kiểm tra với tài liệu của phiên bản đó, và đảm bảo proxy đặt đúng header đã khai báo.

## Kiểm tra sau khi dựng

- Truy cập console qua proxy khi chưa đăng nhập: phải được chuyển đến màn hình đăng nhập Keycloak.
- Sau khi đăng nhập bằng người có vai trò `viewer`: `GET /api/v1/action-tokens` trả 200.
- Gọi trực tiếp console (không qua proxy) với header giả: phải trả 403.
- Người không có trong `roles.json`: phải trả 403.
