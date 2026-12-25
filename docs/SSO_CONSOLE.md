# SSO cho bảng vận hành (đề xuất)

*Trạng thái: đã cài phần kiểm soát truy cập trong console và file compose tuỳ chọn. Chưa chạy với IdP thật vì IdP chưa được chọn. Mặc định hệ thống không bật SSO.*

## 0. Đã làm

- `python/agentnet/console/auth.py`: chỉ tin `X-Forwarded-User` / `X-Forwarded-Groups` khi request đến từ địa chỉ proxy được cấu hình (`CONSOLE_TRUSTED_PROXIES`). Không có nhóm được phép thì console không khởi động (fail closed). `/healthz` luôn mở.
- `server.py` và `__main__.py`: áp dụng kiểm tra cho mọi request GET/HEAD. Không cấu hình proxy thì hành vi như cũ.
- `docker-compose.sso.yml`: thêm `oauth2-proxy` (IP cố định 172.30.0.10 trên mạng `edge`), bỏ publish cổng của console, console chỉ tin proxy. Thiếu biến `OIDC_*` trong `.env` thì compose báo lỗi.
- Test: `tests/python/test_console_auth.py` (6 test, gồm kiểm tra HTTP end-to-end và từ chối header giả).

Chưa làm: chạy thử với IdP thật, chọn phiên bản `oauth2-proxy` đã kiểm chứng (đang dùng `v7.6.0`), TLS ngoài.


Tài liệu này đề xuất cách đặt đăng nhập SSO trước bảng vận hành (`agentnet.console`).
Hiện tại bảng không có đăng nhập và chỉ mở trên `127.0.0.1` (xem `docker-compose.yml`
và `python/agentnet/console/server.py`). Mục tiêu: chỉ người đã đăng nhập qua đơn vị
định danh (IdP) của tổ chức mới đọc được bảng, và bảng vẫn chỉ đọc.

## 1. Mục tiêu và ngoài phạm vi

**Mục tiêu**

- Mọi request tới bảng phải có phiên SSO hợp lệ, kể cả `/api/v1/*`.
- Phân quyền tối thiểu theo nhóm: `console-viewer` (chỉ đọc). Vai trò ký duyệt
  (`approver`) để dành cho khi đường ActionToken được xây (ARCH-BASELINE-002 mục 6.2, 6.3).
- Không đổi mã nghiệp vụ của bảng ở bước này. SSO nằm ở lớp trước bảng.

**Ngoài phạm vi**

- Không ký duyệt, không ghi xuống node. Bảng vẫn không có route ghi.
- Không chọn ngay IdP cụ thể. Thiết kế dùng OIDC chuẩn, nên chạy được với Google
  Workspace, Microsoft Entra ID, Okta hay Keycloak.
- Không xử lý SSO cho node p2p (cổng 7000 không có xác thực, xem `docker-compose.ports.yml`).

## 2. Kiến trúc đề xuất

```
trình duyệt ──HTTPS──► oauth2-proxy (cổng 4180, công khai trên 127.0.0.1)
                            │  kiểm tra phiên, chuyển hướng sang IdP (OIDC, PKCE)
                            ▼  chỉ khi đã đăng nhập và đúng nhóm
                       console (cổng 8080, KHÔNG publish ra host)
                            │
                            ▼  TCP
                       node-0 / node-1 / node-2 / follower
```

- **Reverse proxy:** `oauth2-proxy` (hoặc thành phần tương đương). Nó làm luồng OIDC
  (authorization code + PKCE), cookie phiên, đăng xuất, và kiểm tra nhóm.
- **Console:** đổi `ports:` từ `127.0.0.1:${CONSOLE_PORT}:8080` sang không publish.
  Chỉ proxy chạm được console qua mạng nội bộ Docker. Đây là điểm quan trọng nhất:
  nếu console còn publish, người có thể vượt qua SSO bằng cách gọi trực tiếp.
- **Tin header từ proxy:** console chỉ tin `X-Forwarded-User` / `X-Forwarded-Groups`
  khi request đến từ mạng nội bộ của proxy. Bước triển khai phải kiểm tra điều này,
  vì console không tự xác thực token.
- **Health check:** `/healthz` (đã có trong `server.py`) được miễn SSO để Docker kiểm tra sống.

## 3. Cấu hình

Biến mới, đặt trong `.env` (không commit giá trị bí mật):

| Biến | Ý nghĩa |
| --- | --- |
| `OIDC_ISSUER_URL` | URL của IdP (phải dùng HTTPS trong môi trường thật) |
| `OIDC_CLIENT_ID` | Client ID đăng ký trên IdP |
| `OIDC_CLIENT_SECRET` | Bí mật client, chỉ đưa qua secret của Docker hoặc biến môi trường |
| `OIDC_COOKIE_SECRET` | Khoá ký cookie phiên, 32 byte ngẫu nhiên |
| `OIDC_ALLOWED_GROUPS` | Nhóm được vào, ví dụ `console-viewer` |
| `OIDC_REDIRECT_URL` | Ví dụ `https://console.example.internal/oauth2/callback` |

Quy tắc: không đặt bí mật vào `docker-compose.yml` hay vào git. Dùng `.env` đã
được `.gitignore`.

## 4. Phân quyền

- Nhóm IdP `console-viewer` → vào được bảng, chỉ đọc.
- Nhóm `console-approver` → để dành. Chưa có chức năng nào dùng nhóm này, nên
  không cấp quyền ghi nào ở bước này.
- Người không thuộc nhóm nào được chấp nhận → trả 403 từ proxy, không tới console.

## 5. Phiên và đăng xuất

- Cookie `HttpOnly`, `Secure`, `SameSite=Lax`, thời hạn đề xuất 8 giờ, làm mới khi
  đang dùng.
- Đăng xuất xoá cookie ở proxy. Phiên trên IdP có thể vẫn còn, nên dùng đăng xuất
  toàn cục nếu IdP hỗ trợ.

## 6. Kế hoạch kiểm thử

1. Gọi `/api/v1/state` không có cookie → phải nhận 302 tới IdP hoặc 401/403, không có dữ liệu.
2. Gọi trực tiếp `console:8080` từ host → không kết nối được (không publish).
3. Tài khoản không thuộc nhóm → 403.
4. Tài khoản `console-viewer` → thấy bảng, số liệu khớp `/api/v1/state` đọc qua mạng nội bộ.
5. Giả header `X-Forwarded-User` từ ngoài proxy → bị bỏ qua.
6. Vẫn không có route ghi: `POST`, `PUT`, `DELETE` trả 405 như `tests/python/test_console.py` hiện có.
7. Đăng xuất xong, tải lại trang → yêu cầu đăng nhập lại.

Mỗi mục nên có test tự động trong `tests/`, chạy được bằng `docker compose run` với IdP giả
(ví dụ Keycloak trong compose riêng cho môi trường thử).

## 7. Rủi ro

- **Vượt proxy:** nếu console còn publish cổng, SSO vô nghĩa. Phải kiểm tra bằng bước 2 ở mục 6.
- **Tin header giả:** giải quyết bằng mục 2 (chỉ tin từ mạng proxy).
- **Bí mật lộ trong log:** oauth2-proxy có thể ghi token nếu bật debug; giữ log ở mức info.
- **Lệch nhóm IdP:** nhóm đổi tên trên IdP sẽ khoá người dùng ra ngoài. Ghi rõ nhóm trong runbook.

## 8. Quyết định cần chốt

1. **IdP:** Google Workspace, Microsoft Entra ID, Okta, Keycloak nội bộ, hay khác?
   Thiết kế không phụ thuộc IdP, nhưng nhóm và claim cần cấu hình đúng IdP đó.
2. **Proxy:** dùng `oauth2-proxy` hay thành phần khác đã có trong hạ tầng?
3. **Thời hạn phiên:** 8 giờ có phù hợp không?
4. **Ai được là `console-approver`** khi đường ActionToken được xây (ARCH-BASELINE-002 mục 17.3 còn mở).

## 9. Liên quan

- `docs/ARCHITECTURE.md` mục 12 (bảng vận hành): ghi nhận "chỉ đọc, không đăng nhập".
- `python/agentnet/console/server.py`: docstring nêu SSO là điều kiện trước khi mở rộng truy cập.
- ARCH-BASELINE-002 (repo `Full_Implementation_Pack`), mục 6.2, 6.3, 17.2, 17.3.
