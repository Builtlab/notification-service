# Notification Service — API Contract (`v1.2.0`)

Tài liệu đặc tả giao tiếp HTTP REST API dành cho các service nội bộ và public tích hợp với `notification-service`.

- **OpenAPI 3.1 Spec**: [`api/openapi.yaml`](../api/openapi.yaml) (import trực tiếp vào Postman / Swagger / Insomnia / codegen).
- **Base URLs**:
  - Local dev: `http://localhost:8080`
  - Internal Docker (`notification-network`): `http://notification-service:8080`
  - Builtlab Server (Tailscale/LAN): `http://100.84.196.69:8085`

---

## 1. Authentication & Authorization

Tất cả endpoint `/api/v1/*` yêu cầu xác thực bằng một trong hai header:
- `X-API-Key: <key>`
- `Authorization: Bearer <key>`

### Hai cấp khóa
1. **Service API Key** (tạo qua `POST /api/v1/admin/api-keys`, prefix `ntf_live_...`):
   - Gắn cứng với `app_id` trong DB (`nutrifit`, `pazlo`, `public-landing`...).
   - Server **tự khóa cứng `app_id` theo key**, bỏ qua mọi `X-App-ID` / `app_id` giả mạo trong body.
   - Tự áp dụng quota rate limit riêng (`rate_limit_rps` / `rate_limit_burst`) nếu được cấu hình.
   - Bị chặn `403 FORBIDDEN` khi gọi `/api/v1/admin/*`.
2. **Admin API Key** (cấu hình trong `ADMIN_API_KEYS` hoặc fallback `API_KEYS`):
   - Toàn quyền bao gồm `/api/v1/admin/api-keys/*`.

*(Endpoints `/healthz` và `/readyz` là public, không cần API key và không bị tính rate limit.)*

---

## 2. Standard Headers

### Request Headers
| Header | Bắt buộc | Mô tả |
|---|---|---|
| `X-API-Key` | Có* | API key của service (*hoặc `Authorization: Bearer <key>`). |
| `X-App-ID` | Tùy chọn | Định danh app gọi khi dùng static/admin key. Nếu dùng DB Service Key, server tự ghi đè bằng `app_id` của key. |
| `X-Trace-ID` | Tùy chọn | Distributed trace ID. Tự lấy từ W3C `traceparent` (`00-<32hex>-...`) nếu không gửi `X-Trace-ID`, hoặc tự sinh 32-hex. Lưu vào cả `notifications` và `audit_logs`. |
| `X-Request-ID` | Tùy chọn | Correlation ID cho 1 HTTP request (tự sinh `req_<16hex>` nếu bỏ trống). |
| `X-Idempotency-Key` | Khuyến nghị | Khóa chống gửi trùng cho `POST /api/v1/notifications/send` (có thể truyền trong body `idempotency_key`). |

### Response Headers
| Header | Mô tả |
|---|---|
| `X-Request-ID` | Request ID của request hiện tại. |
| `X-Trace-ID` | Trace ID xuyên suốt (dùng để tra cứu `GET /api/v1/notifications?trace_id=...` và `GET /api/v1/audit-logs?trace_id=...`). |
| `X-RateLimit-Limit` | Burst limit tối đa của caller. |
| `X-RateLimit-Remaining` | Số request còn lại trong bucket hiện tại. |
| `X-RateLimit-Reset` | Unix timestamp (giây) khi bucket hồi đầy. |
| `Retry-After` | Số giây tối thiểu cần chờ trước khi gọi lại (chỉ có khi HTTP `429`). |

---

## 3. Error Envelope & Status Codes

Mọi phản hồi lỗi đều dùng chung định dạng JSON:

```json
{
  "code": "INVALID_INPUT",
  "error": "recipient.email is required for email channel",
  "request_id": "req_9f2a1c4b8e7d6a5c",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```

| HTTP Status | `code` | Ý nghĩa |
|---|---|---|
| `400` | `INVALID_JSON`, `INVALID_INPUT`, `UNSUPPORTED_CHANNEL`, `BATCH_TOO_LARGE`, `INVALID_TEMPLATE_PAYLOAD` | Payload không hợp lệ hoặc vượt giới hạn (1 MiB cho notification, 2 MiB cho template, tối đa 100 item/batch). |
| `401` | `UNAUTHORIZED` | Thiếu hoặc sai API key, hoặc key đã bị revoke/hết hạn. |
| `403` | `FORBIDDEN` | Service key thường gọi vào route `/api/v1/admin/*`. |
| `404` | `TEMPLATE_NOT_FOUND`, `NOTIFICATION_NOT_FOUND`, `API_KEY_NOT_FOUND` | Không tìm thấy tài nguyên. |
| `422` | `TEMPLATE_RENDER_ERROR` | Cú pháp Go `html/template` / `text/template` lỗi. |
| `429` | `RATE_LIMITED` | Vượt quá rate limit (xem header `Retry-After`). |
| `501` | `PROVIDER_NOT_CONFIGURED`, `API_KEY_MANAGER_DISABLED` | Channel/tính năng chưa được cấu hình provider. |
| `502` | `DELIVERY_FAILED` | Provider gửi mail/push (Cloudflare/SMTP) trả lỗi khi gửi đồng bộ (`async: false`). |
| `503` | `QUEUE_FULL`, `STORE_UNAVAILABLE` | Queue đầy hoặc DB chưa sẵn sàng. |

---

## 4. Health & Discovery Endpoints

### `GET /healthz`
Kiểm tra liveness.
- **Response `200 OK`**: `{"status":"ok"}`

### `GET /readyz`
Kiểm tra readiness (ping PostgreSQL + liệt kê channels đang hoạt động).
- **Response `200 OK`**: `{"status":"ready","channels":["email"]}`

### `GET /api/v1/channels`
Liệt kê các channel đang được đăng ký.
- **Response `200 OK`**: `{"channels":["email"]}`

---

## 5. Notifications API

### 5.1. Gửi 1 Notification — `POST /api/v1/notifications/send`

Hỗ trợ 2 chế độ:
- **Template-based** *(khuyến nghị)*: truyền `template`, `locale` (mặc định `"en"`), `data`.
- **Raw content**: truyền trực tiếp `subject`, `body_html`, `body_text`.

#### Request Body
```json
{
  "idempotency_key": "welcome:nutrifit:user_42",
  "channel": "email",
  "recipient": {
    "email": "user@example.com",
    "name": "Danh",
    "cc": [],
    "bcc": [],
    "reply_to": "support@yourdomain.com"
  },
  "template": "welcome",
  "locale": "vi",
  "data": {
    "AppName": "NutriFit",
    "Name": "Danh",
    "ActionURL": "https://nutrifit.app/start"
  },
  "from": "no-reply@yourdomain.com",
  "from_name": "NutriFit",
  "headers": {},
  "metadata": {
    "user_id": "42",
    "event": "user_registered"
  },
  "async": true,
  "scheduled_at": "2026-12-24T01:00:00Z"
}
```

- Khi `scheduled_at` được truyền (RFC3339 UTC), hệ thống tự đẩy qua **River** và giữ đến đúng thời điểm đó mới gửi.
- Nếu `async: true` (hoặc có `scheduled_at`) → trả **`202 Accepted`**.
- Nếu `async: false` → gửi đồng bộ và trả **`200 OK`**.

#### Response (`202 Accepted` / `200 OK`)
```json
{
  "notification_id": "ntf_9f2a1c4b8e7d6a5c3b2a1098",
  "channel": "email",
  "provider": "resend_api",
  "provider_message_id": "re_msg_123",
  "status": "queued",
  "attempts": 0,
  "idempotent_replay": false,
  "created_at": "2026-12-24T01:00:00Z",
  "updated_at": "2026-12-24T01:00:00Z"
}
```
*(Giá trị `status`: `queued` | `sending` | `sent` | `failed`; `provider`: `resend_api` | `cloudflare_api` | `smtp` | `log`; `idempotent_replay`: chỉ xuất hiện với giá trị `true` khi request trùng `idempotency_key` trả về kết quả đã lưu.)*

---

### 5.2. Gửi Hàng Loạt — `POST /api/v1/notifications/batch`

Tối đa **100 notifications / request**. Thích hợp cho các tác vụ daily send / cron từ `business-service`.

#### Request Body
```json
{
  "notifications": [
    {
      "idempotency_key": "daily:nutrifit:u1:2026-12-24",
      "channel": "email",
      "recipient": { "email": "u1@example.com" },
      "template": "daily_digest",
      "locale": "vi",
      "data": { "Name": "An" },
      "async": true,
      "scheduled_at": "2026-12-24T01:00:00Z"
    }
  ]
}
```

#### Response (`200 OK`)
```json
{
  "count": 1,
  "results": [
    {
      "index": 0,
      "result": {
        "notification_id": "ntf_...",
        "channel": "email",
        "status": "queued",
        "attempts": 0,
        "created_at": "2026-12-24T00:00:00Z",
        "updated_at": "2026-12-24T00:00:00Z"
      }
    }
  ]
}
```

---

### 5.3. Tra cứu trạng thái 1 Notification — `GET /api/v1/notifications/{id}`
Trả về `SendResult` mới nhất (hoặc `404 NOTIFICATION_NOT_FOUND`).

### 5.4. Lịch sử Notifications — `GET /api/v1/notifications`
Query parameters:
- `trace_id`: lọc theo Trace ID
- `app_id`: lọc theo service
- `channel`: `email` | `fcm` | `sms`
- `status`: `queued` | `sending` | `sent` | `failed`
- `limit` (mặc định `20`, tối đa `100`), `offset` (mặc định `0`)

---

## 6. Templates CRUD API

Thứ tự resolve template khi gửi:
`(app_id, channel, name, locale)` → `(app_id, channel, name, "en")` → `("shared", channel, name, locale)` → `("shared", channel, name, "en")` → embedded defaults (`welcome`, `otp`, `reset_password`).

### 6.1. Tạo / Upsert Template — `POST /api/v1/templates`
Hỗ trợ **cả 2 Content-Type** (tối đa **2 MiB**):
- **`multipart/form-data`** *(khuyến nghị cho HTML dài)*: fields `app_id`, `channel`, `name`, `locale`, `description`, `subject`, và file/field `body_html` (`@file.html`), `body_text` (`@file.txt`).
- **`application/json`**: hỗ trợ `body_html` hoặc `body_html_base64`, `body_text` hoặc `body_text_base64`.

Trả `201 Created` nếu tạo mới (`version: 1`), `200 OK` nếu upsert cập nhật (`version > 1`).

### 6.2. Liệt kê Templates — `GET /api/v1/templates`
Query parameters: `app_id`, `channel`.

### 6.3. Xem chi tiết Template — `GET /api/v1/templates/{id}`
Trả về đầy đủ `StoredTemplate` (gồm source `subject`, `body_html`, `body_text`, `version`).

### 6.4. Cập nhật Template — `PUT /api/v1/templates/{id}`
Hỗ trợ cả `multipart/form-data` và `application/json`, tự validate syntax Go template, tăng `version` và xóa cache ngay lập tức.

### 6.5. Xóa Template — `DELETE /api/v1/templates/{id}`
Trả `204 No Content` (hoặc `404 TEMPLATE_NOT_FOUND`).

### 6.6. Preview Template — `POST /api/v1/templates/preview`
- **Preview template đã lưu**: truyền `app_id`, `channel`, `template`, `locale`, `data`.
- **Preview draft chưa lưu**: truyền trực tiếp `subject`, `body_html`, `body_text`, `data` (bỏ trống `template`).

---

## 7. Audit Logs API

Mọi request `/api/v1/*` đều được ghi immutable audit log (kèm `trace_id`, `request_id`, `actor_app_id`, `actor_key_hash`, `actor_ip`, `action`, `resource_type`, `resource_id`, `outcome`, `status_code`). Các thao tác ghi Postgres (`notifications`, `templates`) được commit **atomic `insert + audit`** trong cùng 1 transaction.

### `GET /api/v1/audit-logs`
Query parameters:
- `trace_id`
- `action` (`notification.send`, `notification.batch_send`, `notification.list`, `notification.get`, `template.upsert`, `template.update`, `template.delete`, `template.list`, `template.get`, `template.preview`, `channel.list`, `audit.list`)
- `actor_app_id`
- `resource_type` (`notification`, `template`, `channel`, `audit_log`, `api`)
- `resource_id`
- `outcome` (`success` | `failure`)
- `limit` (mặc định `20`, tối đa `100`), `offset`

---

## 8. Admin Service API Keys CRUD (`/api/v1/admin/api-keys`)

> Yêu cầu **Admin API Key** (`ADMIN_API_KEYS`). Service key thường sẽ nhận `403 FORBIDDEN`.

### 8.1. Đăng ký API Key cho 1 service — `POST /api/v1/admin/api-keys`
```json
{
  "app_id": "nutrifit",
  "name": "NutriFit Production",
  "scopes": ["notifications:send", "templates:read", "templates:write"],
  "default_from": "no-reply@builtlab.io.vn",
  "default_from_name": "NutriFit",
  "allowed_from_names": ["NutriFit", "NutriFit Coach", "NutriFit Billing"],
  "rate_limit_rps": 50,
  "rate_limit_burst": 100,
  "expires_at": "2027-12-31T23:59:59Z"
}
```
- `default_from_name`: Brand name mặc định khi service không truyền `from_name` trong request gửi mail.
- `allowed_from_names`: Danh sách các brand name mà service được phép chọn qua `from_name` (bỏ trống = không giới hạn).
- `rate_limit_rps` & `rate_limit_burst`: tùy chọn; bỏ trống = dùng global default từ `.env`.
- **Response `201 Created`**: Trả về `key` (metadata) và `plaintext_key` (`ntf_live_...` — **chỉ hiển thị duy nhất 1 lần**).

### 8.2. Liệt kê API Keys — `GET /api/v1/admin/api-keys?app_id=`
Trả danh sách metadata key (chỉ hiện `key_prefix`, **không bao giờ** trả `key_hash` hay raw key).

### 8.3. Xem chi tiết Key — `GET /api/v1/admin/api-keys/{id}`

### 8.4. Cập nhật Key (đổi tên, scopes, rate limit, hạn dùng) — `PUT /api/v1/admin/api-keys/{id}`
Có hiệu lực **realtime** (xóa cache Redis/RAM ngay lập tức).

### 8.5. Rotate Key — `POST /api/v1/admin/api-keys/{id}/rotate`
Sinh key mới giữ nguyên `app_id`, `name`, `scopes`, `rate_limit_rps`, `rate_limit_burst`, `expires_at` và **thu hồi ngay key cũ** (`201 Created` kèm `plaintext_key` mới).

### 8.6. Thu hồi Key — `DELETE /api/v1/admin/api-keys/{id}`
Revoke ngay lập tức và xóa khỏi cache (`204 No Content`).
