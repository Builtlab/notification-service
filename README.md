# Notification Service

Centralized, extensible notification microservice written in Go (stdlib-first, zero external runtime dependencies). Designed so any internal service (`nutrifit-api`, `pazlo-be`, etc.) can send notifications over HTTP today and migrate seamlessly to RabbitMQ or Kafka tomorrow.

## Features

- **Multi-Channel Architecture**: Registry-based `channel.Sender` abstraction (`email` ready out of the box; extension points in `internal/provider/fcm` and `internal/provider/sms`).
- **Email Providers (Cloudflare, Resend, SMTP, Log)**:
  - **Cloudflare Email Service**: `EMAIL_PROVIDER=cloudflare` (`POST /accounts/{account_id}/email/sending/send`).
  - **Resend REST API**: `EMAIL_PROVIDER=resend` (`POST https://api.resend.com/emails` with `RESEND_API_KEY`, free 3,000 emails/month).
  - **SMTP**: `EMAIL_PROVIDER=smtp` (Cloudflare implicit TLS 465, Brevo/SES STARTTLS 587, or local Mailpit 1025).
  - **Dry-run**: `EMAIL_PROVIDER=log` for zero-credential development.
- **PostgreSQL Persistence (`pgx/v5`)**: Auto-migrates `notifications` & `notification_attempts` tables, durable idempotency keys, delivery audit logs, and history query API (`GET /api/v1/notifications`). Falls back to in-memory store when `DATABASE_URL` is empty.
- **River Job Queue (`riverqueue/river`)**: PostgreSQL-backed durable async queue (`BROKER_DRIVER=river`) with per-channel queues (`email`, `fcm`, `sms`), scheduled delivery (`scheduled_at`), non-blocking exponential backoff retries, and instant cancellation of permanent errors (`river.JobCancel`). Falls back to in-memory worker pool when `BROKER_DRIVER=memory`.
- **Template Engine**: Go `html/template` (auto-escaped HTML) + `text/template` (subject & plain text), with embedded default templates (`welcome`, `otp`, `reset_password`) and runtime override via `TEMPLATES_DIR`.
- **Reliability**: Idempotency keys (`X-Idempotency-Key`), exponential backoff retry for transient errors (`429`, `5xx`, network timeouts), immediate fail-fast for permanent errors (`4xx`), and sync or async (`202 Accepted`) dispatch.

---

## Architecture

```
Other Apps (Go / Node / Mobile Backend)
   │
   ├── HTTP REST API (/api/v1/notifications/send, /batch)
   └── [Future] RabbitMQ / Kafka Consumer (broker.Consumer)
            │
            ▼
   service.Dispatcher
     ├── Validation & Idempotency Store
     ├── template.Engine (embedded + TEMPLATES_DIR)
     ├── Retry with Exponential Backoff (retryable vs permanent)
     └── channel.Registry
           ├── email ──► Cloudflare REST API | SMTP | Log
           ├── fcm   ──► (extension point: internal/provider/fcm)
           └── sms   ──► (extension point: internal/provider/sms)
```

---

## Quick Start

### 1. Run locally (dry-run log provider)

```bash
cp .env.example .env
make run
```

### 2. Run locally with Docker + Mailpit (real SMTP preview inbox)

```bash
make docker-up
# API:          http://localhost:8080
# Mailpit UI:   http://localhost:8025
```

### 3. Production with Cloudflare Email Service (Recommended: REST API)

1. In Cloudflare Dashboard: **Compute > Email Service > Email Sending > Onboard Domain** (provisions SPF/DKIM).
2. Create an API Token with **`Email Sending: Edit`** permission.
3. Configure environment variables:

```env
APP_ENV=production
API_KEYS=your-strong-service-api-key
EMAIL_PROVIDER=cloudflare
EMAIL_DEFAULT_FROM=no-reply@yourdomain.com
EMAIL_DEFAULT_FROM_NAME=Your App
CLOUDFLARE_ACCOUNT_ID=your-cloudflare-account-id
CLOUDFLARE_API_TOKEN=your-cloudflare-api-token
```

*(If you ever prefer Cloudflare SMTP instead, set `EMAIL_PROVIDER=smtp`, `SMTP_HOST=smtp.mx.cloudflare.net`, `SMTP_PORT=465`, `SMTP_TLS_MODE=implicit`, `SMTP_USERNAME=api_token`, `SMTP_PASSWORD=<your-cloudflare-api-token>`.)*

---

## API Endpoints

Full API Contract & OpenAPI 3.1 Spec:
- Markdown Contract: [`docs/api-contract.md`](docs/api-contract.md)
- OpenAPI 3.1 Spec: [`api/openapi.yaml`](api/openapi.yaml)

All `/api/v1/*` routes require `X-API-Key: <key>` or `Authorization: Bearer <key>` (when `API_KEYS` is configured).

| Method | Path | Description |
|---|---|---|
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe + registered channels |
| `POST` | `/api/v1/notifications/send` | Send single notification (sync `200` or async `202`) |
| `POST` | `/api/v1/notifications/batch` | Send up to 100 notifications |
| `GET` | `/api/v1/notifications` | List notification history (`?trace_id=&app_id=&channel=&status=&limit=&offset=`) |
| `GET` | `/api/v1/notifications/{id}` | Check delivery status |
| `GET` | `/api/v1/templates` | List available templates (`?app_id=&channel=`) |
| `POST` | `/api/v1/templates` | Create/upsert template (`multipart/form-data` file upload or `application/json`, up to 2 MiB) |
| `GET` | `/api/v1/templates/{id}` | Get stored template source by ID |
| `PUT` | `/api/v1/templates/{id}` | Update stored template by ID (increments version) |
| `DELETE` | `/api/v1/templates/{id}` | Delete stored template by ID |
| `POST` | `/api/v1/templates/preview` | Preview a saved template or inline draft without sending |
| `GET` | `/api/v1/channels` | List registered channels |
| `GET` | `/api/v1/audit-logs` | Query immutable audit logs (`?trace_id=&action=&actor_app_id=&resource_type=&resource_id=&outcome=&limit=&offset=`) |
| `POST` | `/api/v1/admin/api-keys` | Register a per-service API key bound to `app_id` (requires `ADMIN_API_KEYS`; returns plaintext key once) |
| `GET` | `/api/v1/admin/api-keys` | List registered service API keys (`?app_id=`) |
| `GET` | `/api/v1/admin/api-keys/{id}` | Get service API key metadata |
| `PUT` | `/api/v1/admin/api-keys/{id}` | Update service API key name/scopes/expiration |
| `POST` | `/api/v1/admin/api-keys/{id}/rotate` | Rotate key (creates new key and revokes old key) |
| `DELETE` | `/api/v1/admin/api-keys/{id}` | Revoke service API key immediately |

### Example: Send Template Email

```bash
curl -X POST http://localhost:8080/api/v1/notifications/send \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key-change-me" \
  -H "X-Idempotency-Key: welcome-user-42" \
  -H "X-App-ID: nutrifit-api" \
  -d '{
    "channel": "email",
    "recipient": { "email": "user@example.com", "name": "Danh" },
    "template": "welcome",
    "data": {
      "AppName": "NutriFit",
      "Name": "Danh",
      "ActionURL": "https://nutrifit.app/start"
    },
    "async": false
  }'
```

### Example: Preview Template

```bash
curl -X POST http://localhost:8080/api/v1/templates/preview \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-secret-key-change-me" \
  -d '{
    "channel": "email",
    "template": "otp",
    "data": { "AppName": "Pazlo", "Code": "123456", "ExpiresIn": "5 minutes" }
  }'
```

---

## Extending the Service

### Adding a New Template
Create a directory under `templates/<channel>/<template_name>/` (or inside your `TEMPLATES_DIR` for runtime overrides) with:
- `subject.tmpl`
- `body.html.tmpl`
- `body.txt.tmpl`

### Adding FCM or SMS
1. Implement `channel.Sender` in `internal/provider/fcm/` or `internal/provider/sms/`.
2. Register it in `cmd/server/main.go` via `registry.Register(...)`.
3. No changes required to `Dispatcher`, HTTP handlers, or broker consumers.

### Migrating to RabbitMQ or Kafka
- Implement `broker.Consumer` (and optionally `broker.Publisher`) in `internal/transport/broker/rabbitmq.go` or `kafka.go`.
- Use `broker.MarshalEnvelope` / `broker.UnmarshalEnvelope` and `broker.TopicForChannel(ch)` (`notifications.email`, `notifications.fcm`, `notifications.sms`).
- Wire `consumer.Start(ctx, dispatcher.Process)` in `cmd/server/main.go`.

---

## Development Commands

```bash
make test        # Run all tests
make test-race   # Run tests with race detector
make vet         # Run go vet
make build       # Build bin/notification-service
```
