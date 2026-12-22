# Notification Service Implementation Plan

## Goal
Build a centralized, extensible Go microservice (`notification-service`) that other applications can call to send notifications across channels (`email` first, extensible to `fcm`, `sms`, etc.), with template rendering, Cloudflare Email Service integration, and a transport-agnostic dispatcher ready to migrate from HTTP to RabbitMQ or Kafka.

## Architectural Decisions

### 1. Cloudflare Email: REST API vs SMTP
- **Primary (Recommended): Cloudflare Email Service REST API** (`POST /accounts/{account_id}/email/sending/send` with `Authorization: Bearer <API_TOKEN>`).
  - HTTP/2 connection pooling, structured JSON error/response parsing, clear retryable (429/5xx) vs permanent (4xx) error classification, no port 465/587 egress blocking.
- **Secondary / Fallback: SMTP** (`smtp.mx.cloudflare.net:465` implicit TLS with username `api_token` and password `<API_TOKEN>`). Also supports `none` TLS mode for local Mailpit testing.
- **Dev / Dry-run: Log provider** for zero-credential local development.

### 2. Future Message Broker: RabbitMQ vs Kafka
- **Recommended default for notification delivery: RabbitMQ** (topic exchange per channel e.g. `notifications.email`, `notifications.fcm`, per-message TTL delayed retry queues, Dead Letter Exchange).
- **When to choose Kafka instead**: If upstream services already publish domain events (`user.registered`, `order.paid`) to Kafka and `notification-service` acts as a consumer group subscribing to business events.
- **Design**: Core `Dispatcher` is 100% transport-agnostic. Both HTTP handlers and `broker.Consumer` decode into the same `domain.Notification` command.

## Phases & Branching Strategy

| Phase | Branch | Scope | Status |
|---|---|---|---|
| Phase 1 | `chore/project-bootstrap` | Repo init, Go module, config, logger, Dockerfile, docker-compose (Mailpit), Makefile, plan | Done |
| Phase 2 | `feat/domain-and-template-engine` | Domain models, retryable error taxonomy, channel `Sender` registry, `html/template` + `text/template` engine with embedded & filesystem templates | Done |
| Phase 3 | `feat/email-providers` | Cloudflare REST API provider, SMTP provider (implicit TLS/STARTTLS/plain), Log provider, FCM & SMS extension stubs, unit tests | Done |
| Phase 4 | `feat/dispatcher-and-broker-abstraction` | Core `Dispatcher` (validation, template render, idempotency, exponential backoff retry, status tracking) + `broker` interfaces + in-memory async worker pool | Done |
| Phase 5 | `feat/http-api-and-server` | HTTP REST API (`net/http` Go 1.25), API key auth, request ID & logging middleware, health/ready probes, `cmd/server` entrypoint, integration tests, README | Done |
| Fix | `fix/cloudflare-email-payload` | Fix Cloudflare Email API `from` object payload format (`{address, name}`) and `CLOUDFLARE_ACCOUNT_ID` validation | Done |
| Phase 6 | `feat/postgres-persistence` | PostgreSQL store (`pgx/v5`), embedded auto-migrations (`notifications`, `notification_attempts`), durable idempotency, history listing API | Done |
| Phase 7 | `feat/redis-queue-broker` | Redis Streams broker (`go-redis/v9`) with consumer groups, `XAUTOCLAIM`, DLQ stream, and full Docker Compose stack (Postgres + Redis + Mailpit) | Done |

## Acceptance Criteria
- `go test -race ./...` passes across all packages.
- `go vet ./...` and `go build ./cmd/server` succeed cleanly.
- Each phase is developed on a dedicated branch and merged into `main` with clear conventional commits.
- Service runs out of the box locally (`EMAIL_PROVIDER=log` or `docker compose up` with Mailpit) and switches to Cloudflare Email API via environment variables alone.
