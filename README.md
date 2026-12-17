# rusthook

[![CI](https://github.com/dtsar8/hookrelay-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/dtsar8/hookrelay-rust/actions/workflows/ci.yml)


**hookrelay — Rust implementation** (crate/binary name: `rusthook`, historical)

> Self-hosted webhook delivery service. One Rust binary + Postgres. Retries, DLQ, HMAC signatures, real-time delivery status (SSE).

Svix, but ~2,000 lines and you can read every line in one sitting.

A single binary (`tokio` + `axum` + `sqlx`) that accepts events over REST,
fans them out to registered webhook endpoints, delivers with retry and
exponential backoff, parks hopeless deliveries in a dead-letter queue (DLQ),
and reports progress in real time over SSE and Prometheus metrics.

## Features

| Feature | Status |
|---|---|
| `POST /events`, `POST /endpoints` REST API | ✅ MVP |
| Async delivery worker (`reqwest`), `FOR UPDATE SKIP LOCKED` claiming | ✅ MVP |
| Retry: 5s → 5m → 30m → 2h → 5h → 10h (±20% jitter), 7 tries total | ✅ MVP |
| DLQ: `GET /dlq`, `POST /dlq/:id/replay`, `DELETE /dlq/:id` (purge) | ✅ MVP |
| HMAC-SHA256 signature `X-Signature: v1=…`, `X-Timestamp` | ✅ MVP |
| Idempotency key dedup (body field or `Idempotency-Key` header) | ✅ MVP |
| SSE `GET /events/:id/attempts` — live attempt/status stream | ✅ v1.1 |
| Per-endpoint delivery rate limit (`rate_limit_per_min`) | ✅ v1.1 |
| Prometheus `GET /metrics` | ✅ v1.1 |
| Optional API-key auth (`API_KEY` env), SSRF protection | ✅ |
| Multi-tenant isolation, gRPC API | ❌ planned (v2) |

## Quickstart

```bash
docker compose up --build        # app on :8080, Postgres on 127.0.0.1:5433
```

Then create an endpoint and send an event (see [Walkthrough](#walkthrough)).

> **Docker quirks:**
> - SSRF bypass: `ALLOW_PRIVATE_ENDPOINTS=1` (same as Go/Python/Node).
> - To reach a receiver on the host from a container add `--add-host=host.docker.internal:host-gateway`
>   and register the endpoint as `http://host.docker.internal:<port>`.
> - First Docker build downloads and compiles all Cargo dependencies (~44 s); subsequent builds
>   reuse the cached dependency layer and compile only changed sources (~7 s).
>   The Dockerfile touches sources after `COPY` to prevent Cargo from reusing the dep-stub binary.
> - Idempotency key is read from the **`Idempotency-Key` header**.
> - See [impl-quirks.md](https://github.com/dtsar8/hookrelay/blob/main/docs/impl-quirks.md) for the full cross-impl reference.

### Demo receiver

```bash
ALLOW_PRIVATE_ENDPOINTS=1 docker compose --profile demo up --build
# receiver service listens on 127.0.0.1:9000 (WEBHOOK_SECRET env, default demo-secret-123456)
```

`ALLOW_PRIVATE_ENDPOINTS=1` is needed here because the receiver is on a
private network address — never set it when endpoints are untrusted.

## Walkthrough

```bash
# 1. Register a webhook endpoint. The secret is shown ONLY in this response.
curl -X POST localhost:8080/endpoints -H 'content-type: application/json' \
  -d '{"url":"https://example.com/hook","secret":"change-me-please-123"}'
# omit "secret" to have one generated for you

# 2. Send an event. Without endpoint_ids it fans out to ALL active endpoints.
curl -X POST localhost:8080/events -H 'content-type: application/json' \
  -d '{"type":"user.created","payload":{"id":42}}'

# …or target specific endpoints, idempotently:
curl -X POST localhost:8080/events -H 'content-type: application/json' \
  -H 'Idempotency-Key: evt-123' \
  -d '{"type":"user.created","payload":{"id":42},"endpoint_ids":["<endpoint-id>"]}'
# Repeating the same Idempotency-Key returns the original event (HTTP 200,
# header Idempotency-Replayed: true) and delivers nothing twice.

# 3. Watch delivery happen live (attempt events, then a final "done"):
curl -N localhost:8080/events/<event-id>/attempts

# 4. Inspect a delivery and its attempts:
curl localhost:8080/events/<event-id>

# 5. Dead-letter queue:
curl localhost:8080/dlq
curl -X POST localhost:8080/dlq/<dlq-id>/replay   # fresh attempt budget, history kept
curl -X DELETE localhost:8080/dlq/<dlq-id>        # purge: entry gone, delivery cancelled
```

If `API_KEY` is set on the server, add `-H "Authorization: Bearer $API_KEY"`
(or `-H "X-Api-Key: …"`) to every call except `/health` and `/metrics`.

## How delivery works

**Body** sent to your endpoint is the event `payload` JSON. Headers:

| Header | Meaning |
|---|---|
| `X-Signature` | `v1=<hex HMAC-SHA256(secret, "{timestamp}.{body}")>` |
| `X-Timestamp` | unix seconds used in the signature |
| `X-Event-Id` | event UUID — **stable across all retries; dedupe on this** |
| `X-Event-Type` | event `type` |
| `X-Delivery-Id` / `X-Attempt` | delivery UUID / 1-based attempt number |
| `X-Idempotency-Key` | present when the client supplied one |

Delivery is **at-least-once**: a crash after your server accepted the request
but before we recorded it can cause a redelivery. Dedupe on `X-Event-Id`.

Minimal verification (Python, stdlib only — full demo in
[`examples/receiver.py`](examples/receiver.py)):

```python
import hashlib, hmac
expected = "v1=" + hmac.new(secret.encode(),
    f"{ts}.".encode() + body_bytes, hashlib.sha256).hexdigest()
ok = hmac.compare_digest(sig_from_header, expected)
```

**Retry policy.** Transport errors, timeouts, `408`, `429` and `5xx` are
retryable with delays 5s → 5m → 30m → 2h → 5h → 10h (±20% jitter): 7 tries
over ~17.6 hours, then DLQ. Any other non-2xx (e.g. `400`, `401`, `404`) is
**permanent** and goes straight to DLQ — retrying a 400 for 18 hours helps
nobody. Redirects are followed up to 3 times, never to a private address.

**DLQ replay** resets the delivery to `pending` with a fresh attempt budget;
the full attempt history is kept and the old DLQ entry is marked replayed
(hidden from `GET /dlq` unless `?include_replayed=true`). Replaying an
already-replayed entry is a `409`. **Purge** deletes the entry and cancels
the delivery for good.

## Configuration

| Env | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgres://rusthook:rusthook@localhost:5432/rusthook` | Postgres connection |
| `BIND_ADDR` | `0.0.0.0:8080` | Listen address |
| `WORKERS` | `10` | Delivery worker tasks |
| `POLL_INTERVAL_MS` | `500` | Worker/SSE poll interval |
| `REQUEST_TIMEOUT_SECS` | `10` | Per-delivery HTTP timeout |
| `MAX_PAYLOAD_BYTES` | `262144` | Max event body (413 beyond) |
| `API_KEY` | _(unset = open API, warning logged)_ | Bearer key for write/admin endpoints |
| `ALLOW_PRIVATE_ENDPOINTS` | `false` | Disable SSRF checks (local dev only). Accepts `1/true/yes/on` |
| `RUST_LOG` | `info` | `tracing` filter |

## Security notes

- **SSRF:** endpoint URLs must be http/https without embedded credentials, and
  the host — literal or resolved — must not be loopback/private/link-local
  (incl. `169.254.169.254`). Checked at registration *and* on every delivery.
  Residual risk: DNS-rebinding TOCTOU between check and connect. Treat
  `ALLOW_PRIVATE_ENDPOINTS=1` as "trusted network only".
- **Secrets** are stored in plaintext (required to sign deliveries) but never
  returned by any GET. Protect the database accordingly.
- Without `API_KEY` anyone who can reach the port can register endpoints and
  make the server POST to them. Fine on localhost; set a key otherwise.

## API reference

| Method & path | Purpose |
|---|---|
| `GET /health` | liveness |
| `POST /endpoints` · `GET /endpoints` · `GET /endpoints/{id}` | manage webhooks (`secret` in POST response only) |
| `PATCH /endpoints/{id}` | `{active, url}` — enable/disable or move an endpoint |
| `DELETE /endpoints/{id}` | soft-delete (`active=false`; pending deliveries cancel) |
| `POST /events` · `GET /events` · `GET /events/{id}` | send/inspect events (detail includes deliveries + attempts) |
| `GET /events/{id}/attempts` | SSE stream: `attempt` events, final `done` with delivery summary |
| `GET /dlq?include_replayed=&limit=` | dead-letter entries, newest first |
| `POST /dlq/{id}/replay` | reset a DLQ delivery to `pending` |
| `DELETE /dlq/{id}` | purge a DLQ entry (cancels its delivery) |
| `GET /metrics` | Prometheus text: `webhook_delivery_total{endpoint_id,status}`, `webhook_delivery_duration_seconds_*` |

Errors are JSON: `{"error":{"code":"…","message":"…"}}` with
400/401/404/409/413/500 as appropriate.

## Development

Prerequisites: Rust ≥ 1.84 and Postgres 16+.

```bash
docker compose up db -d                       # Postgres on 127.0.0.1:5433
DATABASE_URL=postgres://rusthook:rusthook@localhost:5433/rusthook \
  cargo run                                    # migrations run automatically

./scripts/test.sh                              # unit + integration suite
# …or with your own database (tables are truncated by the integration test):
DATABASE_URL=postgres://… cargo test
```

Tests: unit tests for the state machine/retry schedule, jitter bounds, HMAC
(vectors checked against Python), SSRF host blocking, rate limiter and
metrics rendering; one end-to-end integration test (real Postgres from
Docker, in-process mock receiver) covering delivery, signature validity,
idempotency, retry exhaustion → DLQ → replay, and metrics.

## Project structure

```
src/
  main.rs      boot: config, tracing, migrate, workers, graceful shutdown
  api.rs       Axum router + handlers + auth middleware + SSE
  worker.rs    claim → sign → POST → classify → retry/DLQ
  db.rs        all SQL (runtime queries, no compile-time macros)
  domain.rs    pure logic: state machine, retry policy, classification
  security.rs  HMAC sign/verify, SSRF URL validation
  metrics.rs   hand-rolled Prometheus exposition
  state.rs     AppState, HTTP client policy, rate limiter
  config.rs    environment configuration
  error.rs     uniform JSON errors
migrations/    85 lines of SQL (endpoints/events/deliveries/attempts/dlq)
tests/         end-to-end flow against real Postgres + mock receiver
examples/      stdlib-only demo receiver with signature verification
docs/           SDLC: inputs, goals, decision analysis, verification, iteration [(details)](docs/SDLC.md)
```

~2,100 lines of Rust in `src/` including unit tests; 85 lines of SQL.

## Known limitations

- Docker image built and smoke-tested via `docker compose up --build` (delivery verified); note the Dockerfile touches sources after COPY so Cargo cannot reuse the dependency-stub binary.

- Single-process assumptions: the per-endpoint rate limiter and Prometheus
  counters are in-memory (reset on restart), so run exactly one binary per
  database or accept approximate limits/metrics.
- SSE is implemented by polling Postgres (0.5s), not `LISTEN/NOTIFY`.
- No multi-tenancy or gRPC yet (planned v2); no payload templating/filtering
  per endpoint — every targeted endpoint receives the same payload.

## License

MIT
