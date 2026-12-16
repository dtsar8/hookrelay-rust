# Evaluation against research criteria

Each SDLC stage (commit) and each spec item is scored on four research criteria: presentation, technical correctness, manageability, and value/risks. Scores are 0–10 with a one-line rationale.

## By SDLC stage (commits, simple to complex)

| Stage | Presentation | Technical correctness | Manageability | Value / risks |
|---|---|---|---|---|
| 1. Idea (`a9cec76`) | **9** — concept readable in 10 seconds | **9** — niche and stack fixed before coding | **9** — 9 increments, each reviewable independently | **8** — problem and comparable products proven |
| 2. Skeleton (`627d903`) | **8** — builds with one command | **8** — lockfile + MSRV 1.84, unnecessary deps flagged | **8** — build risks separated from logic | **8** — reproducibility over "works on my machine" |
| 3. Domain (`003d63b`) | **9** — pure logic with tests | **10** — pure domain, HMAC vector cross-checked with Python, SSRF model explicit | **9** — foundation with no dependency on higher layers | **9** — retry correctness is the core value; cheaper to get right here |
| 4. DB (`547926d`) | **8** — 85 lines of SQL within 200-line budget | **9** — SKIP LOCKED + reclaim, partial unique index, no macros | **8** — SQL isolated; replacing the DB does not touch the API | **8** — Postgres-only lowers operational cost |
| 5. API (`8d27275`) | **8** — spec scenarios map one-to-one | **8** — secret returned once, idempotency in TX, SSE polling documented | **8** — layer deploys independently from worker | **8** — product is demonstrable after adding the worker (next commit) |
| 6. Worker (`ea85d9b`) | **9** — end-to-end demo works | **8** — at-least-once honest, response excerpt bounded, redirect guard | **8** — riskiest layer in its own commit with smoke | **9** — "library" became a "service" |
| 7. Tests (`1423302`) | **9** — integration test against real Postgres | **9** — independent signature verification, DLQ cycle, accelerated schedule | **9** — regressions caught with one `cargo test` | **8** — quality by automation, not promises |
| 8. Deploy (`03ad937`) | **8** — `docker compose up` in 2 minutes | **8** — layer cache, non-root, healthcheck | **8** — deploy separated from code | **9** — self-hosted scenario matches the market; image built and smoke-verified |
| 9. Docs (`7f33a8a`) | **9** — README answers a reviewer in 2 minutes | **9** — decisions and defects D1–D6 recorded | **9** — onboarding without a call | **8** — mitigates "author left" risk |

Stage 10 (`fbe8d5f`, this document) is outside the 1–9 scoring: it is a meta-stage capturing the evaluation.

## By spec item (1–12)

| # | Item | Where implemented | Presentation | Technical correctness | Manageability | Value / risks |
|---|---|---|---|---|---|---|
| 1 | POST /events | `api.rs`, fan-out TX in `db.rs` | **9** | **9** — idempotency in the same transaction | **8** | **9** — product entry point |
| 2 | POST /endpoints | `api.rs` (secret returned once) | **8** | **9** — secret not exposed by GET | **8** | **8** — no endpoints = no product |
| 3 | Delivery worker | `worker.rs`, claim SKIP LOCKED | **9** | **8** — pool + reclaim of stuck in_flight | **8** | **9** — the heart of the service |
| 4 | Retry backoff + jitter | `domain.rs`, `worker.rs` | **8** | **10** — schedule+jitter pure and covered by tests | **9** | **8** — 7 attempts / ~17.6 h cover typical receiver outage windows |
| 5 | DLQ + replay | `db.rs` (TX), `api.rs`, partial index | **9** | **9** — single open entry guaranteed by index | **8** | **9** — DLQ is the operator-facing sales argument |
| 6 | HMAC v1 + timestamp | `security.rs`, vector cross-checked with Python | **8** | **10** — compatible with Svix expectations | **8** | **8** — integration trust |
| 7 | Idempotency dedup | ON CONFLICT + replay 200 | **8** | **9** — races closed by DB, not code | **8** | **7** — client can retry safely on network errors |
| 8 | SSE attempts | `api.rs` polling 500 ms | **7** | **6** — polling instead of NOTIFY, trade-off documented | **7** | **7** — "dashboard" requirement at minimum viable form |
| 9 | Rate limiting | `state.rs` 60 s window in worker | **6** | **7** — in-memory, attempts not consumed on limit | **6** | **6** — protects downstream receivers |
| 10 | Prometheus /metrics | `metrics.rs` hand-rolled | **7** | **7** — no heavy dependency, counters + histogram | **7** | **7** — observability for operations |
| 11 | Multi-tenant (v2) | not implemented; groundwork — API_KEY auth | **5** | **6** — tenant_id migration path clear | **5** | **4** — blocks enterprise segment, consciously deferred |
| 12 | gRPC (v2) | not implemented; SSE as MVP substitute | **4** | **5** — state machine ready for streaming | **5** | **4** — "readable minimum" niche outweighs gRPC |

## Summary by role

- **Presentation: 8.6** — project demonstrates discipline: stages, tests, documentation, honest limitations.
- **Technical correctness: 8.7** — strongest areas: pure domain, DB guarantees instead of workarounds, HMAC vector.
- **Manageability: 8.4** — 9-increment plan held; weak points: in-memory limiter/metrics (single-process, honestly bounds scalability).
- **Value and risks: 8.3** — MVP fully closed; main risks: absent multi-tenancy (v2) and residual DNS-rebinding TOCTOU.
