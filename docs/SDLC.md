# hookrelay-rust: spec adaptation and SDLC

This document translates the original spec into a working form — **inputs →
goal → logic → research/implementation stages → analysis of reference solutions →
verification after implementation (correction/replacement) → algorithm refinement** — and shows
how each SDLC stage is visible in the code and its comments. Execution level: Mid-level engineer:
independent architectural decisions, hypothesis verification by tests, and an honest list
of limitations instead of "works on my machine".

---

## 1. Inputs

### 1.1 Product requirements

| # | Feature | Priority |
|---|---------|----------|
| 1 | `POST /events` — accept an event (JSON) | MVP |
| 2 | `POST /endpoints` — register webhook URL + secret | MVP |
| 3 | Delivery worker: async dispatch (`reqwest`) | MVP |
| 4 | Retry, exponential backoff: 5s → 5min → 30min → 2h → 5h → 10h | MVP |
| 5 | DLQ after retry exhaustion: table, `GET /dlq`, `POST /dlq/:id/replay` | MVP |
| 6 | HMAC-SHA256 signature `X-Signature: v1=...`, `X-Timestamp` | MVP |
| 7 | Idempotency key — dedup by `event_id` | MVP |
| 8 | SSE `GET /events/:id/attempts` | v1.1 |
| 9 | Rate limiting per endpoint (per-URL) | v1.1 |
| 10 | Prometheus `/metrics` | v1.1 |
| 11 | Multi-tenant: API key → data isolation | v2 |
| 12 | gRPC API (streaming status) | v2 |

### 1.2 Non-functional constraints

- Stack is mandatory: `tokio` + `axum` + `sqlx` (Postgres) + `reqwest`, single binary.
- Delivery queue: Postgres only (`FOR UPDATE SKIP LOCKED`), no message broker.
- Deploy: one Dockerfile, `docker compose up` (app + Postgres).
- Code budget: ≤ 3000 lines of Rust (excluding tests), ≤ 200 lines of SQL.
- Tests: integration with real Postgres.

### 1.3 Environment constraints (actual input limitations)

- Working directory was empty at start; no existing repository.
- Rust toolchain not installed; root filesystem ~100% full (~150–277 MB free).
  Consequence accepted during implementation: toolchain, GCC and test Postgres
  placed in `/tmp` (tmpfs). This is an **environment** constraint, not a project one:
  the Dockerfile uses the standard `rust:1-bookworm` image; moving to a normal machine
  changes nothing in the code (see defect D6 in §6).

### 1.4 Open questions left to the implementor by the spec

Number of workers and backpressure; fixed vs. per-endpoint retry schedule;
whether to add jitter; replay semantics (new attempt vs. new event) and DLQ TTL;
auth (Bearer or none); SSRF protection; payload size limit; SSE and metrics format.
Closed by explicit decisions in §3.4 — that is the design work of the Design stage.

---

## 2. Goal and acceptance criteria

**Goal:** self-hosted webhook delivery service in a single Rust binary + Postgres,
launchable with one command, readable in one evening (~2k lines), that does not
lose events on receiver failure: delivers with retry, moves hopeless events to DLQ,
and provides replay.

| Acceptance criterion | Verification | Status |
|---|---|---|
| `docker compose up` starts app + Postgres | `docker compose config` valid; image built and smoke-verified | ⚠️ partial, see §9 |
| Scenario: endpoint → event → delivery with valid HMAC signature | integration test + smoke with `examples/receiver.py` | ✅ |
| Idempotency: duplicate key does not trigger a second delivery | integration test | ✅ |
| Retry exhausted → DLQ → replay → delivered | integration test (accelerated schedule) | ✅ |
| SSE delivers attempt frame and final done frame | smoke (curl -N) | ✅ |
| `/metrics` contains delivery counters | integration test + smoke | ✅ |
| `cargo test` green; clippy warning-free | local run | ✅ |
| Code budget: Rust ≤ 3000, SQL ≤ 200 | `wc -l`: 2137 (with unit tests), 85 | ✅ |

---

## 3. Design (concept)

### 3.1 Data model

```
events ──1──< deliveries >──1── endpoints     (fan-out: event × endpoint)
                    │
                    └──1──< attempts          (log of each HTTP attempt)
                    └──0..1─< dlq             (open entry: not yet replayed)
```

Key decision: a separate `delivery` entity with its own state machine sits between event and
attempt. Without it, retry/DLQ/rate-limit have to be bolted onto `event`, and fan-out to
multiple endpoints becomes messy.

### 3.2 Delivery state machine

```
pending → in_flight → delivered
                      ↘ failed → retry_scheduled → in_flight → …
                                            ↘ dlq → (replay) pending
               in_flight → cancelled   (endpoint disabled / DLQ purged)
```

Invariants: `dlq` is non-terminal only via replay; at most one *open* DLQ entry per delivery
(partial unique index `WHERE replayed_at IS NULL`); `attempt_count` is monotonically
increasing within the cycle and reset only by replay.

### 3.3 Delivery algorithm (one worker pass)

```
claim (SKIP LOCKED, due OR stale in_flight > 5 min)
  → endpoint active?       no → cancelled
  → SSRF check URL         no → failed(permanent) → DLQ
  → rate limit 60 s window no → retry_scheduled +1 s (attempt NOT consumed)
  → POST payload + HMAC(ts.body), headers X-Event-Id/X-Delivery-Id/X-Attempt
  → 2xx                    → delivered
  → retryable + budget left → retry_scheduled (delay from schedule × jitter)
  → retryable no budget OR permanent → dlq(reason)
```

Semantics: **at-least-once**. A crash between "receiver accepted" and "we recorded success"
causes a re-delivery. This is a deliberate choice (same as all comparable products):
the receiver deduplicates via the stable `X-Event-Id`.

### 3.4 Semantic decisions (closing the spec's open questions)

| Open question | Decision | Rationale |
|---|---|---|
| Schedule has 6 intervals = how many attempts? | 7 attempts (1 + 6 retries), ~17.6 h total | Intervals define transitions between attempts; 6 intervals ⇒ 7 attempts |
| Max attempts: 8 (Svix) or 5? | 7, follows from schedule | No separate constant on top of the schedule |
| Jitter? | ±20% around delay | Without jitter all workers hammer a downed receiver at the same time |
| Replay: new attempt or new event? | New attempt series on the same delivery, budget reset, history preserved | A new event would lose the link to the original attempt and audit trail |
| DLQ TTL / purge | No auto-TTL; explicit purge (entry deleted, delivery → cancelled) | MVP: operator decides; auto-delete silently loses data |
| Fan-out without `endpoint_ids`? | All active endpoints at send time | Expected webhook-service semantics; empty list = all |
| Retry on 4xx? | Permanent (except 408/429) → DLQ immediately | A `400` will not fix itself after 18 hours; that is a sender/config error |
| Auth in MVP? | Optional `API_KEY` (Bearer/X-Api-Key); without key API is open + warn in log | No key = convenient locally; with key = at least a boundary. Full multi-tenant = v2 |
| SSRF? | Yes: check on registration and each delivery; `ALLOW_PRIVATE_ENDPOINTS=1` local-only | Trivial protection against `169.254.169.254`; residual risk in §9 |
| SSE push mechanism? | Poll Postgres every 500 ms from the SSE handler | `LISTEN/NOTIFY` + trigger is extra complexity for MVP; polling is honestly documented |
| Rate limit where? | In-memory fixed window per endpoint, in the worker | Single process — acceptable; multi-process requires Redis or Postgres counters (v2) |

---

## 4. Research and implementation stages

The original plan in the spec was 3–4 weeks of evenings. Below: the same SDLC stages mapped
to the actual execution. The implementation went through all stages in a single session
via "wrote → verified → fixed" iterations, which does not change the structure of the stages.

| SDLC stage | Content | Artifacts | Spec plan |
|---|---|---|---|
| 1. Requirements | Spec adaptation: inputs (§1), acceptance criteria (§2), closing open questions (§3.4) | this document | week 1, start |
| 2. Research | Reference analysis (§5): what to borrow, what to reject for the "readable minimum" niche | §5, README | week 1 |
| 3. Design | Data model, state machine, algorithm §3.3, HMAC scheme, retry/DLQ policy, SSRF model | `migrations/`, `domain.rs`, `security.rs` | week 1 |
| 4. Implementation A | Scaffolding: config/state/error, endpoints+events API, worker without retry | `api.rs`, `worker.rs`, `db.rs` | week 1 |
| 5. Implementation B | Retry+jitter, DLQ+replay/purge, idempotency, HMAC | `worker.rs`, `db.rs`, `security.rs` | week 2 |
| 6. Implementation C | SSE, metrics, rate limit, Dockerfile/compose, integration test | `api.rs`, `metrics.rs`, `Dockerfile`, `tests/` | week 3 |
| 7. Verification | Unit → integration (real Postgres) → smoke E2E → clippy/fmt → release build | §6, Appendix A | weeks 3–4 |
| 8. Correction | Defects D1–D5: component fixes, local implementation replacements (§6) | commits, `[SDLC: Verification]` comments | week 4 |
| 9. Refinement / Release | Algorithm refinements (§7), README, staged git history (§8) | §7, README | week 4 |

---

## 5. Reference solution analysis

| Project | What to borrow | What to reject and why |
|---|---|---|
| **Svix** (Rust, MIT) | Signature scheme `v1=<hmac(ts.body)>` + `X-Timestamp` (familiar to users), generous retry window idea (Svix: 8 attempts/27h → ours: 7/~17.6h from spec schedule), stable event id for dedup | Scale: multi-tenancy, 11 SDKs, org/application hierarchy — 10k+ lines and months. Our niche is the opposite: single operator, single service |
| **Hook0** (Rust, SSPL) | DLQ as a first-class entity, not an error log | Two-phase backoff and SSPL license: we need a simple fixed schedule and MIT |
| **Spooled** (Rust, Apache 2.0) | "Queue in Postgres, no broker" approach | gRPC as the primary API: REST is simpler for MVP and curl diagnostics; gRPC = v2 (spec item 12) |
| **Convoy** (Go, ELv2) | Per-endpoint settings as a direction for growth | Configurable retry per endpoint in MVP: extra configuration surface. One schedule in process config is more readable and testable |
| **Hookdeck Outpost** (Go, Apache 2.0) | Feature inventory as a completeness checklist (retry, DLQ, dashboard) | Redis + MQ in the stack: spec goal is "single binary + Postgres", one-command deploy |

**Research conclusion:** the project niche is not "another Svix" but a readable minimum with
strong DLQ. Every spec feature was tested against "can we drop the complexity without losing
acceptance criterion §2?": that is how polling SSE emerged instead of NOTIFY, a fixed schedule
instead of per-endpoint config, and hand-rolled Prometheus text instead of a client library.

---

## 6. Post-implementation verification: correction or replacement

Method: each layer verified by actually running it, not by reading code —
unit (pure logic) → integration (real Postgres + mock receiver) →
smoke E2E (binary + curl + `examples/receiver.py`) → clippy/fmt → release.
Defects tracked via "symptom → hypothesis → minimum correction → regression check".
Honest summary: **the concept was not replaced** (architecture §3 held up under
verification); individual component implementations were replaced.

| ID | Where caught | Symptom | Cause | Correction / replacement | Regression |
|---|---|---|---|---|---|
| D1 | Integration | Delivery stuck `pending`, worker silent | Claim SQL: `RETURNING` referenced `e`/`ep` aliases not in `FROM` (`missing FROM-clause entry`) | **Component fixed** `db::claim_deliveries`: `FROM claimed c, events e, endpoints ep`, claimed pulls FK columns | Integration: pending → delivered |
| D2 | Test compilation | `Sse<ReceiverStream>` ≠ `Sse<KeepAliveStream<…>>` | axum 0.8: `.keep_alive()` changes the stream type | **SSE handler type fixed** (polling concept unchanged) | Smoke: attempt/done frames |
| D3 | Compilation | No method `port_or_known_port` | API drift in the `url` crate | Call replaced with `port_or_known_default` | Clippy/test green |
| D4 | Smoke E2E on start | `ALLOW_PRIVATE_ENDPOINTS=1` → `invalid value … not true or false`, process died | `bool::from_str` does not recognise `1` | **Parser replaced**: `config::env_bool` accepts 1/true/yes/on and 0/false/no/off — compatible with compose style | Smoke fully green |
| D5 | Clippy | `incompatible_msrv`: `is_unique_local` stable from 1.84, declared 1.82 | Declared MSRV below the std API actually used | `rust-version` bumped to 1.84 (honest MSRV rather than a polyfill) | Clippy clean |
| D6 | Environment verification | No `cc`; linking with `rust-lld` produces a segfaulting binary (missing `crtbegin.o`) | Environment without gcc, system disk full | **Build environment strategy replaced**: GCC built from out-of-repo packages (local toolchain). Project untouched: Dockerfile uses standard `rust` image | C and Rust hello, then full build |

---

## 7. Algorithm refinements

After the base implementation (stages 4–6) the delivery algorithm was refined based on
verification results and failure analysis. Each refinement is justified, not added "just in case":

| Refinement | Before → after | Rationale |
|---|---|---|
| Reclaim stale deliveries | `in_flight` forever → claim picks up `in_flight` older than 5 min | A worker crash mid-POST must not bury a delivery. 5 min ≫ request timeout (10 s) — no false reclaims under normal conditions |
| Bounded response reading | `resp.text()` in full → chunked up to 8 KiB, logged up to 1024 chars | A broken or hostile receiver must not OOM the worker with an infinite body |
| Redirect policy | reqwest default (≤10, any host) → ≤3 and stop on blocked host | Default is an SSRF hole; `Policy::none` breaks legitimate http→https redirects |
| Rate limit without consuming attempts | (absent) → at limit: delivery goes to `retry_scheduled` +1 s, `attempt_count` unchanged | Rate limit is not a delivery failure; the attempt budget should be spent on actual POSTs |
| DLQ entry uniqueness | Plain INSERT → `ON CONFLICT … WHERE replayed_at IS NULL DO NOTHING` + partial unique index | After replay a delivery can fail into DLQ again; the index guarantees "one open entry", without relying on code discipline |
| Metrics without dependencies | `prometheus` crate → hand-rolled text exposition (counters + histogram with buckets) | −1 heavy dependency, same format; visible exactly what is returned |

---

## 8. SDLC in comments and commits

Traceability "stage → artifact" is maintained by two mechanisms:

**Code comments** (mid-level rule: comment explains *why*, not *what*).
Tags placed only where the decision or verification result lives:

| Stage | Location in code |
|---|---|
| Design | `src/domain.rs` — retry/DLQ policy and closed spec questions; `src/security.rs` — SSRF model |
| Verification | `src/security.rs` — residual TOCTOU risk; `src/worker.rs` — at-least-once and reclaim; `src/db.rs::claim_deliveries` — defect D1 |
| Module map | `src/lib.rs` — crate-level SDLC map |

**Commits** (history reads as stages, each commit builds and carries its tests):
`a9cec76` idea → `627d903` skeleton → `003d63b` domain → `547926d` db/state/metrics →
`8d27275` api → `ea85d9b` worker+bin (smoke) → `1423302` integration tests →
`03ad937` deploy → final commit with this document. SDLC annotations in code comments
appeared together with the corresponding modules. Rule going forward: each feature in its
own commit, with stage and verification method in the message.

---

## 9. Risks, limitations, next steps

| Risk / limitation | Impact | Mitigation / plan |
|---|---|---|
| DNS-rebinding TOCTOU: resolve check ≠ reqwest's resolve | Theoretical SSRF bypass | Documented; strict protection = resolve with IP pinning (v2) or egress proxy |
| Endpoint secrets in plaintext in the DB | DB leak = forged signatures | Secrets not returned by API; encryption at-rest = deploy-level, not MVP |
| Rate limiter and metrics in-memory | With >1 process limits/counters are approximate | Documented "one binary per DB"; v2 = Redis or Postgres counters |
| SSE polling 500 ms | Status latency up to ~0.5 s, Postgres load | Acceptable for MVP; v2 = `LISTEN/NOTIFY` |
| `docker compose up` not run at audit time | Possible image surprises | Verified: compose config, Dockerfile stub layer, release build with same commands. First user run is the control point |

**Next per spec (v2):** multi-tenancy (`tenant_id` per API key, starting from schema migration), gRPC
streaming of delivery status over the same state transitions, Testcontainers in CI
instead of dependency on an external `DATABASE_URL`.

---

## Appendix A. Reproducing verification

```bash
# unit + integration (integration requires a real Postgres):
./scripts/test.sh                                   # will start Postgres in Docker
# or, with DATABASE_URL set, tests use it (tables are truncated)

# manual smoke E2E:
docker compose up --build
curl localhost:8080/health
curl -X POST localhost:8080/endpoints -H 'content-type: application/json' \
  -d '{"url":"https://example.com/hook","secret":"change-me-please-123"}'
curl -X POST localhost:8080/events -H 'content-type: application/json' \
  -d '{"type":"user.created","payload":{"id":42}}'
curl -N localhost:8080/events/<event-id>/attempts   # SSE: attempt → done
```

## Appendix B. Requirements → tests traceability

| Requirement (§1.1) | Unit | Integration | Smoke |
|---|---|---|---|
| 4 schedule/jitter | `domain::tests::{schedule_matches_spec,jitter_stays_in_bounds}` | indirect (accelerated schedule) | — |
| 5 DLQ/replay | `domain::tests::classification` | full cycle 500→DLQ→replay→delivered, double replay = 409 | wrong-secret → DLQ → replay → purge |
| 6 HMAC | `security::tests::hmac_test_vector` (vector cross-checked with Python) | incoming request signature matched | `receiver.py`: `signature_ok=True` |
| 7 idempotency | — | duplicate: same id, one delivery | — |
| 8 SSE | — | — | attempt + done frames |
| 9 rate limit | `state::tests::rate_limiter_enforces_window` | — | — |
| 10 metrics | `metrics::tests::render_prometheus_text` | per-endpoint counter present | `webhook_delivery_total{…}` |
| SSRF (from §1.4) | `security::tests::blocked_hosts` | loopback allowed only with flag | — |
