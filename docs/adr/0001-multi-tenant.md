# ADR 0001: Multi-Tenant Architecture

**Status:** Accepted  
**Date:** 2026-12-16  
**Context:** Research Spike (Day 9)

---

## 1. Context

The current architecture is **single-tenant**:
- One global `API_KEY` in `config.rs` (or open API with no key).
- Tables `endpoints`, `events`, `deliveries`, `attempts`, `dlq` have no `tenant_id` column.
- Rate limiter (`state.rs::RateLimiter`) and metrics hold per-`endpoint_id` counters — shared across the entire process.
- DLQ is global; `claim_deliveries` picks up deliveries without considering a tenant.

This works for a single operator but blocks production use by multiple teams/clients.

---

## 2. Proposed schema changes

| Change | Details |
|---|---|
| `tenants` | `id UUID PK, api_key_hash TEXT NOT NULL, created_at TIMESTAMPTZ DEFAULT now()` |
| `endpoints` | `ADD COLUMN tenant_id UUID REFERENCES tenants(id)` (nullable) |
| `events` | `ADD COLUMN tenant_id UUID REFERENCES tenants(id)` (nullable) |
| Migration | `UPDATE … SET tenant_id = '00000000-0000-0000-0000-000000000000' WHERE tenant_id IS NULL` — "default tenant" for backwards compatibility |
| Indexes | `(tenant_id, status)` on `deliveries` replacing current `deliveries_due_idx`; same on `dlq` |
| API key | Stored as `argon2id` hash in `tenants.api_key_hash`; middleware looks up tenant by hash and places `tenant_id` in request extensions |

---

## 3. Query propagation

| Function / endpoint | SQL change |
|---|---|
| `claim_deliveries` | `WHERE (tenant_id = $1 OR tenant_id IS NOT DISTINCT FROM $1) AND …` + `tenant_id` in `RETURNING` |
| `list_endpoints` | `WHERE tenant_id = $1` |
| `list_events` | `WHERE tenant_id = $1` |
| `list_dlq` | `WHERE tenant_id = $1` (join via `deliveries`/`endpoints`) |
| `create_event_with_deliveries` | `tenant_id` taken from request context; ownership of `endpoint_ids` validated |

All reads receive an implicit `tenant_id` filter; all writes stamp it from the authorised context.

---

## 4. In-memory state isolation

| Component | Current | Required |
|---|---|---|
| `RateLimiter::hits` | `HashMap<EndpointId, VecDeque<Instant>>` | `HashMap<TenantId, HashMap<EndpointId, …>>` or composite key `(tenant_id, endpoint_id)` |
| `Metrics` | counters by `endpoint_id` | `tenant` label on all metrics; per-tenant aggregation in PromQL |
| Worker pool | shared | unchanged — isolation is at SQL + in-memory key level |

---

## 5. Effort estimate across 6 implementations

| Language / stack | Estimate (h) | Rationale |
|---|---|---|
| **Rust (axum/sqlx)** | 16 | Clear model: migration + middleware + query filters + RateLimiter key change; types guarantee no leaks |
| **Go (stdlib net/http + pgx)** | 18 | No routing framework or ORM — `tenant_id` filter added manually in every SQL call; no algebraic types require more manual checks in handlers |
| **Python (stdlib http.server + psycopg3)** | 22 | Same manual-filter approach; dynamic typing increases the number of isolation tests needed |
| **Node (stdlib node:http + pg)** | 20 | No framework — `tenant_id` context threaded manually through async call chains (no middleware hooks as in Express/Fastify) |
| **Java (Javalin + plain JDBC/HikariCP)** | 28 | No ORM — filter manual in every SQL; auth via `ThreadLocal` / Javalin request attribute |
| **PHP (custom, no framework, PDO)** | 32 | No Laravel/Eloquent — manual filter in every query; main complexity: in-memory rate-limiter does not survive across php-fpm workers, requiring an external store (Redis/Postgres) — an architectural shift |

*The gap between Rust (16 h) and PHP/Java (28–32 h) is not caused by frameworks (none of the 6 implementations use an ORM or a web framework with auto-filtering — all write SQL manually), but by execution model: PHP (php-fpm, process pool) and Java (thread-per-request) are poorly suited for in-memory rate-limiter/metrics without an external store, while Rust/Go/Node run a single long-lived process.*

---

## 6. Decision

**Accepted.** Multi-tenancy via `tenant_id` + per-tenant API keys is the least-invasive path, preserving backwards compatibility and leaving the delivery domain logic unchanged.

---

## 7. Out of scope for this spike

- No code changes, migrations, or tests.
- No git commits.
- This ADR is the sole artifact — input for v2 planning.
