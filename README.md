# rusthook

> Self-hosted webhook delivery service. One Rust binary + Postgres. Retries, DLQ, HMAC signatures, real-time dashboard.

## Idea

Webhook receivers fail: they go down, return 500, or are slow. Naive fire-and-forget
delivery loses events silently. `rusthook` accepts an event once, then delivers it
to registered endpoints with retries and exponential backoff; whatever still fails
lands in a dead-letter queue (DLQ) from where an operator can replay it.

Existing solutions (Svix, Hook0, Spooled, Convoy) are solid but huge — 10k+ lines,
multi-tenancy, SDKs, extra infra. This project targets the opposite niche:
**one binary + Postgres, about 2–3k lines you can read in one sitting**, with DLQ
as a first-class feature. Stack: `tokio` + `axum` + `sqlx` (Postgres) + `reqwest`.

## Plan (incremental commits)

1. **Idea** (this commit) — concept and plan.
2. **Skeleton** — Cargo project, stub binary, dependencies pinned.
3. **Domain core** — delivery state machine, retry policy, HMAC, SSRF checks (unit-tested, no I/O).
4. **Persistence** — migrations, SQL layer, app state, metrics.
5. **API** — Axum endpoints: `/endpoints`, `/events`, `/dlq`, SSE, auth.
6. **Worker** — delivery loop wired into the binary; the service becomes runnable end-to-end.
7. **Integration tests** — real Postgres + mock receiver: signature, idempotency, DLQ cycle.
8. **Deploy** — Dockerfile + docker-compose.
9. **Docs polish** — full README and the SDLC walkthrough in `docs/`.

Each step compiles and carries its own tests; later steps never break earlier tests.
