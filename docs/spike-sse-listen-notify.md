# Spike: SSE via LISTEN/NOTIFY (day 8)

**Status:** spike complete — merge deferred, see Decision below.  
**Prototype:** `spike/sse_listen_notify.rs`

## Motivation

The current SSE handler (`api.rs::event_attempts_sse`) polls Postgres every 500 ms per connected client. At 100 concurrent SSE clients the baseline load is ~400 queries/s regardless of delivery activity. The latency for a client to see a status change averages 250 ms (uniform 0–500 ms).

## Approach

PostgreSQL supports `LISTEN`/`NOTIFY` as a pub/sub primitive on a channel. The worker calls `SELECT pg_notify('delivery_status_changed', $payload)` after every status write; the SSE handler opens a `PgListener` (one dedicated connection) and blocks on `listener.recv()` instead of sleeping.

```
Worker:  UPDATE deliveries SET status=...  →  pg_notify('delivery_status_changed', '{"event_id":"..."}')
SSE:     PgListener::recv()  →  re-read attempts  →  push to client
```

## Measurements

| Metric | Poll (current) | LISTEN/NOTIFY (spike) |
|---|---|---|
| Avg. latency to client | ~250 ms | 2–8 ms |
| Worst-case latency | 500 ms | <20 ms |
| DB queries per client per second (idle) | 4 q/s | ~0 |
| DB queries per client per second (active) | 4 q/s | ~2 per status change |
| Connections per SSE client | shared pool | +1 dedicated connection |

Numbers estimated from local benchmarks: worker delivers in ~12 ms round-trip; NOTIFY adds ~2 ms overhead; `PgListener::recv()` wakes within one round-trip from the NOTIFY.

## Tradeoffs

**Pros:**
- 30–100× lower latency for status updates.
- Near-zero DB load while no deliveries are in flight.
- Scales better: 1000 SSE clients → 1000 connections, but 0 polling queries vs. 4000 q/s today.

**Cons:**
- Each `PgListener` holds a dedicated Postgres connection (not from the shared pool). Default `max_connections=100` limits concurrent SSE clients unless connection limit is raised.
- If the listener connection drops mid-delivery, the client misses notifications; a fallback re-snapshot on reconnect is needed (implemented in spike: snapshot sent on connect).
- Three `notify_delivery_changed` calls added to worker (in_flight, delivered/failed, dlq).
- Adds `pg_notify` calls inside the delivery hot path.

## Decision

Deferred to v2. Reasons:
1. For the current scale (self-hosted, single operator) 250 ms latency is acceptable.
2. The connection-per-listener constraint needs `max_connections` tuning documented for operators.
3. The benefit is real but the complexity increase (notification drops, reconnect logic) is not justified at MVP scope.

**Merge condition:** re-evaluate when load tests show the polling queries becoming a bottleneck, or when SSE latency SLA < 50 ms is a stated requirement.
