# ADR-0002: gRPC Streaming for Delivery Status

**Status:** Deferred — postponed to v2  
**Date:** 2026-12-16  
**Context:** Roadmap spike (Day 10)  
**Related:** spec item 12 ("gRPC API (streaming status) | v2"), SDLC §9.247

---

## 1. Context

Delivery status is currently streamed to clients over SSE: `GET /events/:id/attempts`
(Rust `src/api.rs`, handler `event_attempts_sse`; Go `api.go`, `eventAttemptsSSE`).
The response uses `Content-Type: text/event-stream`, `Cache-Control: no-cache`,
and a keep-alive `ping` frame every 15 s. An `event: attempt` frame is sent when
a new attempt appears; a final `event: done` frame is sent when all deliveries
reach a terminal state (`delivered` / `dlq` / `cancelled`, see `domain::status`).

Current limitation: status updates are obtained by polling Postgres — the handler
runs `attempts_for_event` + `deliveries_for_event` every `poll_interval` (spec/SDLC:
500 ms; hard floor in code: 50 ms). This introduces up to ~0.5 s latency and unnecessary
DB load when many SSE connections are open (SDLC §9.243).
gRPC is listed in the spec as item 12 (v2), but the transport contract is not yet finalised,
and SSE already satisfies acceptance criterion §2 of the SDLC.

## 2. Proposed solution: one streaming RPC

Add one gRPC service on top of the existing state machine (`domain.rs`):

```proto
syntax = "proto3";

package hookrelay.delivery.v1;

import "google/protobuf/timestamp.proto";

service DeliveryWatch {
  rpc WatchDeliveryAttempts(WatchRequest) returns (stream AttemptEvent);
}

message WatchRequest {
  string event_id = 1;      // UUID of the event to watch
  string delivery_id = 2;   // optional: single delivery instead of all
}

enum DeliveryStatus {
  DELIVERY_STATUS_UNSPECIFIED = 0;
  PENDING = 1;
  IN_FLIGHT = 2;
  RETRY_SCHEDULED = 3;
  DELIVERED = 4;
  DLQ = 5;
  CANCELLED = 6;
}

message AttemptEvent {
  string delivery_id = 1;
  int32 attempt_number = 2;
  DeliveryStatus status = 3;
  int32 response_code = 4;
  int32 latency_ms = 5;
  google.protobuf.Timestamp attempted_at = 6;
}
```

`DeliveryStatus` mirrors constants in `src/domain.rs`. `AttemptEvent` fields repeat
`AttemptResponse` from `api.rs` (without `response_excerpt`/`error` for compact frames).
Stream end: a frame with the terminal status of all deliveries, mirroring the SSE `done` event.

## 3. Implementation options

| Criterion | (a) Same polling, different transport | (b) Postgres LISTEN/NOTIFY |
|---|---|---|
| What changes | Thin tonic/grpc-go adapter over existing polling loop; SSE handler untouched | Trigger on `attempts`/`deliveries` + NOTIFY; service holds a PG connection per channel |
| Status latency | up to ~0.5 s (poll interval) | near-instant on transaction commit |
| DB load | O(open streams × 2 Hz) | O(changes) — zero at idle |
| Complexity | low — mechanically duplicate SSE logic under gRPC | medium — triggers, channels, reconnect, deduplication |
| Risks | two transports with identical logic; polling remains | TOCTOU between NOTIFY and read; LISTEN support in connection pool |

Option (a) is a fast prototype; option (b) is a separate improvement if 0.5 s latency proves problematic in production.

## 4. Effort estimate

| Language / library | Option (a) polling | Option (b) LISTEN/NOTIFY |
|---|---|---|
| Rust (tonic) | 16–24 h | 32–40 h |
| Go (grpc-go) | 12–20 h | 24–32 h |
| Other 4 implementations | not estimated in this spike | not estimated in this spike |

Rust estimate includes: adding `tonic` + `tonic-build`, proto code generation, adapter over the existing polling logic, server integration (separate port or merged), basic unit tests. Go estimate: `google.golang.org/grpc`, `protoc-gen-go-grpc`, adapter over `api.go`, service registration. Estimates exclude DB changes for LISTEN/NOTIFY (option b) and do not cover the other 4 language implementations.

## 5. Decision

**Deferred.** SSE is working, satisfies acceptance criterion §2 of the SDLC, and does not block the release; gRPC is planned for v2 (spec item 12). Adding a second transport API is not justified in this spike.

## 6. Out of scope for this spike

- gRPC implementation in Rust (tonic) or Go (grpc-go) — only rationale and estimates.
- Migrations, LISTEN/NOTIFY triggers, any Postgres schema changes.
- Client SDKs, client code generation, final `.proto` contract.
- Changes to existing SSE handlers (`api.rs`, `api.go`) — left as-is.
- Estimates and implementation for the other 4 language implementations.

---

Decision recorded as Deferred; revisited at v2 planning.
