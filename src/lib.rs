//! rusthook: self-hosted webhook delivery service.
//!
//! One binary: Axum HTTP API + Postgres-backed worker pool. See README.md
//! and docs/SDLC.md for the task adaptation and stage-by-stage rationale.
//!
//! SDLC map — where each stage lives in this codebase:
//! - Requirements / Design: `domain` (state machine, retry policy), `config`
//! - Design (security): `security` (HMAC scheme, SSRF model + residual risk)
//! - Implementation: `api`, `worker`, `db`, `state`, `metrics`
//! - Verification findings are annotated in place: at-least-once semantics
//!   (`worker`), stuck-`in_flight` reclaim (`db::claim_deliveries`).

pub mod api;
pub mod config;
pub mod db;
pub mod domain;
pub mod error;
pub mod metrics;
pub mod security;
pub mod state;
pub mod worker;
