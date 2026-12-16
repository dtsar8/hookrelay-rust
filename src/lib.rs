//! rusthook: self-hosted webhook delivery service.
//!
//! One binary: Axum HTTP API + Postgres-backed worker pool. See README.md.
//! Modules arrive incrementally; persistence/api/worker follow in later commits.

pub mod config;
pub mod domain;
pub mod security;
