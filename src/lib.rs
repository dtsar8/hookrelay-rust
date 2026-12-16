//! rusthook: self-hosted webhook delivery service.
//!
//! One binary: Axum HTTP API + Postgres-backed worker pool. See README.md.
//! Delivery worker and binary wiring follow in the next commit.

pub mod api;
pub mod config;
pub mod db;
pub mod domain;
pub mod error;
pub mod metrics;
pub mod security;
pub mod state;
