//! Runtime configuration, all from environment variables.
//!
//! The retry schedule lives here (not hard-coded in the worker) so tests can
//! substitute millisecond delays instead of waiting hours.

use anyhow::{Context, Result};
use std::time::Duration;

/// Backoff between attempts: 5s -> 5m -> 30m -> 2h -> 5h -> 10h.
/// With the initial attempt that is 7 tries over ~18.5 hours, then DLQ.
pub const DEFAULT_RETRY_DELAYS: [u64; 6] = [5, 300, 1800, 7200, 18000, 36000];

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub bind_addr: String,
    pub workers: usize,
    pub poll_interval: Duration,
    pub request_timeout: Duration,
    pub allow_private_endpoints: bool,
    /// If set, write/admin endpoints require `Authorization: Bearer <key>`.
    /// If unset the API is open — fine for localhost, not for the internet.
    pub api_key: Option<String>,
    pub max_payload_bytes: usize,
    pub retry_delays: Vec<Duration>,
}

impl Config {
    pub fn default_retry_delays() -> Vec<Duration> {
        DEFAULT_RETRY_DELAYS
            .iter()
            .map(|s| Duration::from_secs(*s))
            .collect()
    }

    /// Total tries before DLQ: initial attempt + one retry per delay.
    pub fn max_attempts(&self) -> i32 {
        self.retry_delays.len() as i32 + 1
    }

    pub fn from_env() -> Result<Self> {
        Ok(Self {
            database_url: env_string(
                "DATABASE_URL",
                "postgres://rusthook:rusthook@localhost:5432/rusthook",
            ),
            bind_addr: env_string("BIND_ADDR", "0.0.0.0:8080"),
            workers: env_parse("WORKERS", 10usize)?,
            poll_interval: Duration::from_millis(env_parse("POLL_INTERVAL_MS", 500u64)?),
            request_timeout: Duration::from_secs(env_parse("REQUEST_TIMEOUT_SECS", 10u64)?),
            allow_private_endpoints: env_bool("ALLOW_PRIVATE_ENDPOINTS")?,
            api_key: std::env::var("API_KEY").ok().filter(|s| !s.is_empty()),
            max_payload_bytes: env_parse("MAX_PAYLOAD_BYTES", 262_144usize)?,
            retry_delays: Self::default_retry_delays(),
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            database_url: "postgres://rusthook:rusthook@localhost:5432/rusthook".to_string(),
            bind_addr: "127.0.0.1:8080".to_string(),
            workers: 10,
            poll_interval: Duration::from_millis(500),
            request_timeout: Duration::from_secs(10),
            allow_private_endpoints: false,
            api_key: None,
            max_payload_bytes: 262_144,
            retry_delays: Self::default_retry_delays(),
        }
    }
}

fn env_string(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn env_parse<T>(key: &str, default: T) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(key) {
        Ok(v) => v
            .parse::<T>()
            .with_context(|| format!("invalid value for {key}: {v:?}")),
        Err(_) => Ok(default),
    }
}

/// Accept 1/true/yes/on and 0/false/no/off (docker-compose style), not just true/false.
fn env_bool(key: &str) -> Result<bool> {
    match std::env::var(key) {
        Err(_) => Ok(false),
        Ok(v) => match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" | "" => Ok(false),
            other => anyhow::bail!("invalid boolean for {key}: {other:?} (use true/false or 1/0)"),
        },
    }
}
