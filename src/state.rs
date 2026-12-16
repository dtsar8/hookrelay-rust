//! Shared application state handed to Axum handlers and workers.

use crate::config::Config;
use crate::metrics::Metrics;
use crate::security::host_is_blocked;
use reqwest::redirect::Policy;
use sqlx::PgPool;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Per-endpoint delivery rate limiter (fixed window, in-memory).
/// Single-binary deployment makes in-memory state acceptable; a multi-process
/// deployment would move this into Postgres/Redis.
#[derive(Debug, Default)]
pub struct RateLimiter {
    hits: StdMutex<HashMap<Uuid, VecDeque<Instant>>>,
}

impl RateLimiter {
    /// Returns true and records the try if under `per_min` in the last 60s.
    pub fn try_acquire(&self, endpoint_id: Uuid, per_min: i32) -> bool {
        if per_min <= 0 {
            return true;
        }
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(60);
        let mut g = self.hits.lock().unwrap();
        let q = g.entry(endpoint_id).or_default();
        while q.front().is_some_and(|t| *t < cutoff) {
            q.pop_front();
        }
        if (q.len() as i32) < per_min {
            q.push_back(now);
            true
        } else {
            false
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub config: Config,
    pub http: reqwest::Client,
    pub metrics: Arc<Metrics>,
    pub limiter: Arc<RateLimiter>,
}

impl AppState {
    pub fn new(db: PgPool, config: Config) -> Self {
        let timeout = config.request_timeout;
        let allow_private = config.allow_private_endpoints;
        // Redirects are followed (<=3) but never to a blocked literal host.
        // Redirecting to a *hostname* that resolves private is the residual
        // DNS-rebinding risk documented in the README.
        let policy = Policy::custom(move |attempt| {
            if attempt.previous().len() >= 3 {
                return attempt.stop();
            }
            let url = attempt.url();
            match url.host_str() {
                Some(host) if !allow_private && host_is_blocked(host) => attempt.stop(),
                _ => attempt.follow(),
            }
        });
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(policy)
            .user_agent(concat!("rusthook/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("reqwest client");
        Self {
            db,
            config,
            http,
            metrics: Arc::new(Metrics::new()),
            limiter: Arc::new(RateLimiter::default()),
        }
    }

    pub async fn connect_pool() -> anyhow::Result<PgPool> {
        let cfg = Config::from_env()?;
        Self::pool_for(&cfg.database_url).await
    }

    pub async fn pool_for(database_url: &str) -> anyhow::Result<PgPool> {
        // Compose may start the app before Postgres accepts connections.
        let mut last_err = None;
        for attempt in 1..=30 {
            match sqlx::postgres::PgPoolOptions::new()
                .max_connections(20)
                .connect(database_url)
                .await
            {
                Ok(pool) => return Ok(pool),
                Err(e) => {
                    tracing::warn!(attempt, error = %e, "database not ready");
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
            }
        }
        Err(anyhow::anyhow!(
            "cannot connect to database after retries: {:?}",
            last_err
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limiter_enforces_window() {
        let l = RateLimiter::default();
        let ep = Uuid::new_v4();
        assert!(l.try_acquire(ep, 2));
        assert!(l.try_acquire(ep, 2));
        assert!(!l.try_acquire(ep, 2));
        // other endpoints unaffected; 0 means unlimited
        assert!(l.try_acquire(Uuid::new_v4(), 1));
        assert!(l.try_acquire(ep, 0));
    }
}
