//! Delivery workers: poll Postgres for due deliveries, POST them with an
//! HMAC signature, record the attempt, then retry / DLQ per policy.
//!
//! Delivery is at-least-once: a crash between "receiver got it" and "we
//! recorded success" leads to a redelivery. Receivers must dedupe on
//! `X-Event-Id` (stable across retries) — see README.
//!
//! [SDLC: Verification -> Correction] Deliveries stuck `in_flight` after a
//! crash are reclaimed by the claim query (see `db::claim_deliveries`).

use crate::db::{self, AttemptOutcome, ClaimedDelivery};
use crate::domain::{is_retryable_status, is_success, jittered, random_jitter_factor, retry_delay};
use crate::security::{sign, validate_endpoint_url};
use crate::state::AppState;
use chrono::Utc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

pub async fn run_worker(state: AppState, worker_id: usize) {
    loop {
        match db::claim_deliveries(&state.db, 1).await {
            Ok(batch) => {
                if batch.is_empty() {
                    tokio::time::sleep(state.config.poll_interval).await;
                    continue;
                }
                for delivery in batch {
                    process(&state, delivery).await;
                }
            }
            Err(e) => {
                error!(worker_id, error = %e, "claim failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn process(state: &AppState, d: ClaimedDelivery) {
    let attempt_number = d.attempt_count + 1;
    let started = Instant::now();

    if !d.endpoint_active {
        info!(delivery_id = %d.id, "endpoint disabled, cancelling delivery");
        let _ = db::cancel_delivery(&state.db, d.id, "endpoint disabled").await;
        return;
    }

    // SSRF re-check at delivery time (DNS may have changed since registration).
    if let Err(e) =
        validate_endpoint_url(&d.endpoint_url, state.config.allow_private_endpoints).await
    {
        fail(
            state,
            &d,
            attempt_number,
            None,
            None,
            e.clone(),
            started,
            false,
        )
        .await;
        return;
    }

    if let Some(per_min) = d.rate_limit_per_min {
        if !state.limiter.try_acquire(d.endpoint_id, per_min) {
            let when = Utc::now() + chrono::Duration::seconds(1);
            let _ = db::reschedule(&state.db, d.id, when).await;
            return;
        }
    }

    let body = match serde_json::to_vec(&d.payload) {
        Ok(b) => b,
        Err(e) => {
            fail(
                state,
                &d,
                attempt_number,
                None,
                None,
                format!("payload serialize: {e}"),
                started,
                false,
            )
            .await;
            return;
        }
    };
    let timestamp = Utc::now().timestamp().to_string();
    let signature = format!("v1={}", sign(&d.endpoint_secret, &timestamp, &body));

    let mut req = state
        .http
        .post(&d.endpoint_url)
        .header("content-type", "application/json")
        .header("x-signature", &signature)
        .header("x-timestamp", &timestamp)
        .header("x-event-id", d.event_id.to_string())
        .header("x-event-type", &d.event_type)
        .header("x-delivery-id", d.id.to_string())
        .header("x-attempt", attempt_number.to_string())
        .body(body);
    if let Some(key) = &d.idempotency_key {
        req = req.header("x-idempotency-key", key);
    }

    match req.send().await {
        Ok(resp) => {
            let code = resp.status().as_u16();
            let excerpt = read_excerpt(resp).await;
            let outcome = AttemptOutcome {
                delivery_id: d.id,
                event_id: d.event_id,
                endpoint_id: d.endpoint_id,
                attempt_number,
                response_code: Some(code as i32),
                response_excerpt: excerpt.clone(),
                error: if is_success(code) {
                    None
                } else {
                    Some(format!("HTTP {code}"))
                },
                latency_ms: elapsed_ms(started),
            };
            state.metrics.observe_duration(started.elapsed());
            if is_success(code) {
                state.metrics.inc(&d.endpoint_id.to_string(), "delivered");
                if let Err(e) = db::record_success(&state.db, &outcome).await {
                    error!(error = %e, delivery_id = %d.id, "record_success failed (will redeliver)");
                } else {
                    info!(delivery_id = %d.id, attempt = attempt_number, code, "delivered");
                }
            } else {
                let retryable = is_retryable_status(code);
                fail_outcome(state, &d, outcome, retryable).await;
            }
        }
        Err(e) => {
            // Transport errors (DNS, connect, timeout) are retryable.
            let msg = format!("transport error: {e}");
            fail(state, &d, attempt_number, None, None, msg, started, true).await;
        }
    }
}

/// Read at most ~8KiB of the response body for the audit excerpt; a hostile
/// or broken receiver must not OOM the worker with an endless body.
async fn read_excerpt(mut resp: reqwest::Response) -> Option<String> {
    let mut buf: Vec<u8> = Vec::new();
    while buf.len() < 8192 {
        match resp.chunk().await {
            Ok(Some(chunk)) => buf.extend_from_slice(&chunk),
            Ok(None) => break,
            Err(_) => break,
        }
    }
    if buf.is_empty() {
        None
    } else {
        let s = String::from_utf8_lossy(&buf);
        Some(s.chars().take(1024).collect())
    }
}

fn elapsed_ms(started: Instant) -> i32 {
    started.elapsed().as_millis().min(i32::MAX as u128) as i32
}

#[allow(clippy::too_many_arguments)]
async fn fail(
    state: &AppState,
    d: &ClaimedDelivery,
    attempt_number: i32,
    response_code: Option<i32>,
    excerpt: Option<String>,
    error: String,
    started: Instant,
    retryable: bool,
) {
    let outcome = AttemptOutcome {
        delivery_id: d.id,
        event_id: d.event_id,
        endpoint_id: d.endpoint_id,
        attempt_number,
        response_code,
        response_excerpt: excerpt,
        error: Some(error),
        latency_ms: elapsed_ms(started),
    };
    fail_outcome(state, d, outcome, retryable).await;
}

async fn fail_outcome(
    state: &AppState,
    d: &ClaimedDelivery,
    outcome: AttemptOutcome,
    retryable: bool,
) {
    state.metrics.inc(&d.endpoint_id.to_string(), "failed");
    let attempt_number = outcome.attempt_number;
    let delay = if retryable {
        retry_delay(&state.config.retry_delays, attempt_number)
    } else {
        None
    };
    match delay {
        Some(base) if retryable => {
            let wait = jittered(base, random_jitter_factor());
            let when = Utc::now() + chrono::Duration::from_std(wait).unwrap_or_default();
            warn!(
                delivery_id = %d.id, attempt = attempt_number,
                retry_in_secs = wait.as_secs(), error = %outcome.error.as_deref().unwrap_or(""),
                "delivery failed, retry scheduled"
            );
            if let Err(e) = db::record_failure(&state.db, &outcome, Some(when), None).await {
                error!(error = %e, delivery_id = %d.id, "record_failure (retry) failed");
            }
        }
        _ => {
            let reason = if retryable {
                format!(
                    "max attempts exhausted ({}/{})",
                    attempt_number,
                    state.config.max_attempts()
                )
            } else {
                format!(
                    "permanent failure: {}",
                    outcome.error.as_deref().unwrap_or("unknown")
                )
            };
            state.metrics.inc(&d.endpoint_id.to_string(), "dlq");
            warn!(delivery_id = %d.id, attempt = attempt_number, reason = %reason, "delivery moved to DLQ");
            if let Err(e) = db::record_failure(&state.db, &outcome, None, Some(&reason)).await {
                error!(error = %e, delivery_id = %d.id, "record_failure (dlq) failed");
            }
        }
    }
}
