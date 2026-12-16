//! All SQL lives here. Runtime queries only (no compile-time `query!` macros),
//! so the crate builds without a live database or offline cache.

use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Row types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, FromRow)]
pub struct EndpointRow {
    pub id: Uuid,
    pub url: String,
    pub secret: String,
    pub description: Option<String>,
    pub active: bool,
    pub rate_limit_per_min: Option<i32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct EventRow {
    pub id: Uuid,
    pub event_type: String,
    pub payload: Value,
    pub idempotency_key: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct DeliveryRow {
    pub id: Uuid,
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub status: String,
    pub attempt_count: i32,
    pub next_attempt_at: DateTime<Utc>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct AttemptRow {
    pub id: Uuid,
    pub delivery_id: Uuid,
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub attempt_number: i32,
    pub status: String,
    pub response_code: Option<i32>,
    pub response_excerpt: Option<String>,
    pub error: Option<String>,
    pub latency_ms: i32,
    pub attempted_at: DateTime<Utc>,
}

/// A claimed delivery joined with everything the worker needs to send it.
#[derive(Debug, Clone, FromRow)]
pub struct ClaimedDelivery {
    pub id: Uuid,
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub status: String,
    pub attempt_count: i32,
    pub event_type: String,
    pub payload: Value,
    pub idempotency_key: Option<String>,
    pub endpoint_url: String,
    pub endpoint_secret: String,
    pub endpoint_active: bool,
    pub rate_limit_per_min: Option<i32>,
}

#[derive(Debug, Clone, FromRow)]
pub struct DlqRow {
    pub id: Uuid,
    pub delivery_id: Uuid,
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub reason: String,
    pub created_at: DateTime<Utc>,
    pub replayed_at: Option<DateTime<Utc>>,
    pub event_type: String,
    pub endpoint_url: String,
}

// ---------------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------------

pub async fn create_endpoint(
    pool: &PgPool,
    url: &str,
    secret: &str,
    description: Option<&str>,
    rate_limit_per_min: Option<i32>,
) -> Result<EndpointRow, sqlx::Error> {
    sqlx::query_as::<_, EndpointRow>(
        "INSERT INTO endpoints (url, secret, description, rate_limit_per_min) \
         VALUES ($1, $2, $3, $4) RETURNING *",
    )
    .bind(url)
    .bind(secret)
    .bind(description)
    .bind(rate_limit_per_min)
    .fetch_one(pool)
    .await
}

pub async fn list_endpoints(pool: &PgPool) -> Result<Vec<EndpointRow>, sqlx::Error> {
    sqlx::query_as::<_, EndpointRow>("SELECT * FROM endpoints ORDER BY created_at")
        .fetch_all(pool)
        .await
}

pub async fn get_endpoint(pool: &PgPool, id: Uuid) -> Result<Option<EndpointRow>, sqlx::Error> {
    sqlx::query_as::<_, EndpointRow>("SELECT * FROM endpoints WHERE id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
}

pub async fn update_endpoint(
    pool: &PgPool,
    id: Uuid,
    active: Option<bool>,
    url: Option<&str>,
) -> Result<Option<EndpointRow>, sqlx::Error> {
    sqlx::query_as::<_, EndpointRow>(
        "UPDATE endpoints SET active = COALESCE($2, active), \
         url = COALESCE($3, url), updated_at = now() \
         WHERE id = $1 RETURNING *",
    )
    .bind(id)
    .bind(active)
    .bind(url)
    .fetch_optional(pool)
    .await
}

// ---------------------------------------------------------------------------
// Events + fan-out
// ---------------------------------------------------------------------------

/// Insert an event and its deliveries in one transaction.
/// On idempotency-key conflict returns the existing event (replay = true)
/// and creates no new deliveries.
pub async fn create_event_with_deliveries(
    pool: &PgPool,
    event_type: &str,
    payload: &Value,
    idempotency_key: Option<&str>,
    endpoint_ids: &[Uuid],
) -> Result<(EventRow, Vec<DeliveryRow>, bool), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let inserted = sqlx::query_as::<_, EventRow>(
        "INSERT INTO events (event_type, payload, idempotency_key) VALUES ($1, $2, $3) \
         ON CONFLICT (idempotency_key) DO NOTHING RETURNING *",
    )
    .bind(event_type)
    .bind(payload)
    .bind(idempotency_key)
    .fetch_optional(&mut *tx)
    .await?;

    let (event, replay) = match inserted {
        Some(e) => (e, false),
        None => {
            let key = idempotency_key.expect("conflict only possible with a key");
            let existing =
                sqlx::query_as::<_, EventRow>("SELECT * FROM events WHERE idempotency_key = $1")
                    .bind(key)
                    .fetch_one(&mut *tx)
                    .await?;
            (existing, true)
        }
    };

    let deliveries = if replay {
        sqlx::query_as::<_, DeliveryRow>(
            "SELECT * FROM deliveries WHERE event_id = $1 ORDER BY created_at",
        )
        .bind(event.id)
        .fetch_all(&mut *tx)
        .await?
    } else {
        sqlx::query_as::<_, DeliveryRow>(
            "INSERT INTO deliveries (event_id, endpoint_id) \
             SELECT $1, unnest($2::uuid[]) RETURNING *",
        )
        .bind(event.id)
        .bind(endpoint_ids)
        .fetch_all(&mut *tx)
        .await?
    };

    tx.commit().await?;
    Ok((event, deliveries, replay))
}

pub async fn get_event(pool: &PgPool, id: Uuid) -> Result<Option<EventRow>, sqlx::Error> {
    sqlx::query_as::<_, EventRow>("SELECT * FROM events WHERE id = $1")
        .bind(id)
        .fetch_optional(pool)
        .await
}

pub async fn list_events(
    pool: &PgPool,
    limit: i64,
    offset: i64,
) -> Result<Vec<EventRow>, sqlx::Error> {
    sqlx::query_as::<_, EventRow>(
        "SELECT * FROM events ORDER BY created_at DESC LIMIT $1 OFFSET $2",
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await
}

pub async fn deliveries_for_event(
    pool: &PgPool,
    event_id: Uuid,
) -> Result<Vec<DeliveryRow>, sqlx::Error> {
    sqlx::query_as::<_, DeliveryRow>(
        "SELECT * FROM deliveries WHERE event_id = $1 ORDER BY created_at",
    )
    .bind(event_id)
    .fetch_all(pool)
    .await
}

pub async fn attempts_for_event(
    pool: &PgPool,
    event_id: Uuid,
) -> Result<Vec<AttemptRow>, sqlx::Error> {
    sqlx::query_as::<_, AttemptRow>(
        "SELECT * FROM attempts WHERE event_id = $1 ORDER BY attempted_at, attempt_number",
    )
    .bind(event_id)
    .fetch_all(pool)
    .await
}

// ---------------------------------------------------------------------------
// Worker: claim + record outcome
// ---------------------------------------------------------------------------

/// Atomically claim up to `limit` due deliveries. `FOR UPDATE SKIP LOCKED`
/// makes concurrent workers safe without a broker. Rows stuck `in_flight`
/// for >5min (crashed worker) are reclaimed — delivery is at-least-once, so
/// receivers must dedupe on `X-Event-Id`/`X-Delivery-Id`.
///
/// [SDLC: Verification] Defect D1 (docs/SDLC.md §6): the first version
/// referenced `e`/`ep` in RETURNING without joining them in FROM — the
/// integration test caught deliveries stuck in `pending`; corrected here.
pub async fn claim_deliveries(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<ClaimedDelivery>, sqlx::Error> {
    sqlx::query_as::<_, ClaimedDelivery>(
        "WITH claimed AS (\
             SELECT id, event_id, endpoint_id FROM deliveries \
             WHERE (status IN ('pending', 'retry_scheduled') AND next_attempt_at <= now()) \
                OR (status = 'in_flight' AND updated_at < now() - interval '5 minutes') \
             ORDER BY next_attempt_at, created_at \
             LIMIT $1 \
             FOR UPDATE SKIP LOCKED\
         ) \
         UPDATE deliveries d \
         SET status = 'in_flight', updated_at = now() \
         FROM claimed c, events e, endpoints ep \
         WHERE d.id = c.id AND e.id = c.event_id AND ep.id = c.endpoint_id \
         RETURNING d.id, d.event_id, d.endpoint_id, d.status, d.attempt_count, \
                   e.event_type, e.payload, e.idempotency_key, \
                   ep.url AS endpoint_url, ep.secret AS endpoint_secret, \
                   ep.active AS endpoint_active, ep.rate_limit_per_min",
    )
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub struct AttemptOutcome {
    pub delivery_id: Uuid,
    pub event_id: Uuid,
    pub endpoint_id: Uuid,
    pub attempt_number: i32,
    pub response_code: Option<i32>,
    pub response_excerpt: Option<String>,
    pub error: Option<String>,
    pub latency_ms: i32,
}

pub async fn record_success(pool: &PgPool, o: &AttemptOutcome) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO attempts (delivery_id, event_id, endpoint_id, attempt_number, status, \
         response_code, response_excerpt, error, latency_ms) \
         VALUES ($1,$2,$3,$4,'success',$5,$6,$7,$8)",
    )
    .bind(o.delivery_id)
    .bind(o.event_id)
    .bind(o.endpoint_id)
    .bind(o.attempt_number)
    .bind(o.response_code)
    .bind(&o.response_excerpt)
    .bind(&o.error)
    .bind(o.latency_ms)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE deliveries SET status = 'delivered', attempt_count = $2, \
         last_error = NULL, updated_at = now() WHERE id = $1",
    )
    .bind(o.delivery_id)
    .bind(o.attempt_number)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Either schedules the next retry (`retry_at = Some`) or moves the delivery
/// to DLQ (`dlq_reason = Some`). Exactly one of the two must be set.
pub async fn record_failure(
    pool: &PgPool,
    o: &AttemptOutcome,
    retry_at: Option<DateTime<Utc>>,
    dlq_reason: Option<&str>,
) -> Result<(), sqlx::Error> {
    debug_assert!(retry_at.is_some() ^ dlq_reason.is_some());
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO attempts (delivery_id, event_id, endpoint_id, attempt_number, status, \
         response_code, response_excerpt, error, latency_ms) \
         VALUES ($1,$2,$3,$4,'failed',$5,$6,$7,$8)",
    )
    .bind(o.delivery_id)
    .bind(o.event_id)
    .bind(o.endpoint_id)
    .bind(o.attempt_number)
    .bind(o.response_code)
    .bind(&o.response_excerpt)
    .bind(&o.error)
    .bind(o.latency_ms)
    .execute(&mut *tx)
    .await?;

    if let Some(when) = retry_at {
        sqlx::query(
            "UPDATE deliveries SET status = 'retry_scheduled', attempt_count = $2, \
             next_attempt_at = $3, last_error = $4, updated_at = now() WHERE id = $1",
        )
        .bind(o.delivery_id)
        .bind(o.attempt_number)
        .bind(when)
        .bind(&o.error)
        .execute(&mut *tx)
        .await?;
    } else {
        let reason = dlq_reason.unwrap_or("failed");
        sqlx::query(
            "INSERT INTO dlq (delivery_id, event_id, endpoint_id, reason) VALUES ($1,$2,$3,$4) \
             ON CONFLICT (delivery_id) WHERE replayed_at IS NULL DO NOTHING",
        )
        .bind(o.delivery_id)
        .bind(o.event_id)
        .bind(o.endpoint_id)
        .bind(reason)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE deliveries SET status = 'dlq', attempt_count = $2, \
             last_error = $3, updated_at = now() WHERE id = $1",
        )
        .bind(o.delivery_id)
        .bind(o.attempt_number)
        .bind(&o.error)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Rate-limited: push the delivery a bit into the future, no attempt consumed.
pub async fn reschedule(
    pool: &PgPool,
    delivery_id: Uuid,
    when: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE deliveries SET status = 'retry_scheduled', next_attempt_at = $2, \
         updated_at = now() WHERE id = $1",
    )
    .bind(delivery_id)
    .bind(when)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn cancel_delivery(
    pool: &PgPool,
    delivery_id: Uuid,
    reason: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE deliveries SET status = 'cancelled', last_error = $2, \
         updated_at = now() WHERE id = $1",
    )
    .bind(delivery_id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// DLQ
// ---------------------------------------------------------------------------

pub async fn list_dlq(
    pool: &PgPool,
    include_replayed: bool,
    limit: i64,
) -> Result<Vec<DlqRow>, sqlx::Error> {
    sqlx::query_as::<_, DlqRow>(
        "SELECT d.id, d.delivery_id, d.event_id, d.endpoint_id, d.reason, d.created_at, \
         d.replayed_at, e.event_type, ep.url AS endpoint_url \
         FROM dlq d \
         JOIN events e ON e.id = d.event_id \
         JOIN endpoints ep ON ep.id = d.endpoint_id \
         WHERE ($1 OR d.replayed_at IS NULL) \
         ORDER BY d.created_at DESC LIMIT $2",
    )
    .bind(include_replayed)
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub enum ReplayOutcome {
    Replayed { delivery_id: Uuid },
    AlreadyReplayed,
    NotFound,
}

/// Replay = reset the delivery to `pending` with a fresh attempt budget.
/// Attempt history is kept; the DLQ row is marked `replayed_at`.
pub async fn replay_dlq(pool: &PgPool, id: Uuid) -> Result<ReplayOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as::<_, (Uuid, Option<DateTime<Utc>>)>(
        "SELECT delivery_id, replayed_at FROM dlq WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((delivery_id, replayed_at)) = row else {
        return Ok(ReplayOutcome::NotFound);
    };
    if replayed_at.is_some() {
        return Ok(ReplayOutcome::AlreadyReplayed);
    }
    sqlx::query("UPDATE dlq SET replayed_at = now() WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE deliveries SET status = 'pending', attempt_count = 0, \
         next_attempt_at = now(), last_error = NULL, updated_at = now() WHERE id = $1",
    )
    .bind(delivery_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(ReplayOutcome::Replayed { delivery_id })
}

pub enum PurgeOutcome {
    Purged,
    AlreadyReplayed,
    NotFound,
}

/// Purge = drop the DLQ entry and cancel its delivery (terminal, no retry).
pub async fn purge_dlq(pool: &PgPool, id: Uuid) -> Result<PurgeOutcome, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as::<_, (Uuid, Option<DateTime<Utc>>)>(
        "SELECT delivery_id, replayed_at FROM dlq WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((delivery_id, replayed_at)) = row else {
        return Ok(PurgeOutcome::NotFound);
    };
    if replayed_at.is_some() {
        return Ok(PurgeOutcome::AlreadyReplayed);
    }
    sqlx::query("DELETE FROM dlq WHERE id = $1")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE deliveries SET status = 'cancelled', last_error = 'purged from DLQ', \
         updated_at = now() WHERE id = $1",
    )
    .bind(delivery_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(PurgeOutcome::Purged)
}
