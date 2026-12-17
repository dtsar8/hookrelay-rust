//! Spike: SSE delivery-status stream via LISTEN/NOTIFY instead of 500 ms polling.
//!
//! Current implementation (api.rs event_attempts_sse):
//!   loop { query DB every 500 ms; diff against sent set; sleep }
//!
//! This spike replaces the poll with sqlx::PgListener.
//! Worker calls NOTIFY after every delivery status transition.
//!
//! NOT merged to main — see docs/spike-sse-listen-notify.md for the decision.

use axum::extract::{Path, State};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use futures::{stream, StreamExt};
use serde_json::Value;
use sqlx::postgres::PgListener;
use std::collections::HashSet;
use std::convert::Infallible;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::{db, AppState, ApiError, ApiResult, AttemptResponse};

// ---------------------------------------------------------------------------
// Worker side: emit NOTIFY after every status write
// ---------------------------------------------------------------------------

/// Call this inside worker.rs after each delivery status update.
/// The payload is minimal — the SSE handler re-reads from DB.
pub async fn notify_delivery_changed(pool: &sqlx::PgPool, delivery_id: Uuid, event_id: Uuid) {
    let payload = format!("{{\"delivery_id\":\"{delivery_id}\",\"event_id\":\"{event_id}\"}}");
    let _ = sqlx::query("SELECT pg_notify('delivery_status_changed', $1)")
        .bind(&payload)
        .execute(pool)
        .await;
}

// ---------------------------------------------------------------------------
// SSE handler: event-driven, no polling
// ---------------------------------------------------------------------------

pub async fn event_attempts_sse_v2(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Sse<KeepAlive<ReceiverStream<Result<SseEvent, Infallible>>>>> {
    if db::get_event(&state.db, id).await?.is_none() {
        return Err(ApiError::not_found("event not found"));
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<SseEvent, Infallible>>(64);
    let pool = state.db.clone();

    tokio::spawn(async move {
        // Send the current snapshot immediately (client may connect after delivery).
        let mut sent: HashSet<Uuid> = HashSet::new();
        if let Ok(attempts) = db::attempts_for_event(&pool, id).await {
            for a in &attempts {
                if sent.insert(a.id) {
                    let data = serde_json::to_string(&AttemptResponse::from(a))
                        .unwrap_or_else(|_| "{}".into());
                    if tx.send(Ok(SseEvent::default().event("attempt").data(data))).await.is_err() {
                        return;
                    }
                }
            }
        }

        // Check if already terminal (connected after delivery completed).
        if is_all_terminal(&pool, id).await {
            let _ = tx.send(Ok(done_event(&pool, id).await)).await;
            return;
        }

        // Subscribe: one dedicated connection per listener.
        let mut listener = match PgListener::connect_with(&pool).await {
            Ok(l) => l,
            Err(_) => return,
        };
        if listener.listen("delivery_status_changed").await.is_err() {
            return;
        }

        loop {
            // Wait for a notification — no DB polling.
            match listener.recv().await {
                Ok(notification) => {
                    // Parse the payload to filter notifications for this event only.
                    let relevant = notification
                        .payload()
                        .contains(&id.to_string());
                    if !relevant {
                        continue;
                    }
                }
                Err(_) => break, // connection dropped; client will reconnect
            }

            // Re-read new attempts and send unseen ones.
            if let Ok(attempts) = db::attempts_for_event(&pool, id).await {
                for a in &attempts {
                    if sent.insert(a.id) {
                        let data = serde_json::to_string(&AttemptResponse::from(a))
                            .unwrap_or_else(|_| "{}".into());
                        if tx.send(Ok(SseEvent::default().event("attempt").data(data))).await.is_err() {
                            return;
                        }
                    }
                }
            }

            if is_all_terminal(&pool, id).await {
                let _ = tx.send(Ok(done_event(&pool, id).await)).await;
                return;
            }
        }
    });

    Ok(Sse::new(ReceiverStream::new(rx)).keep_alive(
        KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text("ping"),
    ))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

async fn is_all_terminal(pool: &sqlx::PgPool, event_id: Uuid) -> bool {
    db::deliveries_for_event(pool, event_id)
        .await
        .map(|ds| !ds.is_empty() && ds.iter().all(|d| crate::status::is_terminal(&d.status)))
        .unwrap_or(false)
}

async fn done_event(pool: &sqlx::PgPool, event_id: Uuid) -> SseEvent {
    let summary: Vec<Value> = db::deliveries_for_event(pool, event_id)
        .await
        .unwrap_or_default()
        .iter()
        .map(|d| serde_json::json!({
            "delivery_id": d.id,
            "endpoint_id": d.endpoint_id,
            "status": d.status,
            "attempt_count": d.attempt_count,
        }))
        .collect();
    SseEvent::default()
        .event("done")
        .data(serde_json::to_string(&summary).unwrap_or_else(|_| "[]".into()))
}
