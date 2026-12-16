//! HTTP API: router, handlers, auth middleware, SSE stream.

use crate::db::{self, DlqRow, EndpointRow, EventRow, PurgeOutcome, ReplayOutcome};
use crate::domain::status;
use crate::error::{ApiError, ApiResult};
use crate::security::{generate_secret, validate_endpoint_url};
use crate::state::AppState;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event as SseEvent, KeepAlive, KeepAliveStream, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

pub fn router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/endpoints", post(create_endpoint).get(list_endpoints))
        .route(
            "/endpoints/{id}",
            get(get_endpoint)
                .delete(delete_endpoint)
                .patch(patch_endpoint),
        )
        .route("/events", post(create_event).get(list_events))
        .route("/events/{id}", get(get_event))
        .route("/events/{id}/attempts", get(event_attempts_sse))
        .route("/dlq", get(list_dlq))
        .route("/dlq/{id}/replay", post(replay_dlq))
        .route("/dlq/{id}", axum::routing::delete(purge_dlq))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            require_api_key,
        ));

    Router::new()
        .route("/", get(root))
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .merge(protected)
        .layer(axum::extract::DefaultBodyLimit::max(
            state.config.max_payload_bytes,
        ))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// DTOs
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct EndpointResponse {
    id: Uuid,
    url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    active: bool,
    rate_limit_per_min: Option<i32>,
    created_at: DateTime<Utc>,
    /// Only present in the POST /endpoints response (shown once at creation).
    #[serde(skip_serializing_if = "Option::is_none")]
    secret: Option<String>,
}

impl From<&EndpointRow> for EndpointResponse {
    fn from(r: &EndpointRow) -> Self {
        Self {
            id: r.id,
            url: r.url.clone(),
            description: r.description.clone(),
            active: r.active,
            rate_limit_per_min: r.rate_limit_per_min,
            created_at: r.created_at,
            secret: None,
        }
    }
}

#[derive(Serialize)]
struct AttemptResponse {
    id: Uuid,
    delivery_id: Uuid,
    attempt_number: i32,
    status: String,
    response_code: Option<i32>,
    response_excerpt: Option<String>,
    error: Option<String>,
    latency_ms: i32,
    attempted_at: DateTime<Utc>,
}

impl From<&db::AttemptRow> for AttemptResponse {
    fn from(r: &db::AttemptRow) -> Self {
        Self {
            id: r.id,
            delivery_id: r.delivery_id,
            attempt_number: r.attempt_number,
            status: r.status.clone(),
            response_code: r.response_code,
            response_excerpt: r.response_excerpt.clone(),
            error: r.error.clone(),
            latency_ms: r.latency_ms,
            attempted_at: r.attempted_at,
        }
    }
}

#[derive(Serialize)]
struct DeliveryResponse {
    id: Uuid,
    endpoint_id: Uuid,
    status: String,
    attempt_count: i32,
    next_attempt_at: DateTime<Utc>,
    last_error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attempts: Vec<AttemptResponse>,
}

impl From<&db::DeliveryRow> for DeliveryResponse {
    fn from(r: &db::DeliveryRow) -> Self {
        Self {
            id: r.id,
            endpoint_id: r.endpoint_id,
            status: r.status.clone(),
            attempt_count: r.attempt_count,
            next_attempt_at: r.next_attempt_at,
            last_error: r.last_error.clone(),
            attempts: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct EventResponse {
    id: Uuid,
    #[serde(rename = "type")]
    event_type: String,
    payload: Value,
    idempotency_key: Option<String>,
    created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    deliveries: Vec<DeliveryResponse>,
}

impl EventResponse {
    fn new(e: &EventRow, deliveries: Vec<DeliveryResponse>) -> Self {
        Self {
            id: e.id,
            event_type: e.event_type.clone(),
            payload: e.payload.clone(),
            idempotency_key: e.idempotency_key.clone(),
            created_at: e.created_at,
            deliveries,
        }
    }
}

#[derive(Serialize)]
struct DlqResponse {
    id: Uuid,
    delivery_id: Uuid,
    event_id: Uuid,
    endpoint_id: Uuid,
    event_type: String,
    endpoint_url: String,
    reason: String,
    created_at: DateTime<Utc>,
    replayed_at: Option<DateTime<Utc>>,
}

impl From<&DlqRow> for DlqResponse {
    fn from(r: &DlqRow) -> Self {
        Self {
            id: r.id,
            delivery_id: r.delivery_id,
            event_id: r.event_id,
            endpoint_id: r.endpoint_id,
            event_type: r.event_type.clone(),
            endpoint_url: r.endpoint_url.clone(),
            reason: r.reason.clone(),
            created_at: r.created_at,
            replayed_at: r.replayed_at,
        }
    }
}

// ---------------------------------------------------------------------------
// Meta endpoints (no auth)
// ---------------------------------------------------------------------------

async fn root() -> Json<Value> {
    Json(serde_json::json!({
        "name": "rusthook",
        "version": env!("CARGO_PKG_VERSION"),
        "description": "Self-hosted webhook delivery service",
        "endpoints": ["/events", "/endpoints", "/dlq", "/health", "/metrics"]
    }))
}

async fn health() -> Json<Value> {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        state.metrics.render(),
    )
}

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

async fn require_api_key(
    State(state): State<AppState>,
    headers: HeaderMap,
    req: Request,
    next: Next,
) -> Response {
    let Some(expected) = &state.config.api_key else {
        return next.run(req).await;
    };
    let provided = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            v.strip_prefix("Bearer ")
                .or_else(|| v.strip_prefix("bearer "))
                .map(str::to_string)
        })
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        });
    use subtle::ConstantTimeEq;
    let ok = provided
        .as_deref()
        .is_some_and(|p| p.as_bytes().ct_eq(expected.as_bytes()).into());
    if ok {
        next.run(req).await
    } else {
        ApiError::Unauthorized("missing or invalid API key".into()).into_response()
    }
}

// ---------------------------------------------------------------------------
// Endpoints
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateEndpoint {
    url: String,
    secret: Option<String>,
    description: Option<String>,
    rate_limit_per_min: Option<i32>,
}

async fn create_endpoint(
    State(state): State<AppState>,
    Json(req): Json<CreateEndpoint>,
) -> ApiResult<(StatusCode, Json<EndpointResponse>)> {
    validate_endpoint_url(&req.url, state.config.allow_private_endpoints)
        .await
        .map_err(ApiError::bad_request)?;
    if let Some(secret) = &req.secret {
        if secret.len() < 8 {
            return Err(ApiError::bad_request(
                "secret must be at least 8 characters",
            ));
        }
    }
    if let Some(limit) = req.rate_limit_per_min {
        if limit <= 0 {
            return Err(ApiError::bad_request("rate_limit_per_min must be positive"));
        }
    }
    let secret = req.secret.unwrap_or_else(generate_secret);
    let row = db::create_endpoint(
        &state.db,
        &req.url,
        &secret,
        req.description.as_deref(),
        req.rate_limit_per_min,
    )
    .await?;
    let mut resp = EndpointResponse::from(&row);
    resp.secret = Some(secret);
    Ok((StatusCode::CREATED, Json(resp)))
}

async fn list_endpoints(State(state): State<AppState>) -> ApiResult<Json<Vec<EndpointResponse>>> {
    let rows = db::list_endpoints(&state.db).await?;
    Ok(Json(rows.iter().map(EndpointResponse::from).collect()))
}

async fn get_endpoint(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<EndpointResponse>> {
    let row = db::get_endpoint(&state.db, id)
        .await?
        .ok_or_else(|| ApiError::not_found("endpoint not found"))?;
    Ok(Json(EndpointResponse::from(&row)))
}

async fn delete_endpoint(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<EndpointResponse>> {
    // Soft delete: pending deliveries for this endpoint get cancelled by workers.
    let row = db::update_endpoint(&state.db, id, Some(false), None)
        .await?
        .ok_or_else(|| ApiError::not_found("endpoint not found"))?;
    Ok(Json(EndpointResponse::from(&row)))
}

#[derive(Deserialize)]
struct PatchEndpoint {
    active: Option<bool>,
    url: Option<String>,
}

async fn patch_endpoint(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<PatchEndpoint>,
) -> ApiResult<Json<EndpointResponse>> {
    if req.active.is_none() && req.url.is_none() {
        return Err(ApiError::bad_request(
            "nothing to update: send active and/or url",
        ));
    }
    if let Some(url) = &req.url {
        validate_endpoint_url(url, state.config.allow_private_endpoints)
            .await
            .map_err(ApiError::bad_request)?;
    }
    let row = db::update_endpoint(&state.db, id, req.active, req.url.as_deref())
        .await?
        .ok_or_else(|| ApiError::not_found("endpoint not found"))?;
    Ok(Json(EndpointResponse::from(&row)))
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct CreateEvent {
    #[serde(alias = "type")]
    event_type: String,
    payload: Value,
    endpoint_ids: Option<Vec<Uuid>>,
    idempotency_key: Option<String>,
}

async fn create_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateEvent>,
) -> ApiResult<Response> {
    let event_type = req.event_type.trim().to_string();
    if event_type.is_empty() || event_type.len() > 128 {
        return Err(ApiError::bad_request("type must be 1..128 characters"));
    }
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            req.idempotency_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });

    // Resolve target endpoints: explicit list, else all active endpoints.
    let endpoint_ids = match &req.endpoint_ids {
        Some(ids) if !ids.is_empty() => {
            let mut seen = HashSet::new();
            let mut out = Vec::new();
            for id in ids {
                if !seen.insert(*id) {
                    continue;
                }
                let ep = db::get_endpoint(&state.db, *id)
                    .await?
                    .ok_or_else(|| ApiError::bad_request(format!("unknown endpoint {id}")))?;
                if !ep.active {
                    return Err(ApiError::bad_request(format!("endpoint {id} is inactive")));
                }
                out.push(*id);
            }
            out
        }
        _ => db::list_endpoints(&state.db)
            .await?
            .iter()
            .filter(|e| e.active)
            .map(|e| e.id)
            .collect(),
    };
    if endpoint_ids.is_empty() {
        return Err(ApiError::bad_request(
            "no target endpoints: register an endpoint first (POST /endpoints)",
        ));
    }

    let (event, deliveries, replay) = db::create_event_with_deliveries(
        &state.db,
        &event_type,
        &req.payload,
        idempotency_key.as_deref(),
        &endpoint_ids,
    )
    .await?;

    let resp = EventResponse::new(
        &event,
        deliveries.iter().map(DeliveryResponse::from).collect(),
    );
    if replay {
        Ok((
            StatusCode::OK,
            [("idempotency-replayed", "true")],
            Json(resp),
        )
            .into_response())
    } else {
        Ok((StatusCode::CREATED, Json(resp)).into_response())
    }
}

#[derive(Deserialize)]
struct PageQuery {
    limit: Option<i64>,
    offset: Option<i64>,
}

fn page(q: &PageQuery) -> (i64, i64) {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let offset = q.offset.unwrap_or(0).max(0);
    (limit, offset)
}

async fn list_events(
    State(state): State<AppState>,
    Query(q): Query<PageQuery>,
) -> ApiResult<Json<Vec<EventResponse>>> {
    let (limit, offset) = page(&q);
    let rows = db::list_events(&state.db, limit, offset).await?;
    Ok(Json(
        rows.iter()
            .map(|e| EventResponse::new(e, Vec::new()))
            .collect(),
    ))
}

async fn get_event(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<EventResponse>> {
    let event = db::get_event(&state.db, id)
        .await?
        .ok_or_else(|| ApiError::not_found("event not found"))?;
    let deliveries = db::deliveries_for_event(&state.db, id).await?;
    let attempts = db::attempts_for_event(&state.db, id).await?;
    let mut by_delivery: HashMap<Uuid, Vec<AttemptResponse>> = HashMap::new();
    for a in &attempts {
        by_delivery
            .entry(a.delivery_id)
            .or_default()
            .push(AttemptResponse::from(a));
    }
    let deliveries = deliveries
        .iter()
        .map(|d| {
            let mut r = DeliveryResponse::from(d);
            if let Some(at) = by_delivery.remove(&d.id) {
                r.attempts = at;
            }
            r
        })
        .collect();
    Ok(Json(EventResponse::new(&event, deliveries)))
}

// ---------------------------------------------------------------------------
// SSE: GET /events/{id}/attempts
// ---------------------------------------------------------------------------

async fn event_attempts_sse(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Sse<KeepAliveStream<ReceiverStream<Result<SseEvent, Infallible>>>>> {
    if db::get_event(&state.db, id).await?.is_none() {
        return Err(ApiError::not_found("event not found"));
    }
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<SseEvent, Infallible>>(64);
    tokio::spawn(async move {
        let mut sent: HashSet<Uuid> = HashSet::new();
        let interval = state.config.poll_interval.max(Duration::from_millis(50));
        loop {
            let attempts = db::attempts_for_event(&state.db, id)
                .await
                .unwrap_or_default();
            for a in &attempts {
                if sent.insert(a.id) {
                    let data = serde_json::to_string(&AttemptResponse::from(a))
                        .unwrap_or_else(|_| "{}".into());
                    let ev = SseEvent::default().event("attempt").data(data);
                    if tx.send(Ok(ev)).await.is_err() {
                        return; // client gone
                    }
                }
            }
            let deliveries = db::deliveries_for_event(&state.db, id)
                .await
                .unwrap_or_default();
            let all_terminal =
                !deliveries.is_empty() && deliveries.iter().all(|d| status::is_terminal(&d.status));
            if all_terminal {
                let summary: Vec<Value> = deliveries
                    .iter()
                    .map(|d| {
                        serde_json::json!({
                            "delivery_id": d.id,
                            "endpoint_id": d.endpoint_id,
                            "status": d.status,
                            "attempt_count": d.attempt_count,
                        })
                    })
                    .collect();
                let ev = SseEvent::default()
                    .event("done")
                    .data(serde_json::to_string(&summary).unwrap_or_else(|_| "[]".into()));
                let _ = tx.send(Ok(ev)).await;
                return;
            }
            tokio::time::sleep(interval).await;
        }
    });

    Ok(Sse::new(ReceiverStream::new(rx)).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ping"),
    ))
}

// ---------------------------------------------------------------------------
// DLQ
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct DlqQuery {
    include_replayed: Option<bool>,
    limit: Option<i64>,
}

async fn list_dlq(
    State(state): State<AppState>,
    Query(q): Query<DlqQuery>,
) -> ApiResult<Json<Vec<DlqResponse>>> {
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let rows = db::list_dlq(&state.db, q.include_replayed.unwrap_or(false), limit).await?;
    Ok(Json(rows.iter().map(DlqResponse::from).collect()))
}

#[derive(Serialize)]
struct ReplayResponse {
    dlq_id: Uuid,
    delivery_id: Uuid,
    status: String,
}

async fn replay_dlq(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> ApiResult<Json<ReplayResponse>> {
    match db::replay_dlq(&state.db, id).await? {
        ReplayOutcome::Replayed { delivery_id } => Ok(Json(ReplayResponse {
            dlq_id: id,
            delivery_id,
            status: status::PENDING.to_string(),
        })),
        ReplayOutcome::AlreadyReplayed => Err(ApiError::conflict("DLQ entry already replayed")),
        ReplayOutcome::NotFound => Err(ApiError::not_found("DLQ entry not found")),
    }
}

async fn purge_dlq(State(state): State<AppState>, Path(id): Path<Uuid>) -> ApiResult<StatusCode> {
    match db::purge_dlq(&state.db, id).await? {
        PurgeOutcome::Purged => Ok(StatusCode::NO_CONTENT),
        PurgeOutcome::AlreadyReplayed => Err(ApiError::conflict("DLQ entry already replayed")),
        PurgeOutcome::NotFound => Err(ApiError::not_found("DLQ entry not found")),
    }
}
