//! End-to-end integration test against a real Postgres.
//!
//! Requires DATABASE_URL (see scripts/test.sh, which spins up Postgres in
//! Docker). Without it the test prints a skip notice and passes — unit tests
//! in src/ cover the pure logic either way.
//!
//! Flow: register endpoint -> send event -> worker delivers with valid HMAC ->
//! duplicate idempotency key is a no-op -> receiver 500s -> retries exhaust ->
//! DLQ -> replay -> delivered.

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::Router;
use rusthook::config::Config;
use rusthook::security::sign;
use rusthook::state::AppState;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// ---------------------------------------------------------------- mock receiver

#[derive(Default)]
struct Recorded {
    body: Vec<u8>,
    headers: Vec<(String, String)>,
}

impl Recorded {
    fn header(&self, name: &str) -> Option<String> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
}

#[derive(Default)]
struct MockState {
    requests: Mutex<Vec<Recorded>>,
    status: Mutex<u16>,
}

async fn hook(State(m): State<Arc<MockState>>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let hdrs = headers
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|s| (k.as_str().to_string(), s.to_string()))
        })
        .collect();
    m.requests.lock().unwrap().push(Recorded {
        body: body.to_vec(),
        headers: hdrs,
    });
    StatusCode::from_u16(*m.status.lock().unwrap()).unwrap_or(StatusCode::OK)
}

// ---------------------------------------------------------------- helpers

async fn wait_delivery_status(
    client: &reqwest::Client,
    base: &str,
    event_id: &str,
    want: &str,
) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let resp: Value = client
            .get(format!("{base}/events/{event_id}"))
            .send()
            .await
            .expect("GET event")
            .error_for_status()
            .expect("event status")
            .json()
            .await
            .expect("event json");
        let status = resp["deliveries"][0]["status"].as_str().unwrap_or("");
        if status == want {
            return resp;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for '{want}', last status '{status}', body: {resp}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn requests_for(mock: &MockState, event_id: &str) -> usize {
    mock.requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.header("x-event-id").as_deref() == Some(event_id))
        .count()
}

// ---------------------------------------------------------------- test

#[tokio::test]
async fn full_delivery_flow() {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("skipping integration test: DATABASE_URL not set (see scripts/test.sh)");
        return;
    };

    let pool = AppState::pool_for(&database_url).await.expect("pool");
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("migrate");
    sqlx::query("TRUNCATE attempts, dlq, deliveries, events, endpoints RESTART IDENTITY CASCADE")
        .execute(&pool)
        .await
        .expect("truncate");

    let config = Config {
        database_url,
        bind_addr: "127.0.0.1:0".to_string(),
        workers: 1,
        poll_interval: Duration::from_millis(20),
        request_timeout: Duration::from_secs(2),
        allow_private_endpoints: true, // mock receiver lives on loopback
        api_key: None,
        max_payload_bytes: 1_000_000,
        retry_delays: vec![Duration::from_millis(20), Duration::from_millis(50)],
    };
    let state = AppState::new(pool, config);
    tokio::spawn(rusthook::worker::run_worker(state.clone(), 0));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(listener, rusthook::api::router(state))
            .with_graceful_shutdown(std::future::pending::<()>())
            .await;
    });

    let mock = Arc::new(MockState::default());
    *mock.status.lock().unwrap() = 200;
    let mock_router = Router::new()
        .route("/hook", post(hook))
        .with_state(mock.clone());
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_url = format!("http://{}/hook", mock_listener.local_addr().unwrap());
    tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_router)
            .with_graceful_shutdown(std::future::pending::<()>())
            .await;
    });

    let client = reqwest::Client::new();

    // 1) register endpoint
    let resp = client
        .post(format!("{base}/endpoints"))
        .json(&json!({
            "url": mock_url,
            "secret": "test-secret-123",
            "description": "integration mock"
        }))
        .send()
        .await
        .expect("create endpoint");
    assert_eq!(resp.status(), 201);
    let ep: Value = resp.json().await.unwrap();
    assert_eq!(
        ep["secret"], "test-secret-123",
        "secret shown once at creation"
    );
    let ep_id = ep["id"].as_str().unwrap().to_string();

    let listed: Value = client
        .get(format!("{base}/endpoints"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        listed[0].get("secret").is_none(),
        "secret must not leak in list"
    );

    // 2) send event -> delivered with valid signature
    let resp = client
        .post(format!("{base}/events"))
        .json(&json!({
            "type": "user.created",
            "payload": {"hello": "world"},
            "idempotency_key": "evt-1",
            "endpoint_ids": [ep_id]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let ev: Value = resp.json().await.unwrap();
    let ev_id = ev["id"].as_str().unwrap().to_string();
    wait_delivery_status(&client, &base, &ev_id, "delivered").await;

    {
        let reqs = mock.requests.lock().unwrap();
        assert_eq!(reqs.len(), 1);
        let r = &reqs[0];
        let body: Value = serde_json::from_slice(&r.body).unwrap();
        assert_eq!(body, json!({"hello": "world"}));
        let ts = r.header("x-timestamp").expect("x-timestamp");
        let sig = r.header("x-signature").expect("x-signature");
        let expected = format!("v1={}", sign("test-secret-123", &ts, &r.body));
        assert_eq!(sig, expected);
        assert_eq!(r.header("x-event-type").as_deref(), Some("user.created"));
    }

    // 3) idempotency: same key -> same event, no second delivery
    let resp = client
        .post(format!("{base}/events"))
        .json(&json!({
            "type": "user.created",
            "payload": {"hello": "world"},
            "idempotency_key": "evt-1",
            "endpoint_ids": [ep_id]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "replay returns 200");
    let dup: Value = resp.json().await.unwrap();
    assert_eq!(dup["id"].as_str().unwrap(), ev_id);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        requests_for(&mock, &ev_id),
        1,
        "duplicate must not redeliver"
    );

    // 4) receiver fails 500 -> retries (2 delays => 3 tries) -> DLQ
    *mock.status.lock().unwrap() = 500;
    let resp = client
        .post(format!("{base}/endpoints"))
        .json(&json!({"url": mock_url, "secret": "test-secret-456"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let ep2: Value = resp.json().await.unwrap();
    let ep2_id = ep2["id"].as_str().unwrap();

    let resp = client
        .post(format!("{base}/events"))
        .json(&json!({
            "type": "user.deleted",
            "payload": {"id": 7},
            "endpoint_ids": [ep2_id]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 201);
    let ev2: Value = resp.json().await.unwrap();
    let ev2_id = ev2["id"].as_str().unwrap().to_string();
    let detail = wait_delivery_status(&client, &base, &ev2_id, "dlq").await;
    assert_eq!(
        detail["deliveries"][0]["attempt_count"], 3,
        "1 try + 2 retries"
    );
    assert_eq!(requests_for(&mock, &ev2_id), 3);

    let dlq: Value = client
        .get(format!("{base}/dlq"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dlq.as_array().unwrap().len(), 1);
    assert_eq!(dlq[0]["event_id"].as_str().unwrap(), ev2_id);
    let dlq_id = dlq[0]["id"].as_str().unwrap().to_string();

    // replay: second replay of the same entry must conflict (after first success below)
    *mock.status.lock().unwrap() = 200;
    let resp = client
        .post(format!("{base}/dlq/{dlq_id}/replay"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let replayed: Value = resp.json().await.unwrap();
    assert_eq!(replayed["status"], "pending");
    wait_delivery_status(&client, &base, &ev2_id, "delivered").await;
    assert_eq!(requests_for(&mock, &ev2_id), 4, "one more try after replay");

    let resp = client
        .post(format!("{base}/dlq/{dlq_id}/replay"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409, "double replay conflicts");

    // 5) metrics
    let body = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(body.contains("webhook_delivery_total"), "{body}");
    assert!(
        body.contains(&format!("endpoint_id=\"{ep2_id}\"")),
        "{body}"
    );
}
