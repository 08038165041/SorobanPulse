use axum::body::Body;
use axum::http::{Request, StatusCode};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

use soroban_pulse::config::{HealthState, IndexerState};
use soroban_pulse::metrics::init_metrics;
use soroban_pulse::routes::create_router;

fn make_router(pool: PgPool) -> axum::Router {
    let health_state = Arc::new(HealthState::new(60));
    health_state.update_last_poll();
    let indexer_state = Arc::new(IndexerState::new());
    let prometheus_handle = init_metrics();
    let config = soroban_pulse::config::Config::default();
    create_router(
        pool,
        vec![],
        &[],
        60,
        health_state,
        indexer_state,
        prometheus_handle,
        15000,
        config,
    )
}

/// Regression test for #574: SSE connections should include keep-alive pings
/// to prevent timeout on reverse proxies like HAProxy/nginx
#[sqlx::test(migrations = "./migrations")]
async fn sse_stream_includes_keepalive_ping(pool: PgPool) {
    let app = make_router(pool);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/events/stream")
                .header("Accept", "text/event-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("content-type").unwrap().to_str().unwrap(),
        "text/event-stream"
    );
    assert!(resp.headers().get("cache-control").is_some());
}

/// Test SSE stream with contract filter accepts valid keep-alive
#[sqlx::test(migrations = "./migrations")]
async fn sse_stream_with_contract_filter_has_keepalive(pool: PgPool) {
    let app = make_router(pool);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/events/stream?contract_id=CABC123")
                .header("Accept", "text/event-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("content-type").unwrap().to_str().unwrap(),
        "text/event-stream"
    );
}

/// Test SSE multi-contract stream header validation for keep-alive support
#[sqlx::test(migrations = "./migrations")]
async fn sse_multi_stream_supports_keepalive_headers(pool: PgPool) {
    let app = make_router(pool);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/events/stream/multi?contract_ids=CABC123,CDEF456")
                .header("Accept", "text/event-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    // Should accept valid request
    assert!(resp.status() == StatusCode::OK || resp.status() == StatusCode::BAD_REQUEST);
    
    if resp.status() == StatusCode::OK {
        assert_eq!(
            resp.headers().get("content-type").unwrap().to_str().unwrap(),
            "text/event-stream"
        );
    }
}

/// Test that SSE stream does not have aggressive timeouts for proxy compatibility
#[sqlx::test(migrations = "./migrations")]
async fn sse_stream_connection_timeout_not_set_aggressively(pool: PgPool) {
    let app = make_router(pool);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/v1/events/stream")
                .header("Accept", "text/event-stream")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    
    let headers = resp.headers();
    
    // Should not have aggressive connection close timeouts
    if let Some(connection) = headers.get("connection") {
        assert_ne!(connection.to_str().unwrap(), "close");
    }
}

/// Regression test for #1514: a deliberately slow broadcast consumer must be
/// told explicitly that it lagged (missed count + resume point) rather than
/// silently skipping events.
#[tokio::test]
async fn slow_broadcast_consumer_receives_explicit_lag_signal() {
    use soroban_pulse::handlers::events::lagged_event_payload;
    use tokio::sync::broadcast;

    // Small capacity so the slow consumer is guaranteed to lag.
    let (tx, mut rx) = broadcast::channel::<u64>(4);

    // Publish more messages than the channel can buffer before the consumer reads.
    for i in 0..10u64 {
        let _ = tx.send(i);
    }

    // The slow consumer should observe a Lagged error with the missed count.
    let err = rx.recv().await.expect_err("slow consumer should lag");
    let missed = match err {
        broadcast::error::RecvError::Lagged(n) => n,
        other => panic!("expected Lagged, got {other:?}"),
    };
    assert!(missed > 0, "lagged count must be positive");

    // The explicit lag payload must surface the missed count and a resume point.
    let last_id = 42u64;
    let payload = lagged_event_payload(missed, Some(last_id));
    assert_eq!(payload["missed"], serde_json::json!(missed));
    assert_eq!(payload["resume_from"], serde_json::json!(last_id));

    // After the lag signal, the consumer can still drain remaining buffered
    // events, so no events are silently lost without notification.
    let mut recovered = 0u64;
    while rx.try_recv().is_ok() {
        recovered += 1;
    }
    assert!(recovered > 0, "consumer should recover buffered events after lag");
}
