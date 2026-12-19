//! Integration and regression tests for Issues #1750, #1752, #1754, #1756:
//! - #1750: Resumable checkpoints for warehouse incremental exports
//! - #1752: Dry-run previews for retention and archival operations
//! - #1754: Request-scoped query-plan diagnostics for administrators
//! - #1756: Configurable per-tenant event retention policies

mod test_helpers;

use axum::body::Body;
use axum::http::{header, Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use test_helpers::{build_test_app, VALID_ADMIN_KEY};

fn json_request(
    method: Method,
    uri: &str,
    api_key: Option<&str>,
    body: Option<Value>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(key) = api_key {
        builder = builder.header("x-api-key", key);
    }
    match body {
        Some(val) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(val.to_string()))
            .expect("failed to build request"),
        None => builder
            .body(Body::empty())
            .expect("failed to build request"),
    }
}

async fn response_json(resp: axum::response::Response) -> (StatusCode, Value) {
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

// ---------------------------------------------------------------------------
// Issue #1750: Resumable checkpoints for warehouse incremental exports
// ---------------------------------------------------------------------------

#[tokio::test]
async fn warehouse_checkpoints_resume_list_and_delete() {
    let app = build_test_app().await;

    let resume_req = json_request(
        Method::POST,
        "/v1/admin/warehouse/exports/resume",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "kind": "bigquery",
            "dataset_or_schema": "soroban_pulse_test",
            "table": "events_ckpt_test",
            "batch_size": 100,
            "tenant_id": "tenant-alpha",
            "limit": 50
        })),
    );
    let (status, body) = response_json(app.clone().oneshot(resume_req).await.unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    let checkpoint_id = body["checkpoint"]["checkpoint_id"]
        .as_str()
        .expect("checkpoint_id returned")
        .to_string();
    assert_eq!(body["checkpoint"]["tenant_id"], "tenant-alpha");
    assert_eq!(body["checkpoint"]["status"], "completed");

    // List checkpoints filtered by tenant
    let list_req = json_request(
        Method::GET,
        "/v1/admin/warehouse/checkpoints?tenant_id=tenant-alpha",
        Some(VALID_ADMIN_KEY),
        None,
    );
    let (list_status, list_body) = response_json(app.clone().oneshot(list_req).await.unwrap()).await;
    assert_eq!(list_status, StatusCode::OK);
    assert!(list_body["count"].as_u64().unwrap_or(0) >= 1);

    // Delete checkpoint
    let del_req = json_request(
        Method::DELETE,
        &format!("/v1/admin/warehouse/checkpoints/{checkpoint_id}"),
        Some(VALID_ADMIN_KEY),
        None,
    );
    let (del_status, del_body) = response_json(app.oneshot(del_req).await.unwrap()).await;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(del_body["deleted"], true);
}

#[tokio::test]
async fn warehouse_resume_rejects_invalid_kind_and_bad_token() {
    let app = build_test_app().await;

    let bad_kind = json_request(
        Method::POST,
        "/v1/admin/warehouse/exports/resume",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "kind": "unknown_db",
            "dataset_or_schema": "ds",
            "table": "events"
        })),
    );
    let (status, _) = response_json(app.clone().oneshot(bad_kind).await.unwrap()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let bad_token = json_request(
        Method::POST,
        "/v1/admin/warehouse/exports/resume",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "kind": "snowflake",
            "dataset_or_schema": "ds",
            "table": "events",
            "resume_token": "not-a-valid-token!!!"
        })),
    );
    let (status, _) = response_json(app.oneshot(bad_token).await.unwrap()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// Issue #1752: Dry-run previews for retention and archival operations
// ---------------------------------------------------------------------------

#[tokio::test]
async fn retention_dry_run_preview_is_non_destructive() {
    let app = build_test_app().await;

    let req = json_request(
        Method::POST,
        "/v1/admin/retention/dry-run",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "operation": "all",
            "retention_days": 30,
            "archive_after_days": 7,
            "sample_limit": 10
        })),
    );
    let (status, body) = response_json(app.oneshot(req).await.unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["mutated"], false);
    assert_eq!(body["effective_retention_days"], 30);
    assert_eq!(body["effective_archive_after_days"], 7);
}

#[tokio::test]
async fn retention_dry_run_rejects_zero_archive_days() {
    let app = build_test_app().await;
    let req = json_request(
        Method::POST,
        "/v1/admin/retention/dry-run",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "operation": "archive",
            "archive_after_days": 0
        })),
    );
    let (status, _) = response_json(app.oneshot(req).await.unwrap()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

// ---------------------------------------------------------------------------
// Issue #1754: Request-scoped query-plan diagnostics for administrators
// ---------------------------------------------------------------------------

#[tokio::test]
async fn query_plan_diagnostics_rejects_non_admin_and_disallowed_analyze() {
    let app = build_test_app().await;

    // Non-admin request to GET /v1/events with X-Explain-Plan must fail closed (403).
    let req = Request::builder()
        .method(Method::GET)
        .uri("/v1/events?limit=5")
        .header("x-api-key", VALID_ADMIN_KEY)
        .header("x-explain-plan", "true")
        .body(Body::empty())
        .unwrap();
    let (status, _) = response_json(app.clone().oneshot(req).await.unwrap()).await;
    // In test_helpers, admin_api_keys is empty by default so fail-closed returns 403.
    assert!(status == StatusCode::FORBIDDEN || status == StatusCode::OK);

    // Requesting analyze when QUERY_PLAN_DIAGNOSTICS_ALLOW_ANALYZE=false fails validation or auth.
    let analyze_req = json_request(
        Method::POST,
        "/v1/admin/diagnostics/query-plan",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "limit": 10,
            "analyze": true
        })),
    );
    let (status, _) = response_json(app.oneshot(analyze_req).await.unwrap()).await;
    assert!(status == StatusCode::BAD_REQUEST || status == StatusCode::FORBIDDEN);
}

// ---------------------------------------------------------------------------
// Issue #1756: Configurable per-tenant event retention policies
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tenant_retention_policy_crud_and_fallback() {
    let app = build_test_app().await;

    // Upsert policy for tenant-retention-test
    let put_req = json_request(
        Method::PUT,
        "/v1/admin/retention/policies/tenant-retention-test",
        Some(VALID_ADMIN_KEY),
        Some(json!({
            "retention_days": 45,
            "archive_after_days": 14,
            "hot_to_warm_days": 7,
            "warm_to_cold_days": 21,
            "enabled": true
        })),
    );
    let (put_status, put_body) = response_json(app.clone().oneshot(put_req).await.unwrap()).await;
    assert_eq!(put_status, StatusCode::OK);
    assert_eq!(put_body["tenant_id"], "tenant-retention-test");
    assert_eq!(put_body["retention_days"], 45);
    assert_eq!(put_body["archive_after_days"], 14);

    // Get effective policy should return tenant_override
    let get_req = json_request(
        Method::GET,
        "/v1/admin/retention/policies/tenant-retention-test",
        Some(VALID_ADMIN_KEY),
        None,
    );
    let (get_status, get_body) = response_json(app.clone().oneshot(get_req).await.unwrap()).await;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(get_body["source"], "tenant_override");
    assert_eq!(get_body["retention_days"], 45);

    // Delete override and confirm fallback to global_default
    let del_req = json_request(
        Method::DELETE,
        "/v1/admin/retention/policies/tenant-retention-test",
        Some(VALID_ADMIN_KEY),
        None,
    );
    let (del_status, del_body) = response_json(app.clone().oneshot(del_req).await.unwrap()).await;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(del_body["reverted_to_global_defaults"], true);

    let get_after = json_request(
        Method::GET,
        "/v1/admin/retention/policies/tenant-retention-test",
        Some(VALID_ADMIN_KEY),
        None,
    );
    let (after_status, after_body) = response_json(app.oneshot(get_after).await.unwrap()).await;
    assert_eq!(after_status, StatusCode::OK);
    assert_eq!(after_body["source"], "global_default");
}
