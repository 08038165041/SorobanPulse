//! Snapshot tests for stable API contracts (issue #1509).
//!
//! These tests use `insta` to lock down the generated OpenAPI document,
//! representative RFC 7807 error bodies, webhook payload shapes, and the
//! CSV/NDJSON export formats. Run `cargo insta test --check` in CI to fail on
//! unreviewed snapshot changes.

use axum::http::StatusCode;
use axum::response::IntoResponse;
use serde_json::json;

use crate::error::ApiError;
use crate::openapi::openapi_document;
use crate::webhooks::WebhookPayload;
use crate::export::{csv_header, ndjson_row, ExportRow};

#[test]
fn openapi_document_snapshot() {
    let doc = openapi_document();
    insta::assert_json_snapshot!(doc);
}

#[test]
fn error_response_not_found_snapshot() {
    let err = ApiError::not_found("resource not found");
    let (status, body) = error_parts(err);
    assert_eq!(status, StatusCode::NOT_FOUND);
    insta::assert_json_snapshot!(body);
}

#[test]
fn error_response_validation_snapshot() {
    let err = ApiError::validation("field `name` is required");
    let (status, body) = error_parts(err);
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    insta::assert_json_snapshot!(body);
}

#[test]
fn webhook_payload_snapshot() {
    let payload = WebhookPayload {
        event: "item.created".to_string(),
        id: "evt_123".to_string(),
        data: json!({ "id": "item_1", "name": "example" }),
    };
    insta::assert_json_snapshot!(payload);
}

#[test]
fn csv_export_snapshot() {
    let header = csv_header();
    let row = ExportRow {
        id: "item_1".to_string(),
        name: "example".to_string(),
        created_at: "2024-01-01T00:00:00Z".to_string(),
    };
    let rendered = format!("{}\n{}", header, row.to_csv());
    insta::assert_snapshot!(rendered);
}

#[test]
fn ndjson_export_snapshot() {
    let row = ExportRow {
        id: "item_1".to_string(),
        name: "example".to_string(),
        created_at: "2024-01-01T00:00:00Z".to_string(),
    };
    let rendered = ndjson_row(&row);
    insta::assert_snapshot!(rendered);
}

fn error_parts(err: ApiError) -> (StatusCode, serde_json::Value) {
    let response = err.into_response();
    let status = response.status();
    let body = futures::executor::block_on(async {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("error body should be readable");
        serde_json::from_slice(&bytes).expect("error body should be JSON")
    });
    (status, body)
}
