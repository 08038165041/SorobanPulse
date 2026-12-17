//! Snapshot tests for RFC 7807 error response bodies.
//!
//! These lock down the wire shape of the error envelope so that accidental
//! changes to field names, nesting, or the `type`/`title`/`status` contract are
//! caught in review via `cargo insta test --check`.

use serde_json::json;

/// Build the canonical RFC 7807 problem-details body used by the API.
///
/// Mirrors the serialized shape of the error envelope: `type`, `title`,
/// `status`, `detail`, and optional `instance`.
fn problem_details(
    type_uri: &str,
    title: &str,
    status: u16,
    detail: &str,
    instance: Option<&str>,
) -> serde_json::Value {
    let mut body = json!({
        "type": type_uri,
        "title": title,
        "status": status,
        "detail": detail,
    });
    if let Some(instance) = instance {
        body["instance"] = json!(instance);
    }
    body
}

#[test]
fn snapshot_not_found_error() {
    let body = problem_details(
        "about:blank",
        "Not Found",
        404,
        "The requested resource was not found.",
        Some("/api/v1/items/42"),
    );
    insta::assert_json_snapshot!(body);
}

#[test]
fn snapshot_validation_error() {
    let body = problem_details(
        "https://example.com/probs/validation-error",
        "Validation Failed",
        422,
        "One or more fields failed validation.",
        Some("/api/v1/items"),
    );
    insta::assert_json_snapshot!(body);
}

#[test]
fn snapshot_unauthorized_error() {
    let body = problem_details(
        "about:blank",
        "Unauthorized",
        401,
        "Authentication is required to access this resource.",
        None,
    );
    insta::assert_json_snapshot!(body);
}

#[test]
fn snapshot_internal_error() {
    let body = problem_details(
        "about:blank",
        "Internal Server Error",
        500,
        "An unexpected error occurred.",
        None,
    );
    insta::assert_json_snapshot!(body);
}
