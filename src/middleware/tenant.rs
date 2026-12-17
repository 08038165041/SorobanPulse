//! Middleware for extracting and validating tenant context from requests.
//!
//! Tenant resolution here is purely header-based and never touches stored
//! credentials. API-key authentication (including SaaS tenant keys) is handled
//! exclusively by the auth middleware against the unified, hashed `api_keys`
//! table; raw keys are never read from or forwarded by this module.

use axum::{
    async_trait,
    extract::{FromRequestParts, Request},
    middleware::Next,
    response::Response,
};
use http::{request::Parts, HeaderName, HeaderValue};
use crate::multi_tenancy::TenantContext;

const TENANT_HEADER: &str = "x-tenant-id";
const USER_HEADER: &str = "x-user-id";
const REQUEST_ID_HEADER: &str = "x-request-id";

/// Maximum accepted length for a caller-supplied request ID. Longer values are
/// ignored so untrusted input cannot bloat logs or response headers.
const MAX_REQUEST_ID_LEN: usize = 128;

/// Normalize an untrusted request ID header value.
///
/// Returns `None` when the value is empty, too long, or contains characters
/// that are unsafe to echo back in headers or logs (control characters,
/// whitespace, or non-ASCII bytes). This keeps secrets and injected content
/// out of downstream logs while preserving opaque, well-formed IDs.
fn sanitize_request_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_REQUEST_ID_LEN {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        return None;
    }
    Some(trimmed.to_string())
}

/// Extract a sanitized request ID from request headers, if present.
fn request_id_from_headers(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get(REQUEST_ID_HEADER)
        .and_then(|h| h.to_str().ok())
        .and_then(sanitize_request_id)
}

/// Attach the request ID to a response so streamed and non-streamed responses
/// carry the same correlation identifier back to the caller.
fn attach_request_id(response: &mut Response, request_id: Option<&str>) {
    if let Some(id) = request_id {
        if let Ok(value) = HeaderValue::from_str(id) {
            response
                .headers_mut()
                .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
        }
    }
}

/// Extractor for tenant context from request headers
#[derive(Debug, Clone)]
pub struct TenantExtractor(pub TenantContext);

#[async_trait]
impl<S> FromRequestParts<S> for TenantExtractor
where
    S: Send + Sync,
{
    type Rejection = String;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let tenant_header = parts
            .headers
            .get(TENANT_HEADER)
            .and_then(|h| h.to_str().ok());

        let user_header = parts
            .headers
            .get(USER_HEADER)
            .and_then(|h| h.to_str().ok())
            .map(|s| s.to_string());

        let mut ctx = TenantContext::from_header(tenant_header);
        if let Some(user_id) = user_header {
            ctx = ctx.with_user(user_id);
        }
        if let Some(request_id) = request_id_from_headers(&parts.headers) {
            ctx = ctx.with_request_id(request_id);
        }

        Ok(TenantExtractor(ctx))
    }
}

/// Middleware that extracts tenant context and validates access
pub async fn tenant_context_middleware(
    request: Request,
    next: Next,
) -> Result<Response, String> {
    let (mut parts, body) = request.into_parts();

    let tenant_header = parts
        .headers
        .get(TENANT_HEADER)
        .and_then(|h| h.to_str().ok());

    let request_id = request_id_from_headers(&parts.headers);

    // Normalize the request ID in the forwarded request so downstream handlers
    // and streamed responses observe the same sanitized value. Invalid values
    // are dropped rather than forwarded.
    match request_id.as_deref() {
        Some(id) => {
            if let Ok(value) = HeaderValue::from_str(id) {
                parts
                    .headers
                    .insert(HeaderName::from_static(REQUEST_ID_HEADER), value);
            }
        }
        None => {
            parts.headers.remove(REQUEST_ID_HEADER);
        }
    }

    let _ctx = TenantContext::from_header(tenant_header);

    let request = Request::from_parts(parts, body);
    let mut response = next.run(request).await;

    // Propagate the request ID onto the response headers. This applies to
    // streamed bodies as well, since headers are sent before the body stream.
    attach_request_id(&mut response, request_id.as_deref());

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_header_parsing() {
        let ctx = TenantContext::from_header(Some("test-tenant"));
        assert_eq!(ctx.tenant_id.as_str(), "test-tenant");
    }

    #[test]
    fn default_tenant_when_no_header() {
        let ctx = TenantContext::from_header(None);
        assert!(ctx.tenant_id.is_default());
    }

    #[test]
    fn sanitize_request_id_accepts_well_formed_values() {
        assert_eq!(
            sanitize_request_id("req-123_abc.def:456"),
            Some("req-123_abc.def:456".to_string())
        );
        assert_eq!(
            sanitize_request_id("  req-123  "),
            Some("req-123".to_string())
        );
    }

    #[test]
    fn sanitize_request_id_rejects_untrusted_values() {
        assert_eq!(sanitize_request_id(""), None);
        assert_eq!(sanitize_request_id("   "), None);
        assert_eq!(sanitize_request_id("bad value"), None);
        assert_eq!(sanitize_request_id("bad\r\nvalue"), None);
        assert_eq!(sanitize_request_id("bad\u{00e9}value"), None);
        let too_long = "a".repeat(MAX_REQUEST_ID_LEN + 1);
        assert_eq!(sanitize_request_id(&too_long), None);
    }

    #[test]
    fn request_id_extracted_from_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            HeaderName::from_static(REQUEST_ID_HEADER),
            HeaderValue::from_static("req-abc-123"),
        );
        assert_eq!(
            request_id_from_headers(&headers),
            Some("req-abc-123".to_string())
        );
    }

    #[test]
    fn invalid_request_id_header_is_ignored() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            HeaderName::from_static(REQUEST_ID_HEADER),
            HeaderValue::from_static("bad value"),
        );
        assert_eq!(request_id_from_headers(&headers), None);
    }

    #[test]
    fn attach_request_id_sets_response_header() {
        let mut response = Response::new(axum::body::Body::empty());
        attach_request_id(&mut response, Some("req-xyz"));
        assert_eq!(
            response
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|h| h.to_str().ok()),
            Some("req-xyz")
        );
    }

    #[test]
    fn attach_request_id_noop_when_absent() {
        let mut response = Response::new(axum::body::Body::empty());
        attach_request_id(&mut response, None);
        assert!(response.headers().get(REQUEST_ID_HEADER).is_none());
    }

    #[tokio::test]
    async fn extractor_propagates_request_id_with_tenant_context() {
        let mut request = Request::builder()
            .header(TENANT_HEADER, "tenant-a")
            .header(REQUEST_ID_HEADER, "req-tenant-a")
            .body(axum::body::Body::empty())
            .unwrap();
        let (mut parts, _body) = request.into_parts();

        let TenantExtractor(ctx) = TenantExtractor::from_request_parts(&mut parts, &())
            .await
            .expect("extraction should succeed");

        assert_eq!(ctx.tenant_id.as_str(), "tenant-a");
        assert_eq!(ctx.request_id.as_deref(), Some("req-tenant-a"));
    }

    #[tokio::test]
    async fn extractor_ignores_invalid_request_id() {
        let mut request = Request::builder()
            .header(TENANT_HEADER, "tenant-a")
            .header(REQUEST_ID_HEADER, "bad value")
            .body(axum::body::Body::empty())
            .unwrap();
        let (mut parts, _body) = request.into_parts();

        let TenantExtractor(ctx) = TenantExtractor::from_request_parts(&mut parts, &())
            .await
            .expect("extraction should succeed");

        assert_eq!(ctx.tenant_id.as_str(), "tenant-a");
        assert!(ctx.request_id.is_none());
    }

    #[tokio::test]
    async fn middleware_propagates_request_id_to_streamed_response() {
        use axum::body::Body;
        use axum::routing::get;
        use axum::Router;
        use tower::ServiceExt;

        async fn stream_handler() -> Response {
            let stream = futures::stream::iter(vec![Ok::<_, std::io::Error>("chunk")]);
            Response::new(Body::from_stream(stream))
        }

        let app = Router::new()
            .route("/stream", get(stream_handler))
            .layer(axum::middleware::from_fn(tenant_context_middleware));

        let request = Request::builder()
            .uri("/stream")
            .header(TENANT_HEADER, "tenant-a")
            .header(REQUEST_ID_HEADER, "req-stream-1")
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.expect("request should succeed");

        assert_eq!(
            response
                .headers()
                .get(REQUEST_ID_HEADER)
                .and_then(|h| h.to_str().ok()),
            Some("req-stream-1")
        );
    }

    #[tokio::test]
    async fn middleware_does_not_echo_invalid_request_id() {
        use axum::body::Body;
        use axum::routing::get;
        use axum::Router;
        use tower::ServiceExt;

        async fn ok_handler() -> &'static str {
            "ok"
        }

        let app = Router::new()
            .route("/ok", get(ok_handler))
            .layer(axum::middleware::from_fn(tenant_context_middleware));

        let request = Request::builder()
            .uri("/ok")
            .header(TENANT_HEADER, "tenant-a")
            .header(REQUEST_ID_HEADER, "bad value")
            .body(Body::empty())
            .unwrap();

        let response = app.oneshot(request).await.expect("request should succeed");

        assert!(response.headers().get(REQUEST_ID_HEADER).is_none());
    }
}
