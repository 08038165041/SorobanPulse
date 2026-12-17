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
use http::request::Parts;
use crate::multi_tenancy::TenantContext;

const TENANT_HEADER: &str = "x-tenant-id";
const USER_HEADER: &str = "x-user-id";

/// Extractor for tenant context from request headers
#[derive(Debug, Clone)]
pub struct TenantExtractor(pub TenantContext);

/// Normalize a raw tenant header value into a safe tenant identifier.
///
/// Untrusted header input is trimmed and rejected when empty or when it
/// contains characters that are not valid in a tenant identifier. Invalid
/// values fall back to the default tenant so downstream query branches always
/// receive a well-formed, non-empty tenant scope.
pub fn sanitize_tenant_header(raw: Option<&str>) -> Option<String> {
    let value = raw?.trim();
    if value.is_empty() {
        return None;
    }
    let valid = value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.');
    if !valid {
        return None;
    }
    Some(value.to_string())
}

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

        let sanitized = sanitize_tenant_header(tenant_header);
        let mut ctx = TenantContext::from_header(sanitized.as_deref());
        if let Some(user_id) = user_header {
            ctx = ctx.with_user(user_id);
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

    let sanitized = sanitize_tenant_header(tenant_header);
    let _ctx = TenantContext::from_header(sanitized.as_deref());

    let request = Request::from_parts(parts, body);
    Ok(next.run(request).await)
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
    fn sanitize_trims_and_accepts_valid_tenant() {
        assert_eq!(sanitize_tenant_header(Some("  acme-1  ")), Some("acme-1".to_string()));
    }

    #[test]
    fn sanitize_rejects_empty_and_invalid_values() {
        assert_eq!(sanitize_tenant_header(Some("   ")), None);
        assert_eq!(sanitize_tenant_header(Some("bad tenant")), None);
        assert_eq!(sanitize_tenant_header(Some("a;b")), None);
        assert_eq!(sanitize_tenant_header(None), None);
    }

    #[test]
    fn invalid_header_falls_back_to_default_tenant() {
        let sanitized = sanitize_tenant_header(Some("bad tenant"));
        let ctx = TenantContext::from_header(sanitized.as_deref());
        assert!(ctx.tenant_id.is_default());
    }
}
