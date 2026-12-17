//! Dashboard module.
//!
//! The dashboard is served as static assets and is intentionally exempt from
//! API-key authentication (see `crate::middleware::auth::is_public_path`).
//! This module exposes the canonical list of dashboard paths so that the auth
//! middleware and the OpenAPI documentation stay in sync.

/// Path prefixes that belong to the dashboard UI.
///
/// Any request whose path starts with one of these prefixes is treated as a
/// dashboard request and is exempt from API-key authentication.
pub const DASHBOARD_PATH_PREFIXES: &[&str] = &["/dashboard", "/assets", "/favicon.ico"];

/// Returns `true` if `path` is a dashboard path that should bypass API-key
/// authentication.
///
/// This is the single source of truth used by
/// `crate::middleware::auth::is_public_path` and by the OpenAPI security
/// documentation, so the public-path list cannot drift between the two.
pub fn is_dashboard_path(path: &str) -> bool {
    DASHBOARD_PATH_PREFIXES
        .iter()
        .any(|prefix| path == *prefix || path.starts_with(&format!("{prefix}/")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dashboard_paths_are_recognized() {
        assert!(is_dashboard_path("/dashboard"));
        assert!(is_dashboard_path("/dashboard/"));
        assert!(is_dashboard_path("/dashboard/settings"));
        assert!(is_dashboard_path("/assets/app.js"));
        assert!(is_dashboard_path("/favicon.ico"));
    }

    #[test]
    fn non_dashboard_paths_are_not_recognized() {
        assert!(!is_dashboard_path("/v1/meta"));
        assert!(!is_dashboard_path("/health"));
        assert!(!is_dashboard_path("/dashboardish"));
    }
}
