/// Audit Logging Module for Sensitive Operations (Issue #568)
///
/// Provides comprehensive audit trail functionality for:
/// - DELETE operations
/// - Configuration changes
/// - Administrative API calls
/// - Authentication changes

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::net::IpAddr;
use tracing::{debug, error};

use crate::client_ip::ClientIp;

/// Severity levels for audit events
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditSeverity {
    Low,
    Info,
    Warning,
    Critical,
}

impl AuditSeverity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Low => "LOW",
            Self::Info => "INFO",
            Self::Warning => "WARNING",
            Self::Critical => "CRITICAL",
        }
    }
}

/// Event types for audit logging
#[derive(Clone, Debug)]
pub enum AuditEventType {
    Delete,
    ConfigChange,
    AdminApiCall,
    AuthChange,
    AccessControlChange,
    DataExport,
    Custom(String),
}

impl AuditEventType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Delete => "DELETE",
            Self::ConfigChange => "CONFIG_CHANGE",
            Self::AdminApiCall => "ADMIN_API_CALL",
            Self::AuthChange => "AUTH_CHANGE",
            Self::AccessControlChange => "ACCESS_CONTROL_CHANGE",
            Self::DataExport => "DATA_EXPORT",
            Self::Custom(s) => s,
        }
    }
}

/// Audit log entry
#[derive(Clone, Debug)]
pub struct AuditLogEntry {
    pub event_type: AuditEventType,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Option<String>,
    pub resource_description: Option<String>,
    pub request_path: Option<String>,
    pub request_method: Option<String>,
    pub query_params: Option<Value>,
    pub api_key_hash: Option<String>,
    pub user_email: Option<String>,
    pub user_id: Option<String>,
    pub ip_address: Option<IpAddr>,
    pub user_agent: Option<String>,
    pub changes: Option<Value>,
    pub old_value: Option<Value>,
    pub new_value: Option<Value>,
    pub status_code: Option<i32>,
    pub success: bool,
    pub error_message: Option<String>,
    pub created_by: Option<String>,
    pub severity: AuditSeverity,
}

impl AuditLogEntry {
    /// Create a new audit log entry
    pub fn new(event_type: AuditEventType, action: impl Into<String>, resource_type: impl Into<String>) -> Self {
        Self {
            event_type,
            action: action.into(),
            resource_type: resource_type.into(),
            resource_id: None,
            resource_description: None,
            request_path: None,
            request_method: None,
            query_params: None,
            api_key_hash: None,
            user_email: None,
            user_id: None,
            ip_address: None,
            user_agent: None,
            changes: None,
            old_value: None,
            new_value: None,
            status_code: None,
            success: true,
            error_message: None,
            created_by: None,
            severity: AuditSeverity::Info,
        }
    }

    /// Set the resource ID
    pub fn with_resource_id(mut self, id: impl Into<String>) -> Self {
        self.resource_id = Some(id.into());
        self
    }

    /// Set the resource description
    pub fn with_resource_description(mut self, desc: impl Into<String>) -> Self {
        self.resource_description = Some(desc.into());
        self
    }

    /// Set the request information
    pub fn with_request(mut self, path: impl Into<String>, method: impl Into<String>) -> Self {
        self.request_path = Some(path.into());
        self.request_method = Some(method.into());
        self
    }

    /// Set the API key (will be hashed)
    pub fn with_api_key(mut self, key: impl AsRef<str>) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(key.as_ref().as_bytes());
        self.api_key_hash = Some(format!("{:x}", hasher.finalize()));
        self
    }

    /// Set the user email
    pub fn with_user_email(mut self, email: impl Into<String>) -> Self {
        self.user_email = Some(email.into());
        self
    }

    /// Set the IP address
    pub fn with_ip_address(mut self, ip: IpAddr) -> Self {
        self.ip_address = Some(ip);
        self
    }

    /// Set the IP address from a verified [`ClientIp`] (Issue #1432).
    ///
    /// The IP recorded here is the one resolved by the centralised
    /// `ClientIp` extractor, which only honours forwarding headers when the
    /// TCP peer is a trusted proxy. Callers must never parse
    /// `X-Forwarded-For`/`Forwarded` themselves.
    pub fn with_client_ip(mut self, client_ip: &ClientIp) -> Self {
        self.ip_address = Some(client_ip.ip());
        self
    }

    /// Set the User-Agent header
    pub fn with_user_agent(mut self, agent: impl Into<String>) -> Self {
        self.user_agent = Some(agent.into());
        self
    }

    /// Set the changes (what changed and how)
    pub fn with_changes(mut self, changes: Value) -> Self {
        self.changes = Some(changes);
        self
    }

    /// Set old and new values (for before/after comparison)
    pub fn with_values(mut self, old: Option<Value>, new: Option<Value>) -> Self {
        self.old_value = old;
        self.new_value = new;
        self
    }

    /// Set the response status code
    pub fn with_status_code(mut self, code: i32) -> Self {
        self.status_code = Some(code);
        self
    }

    /// Mark as failed
    pub fn with_failure(mut self, message: impl Into<String>) -> Self {
        self.success = false;
        self.error_message = Some(message.into());
        self
    }

    /// Set the severity level
    pub fn with_severity(mut self, severity: AuditSeverity) -> Self {
        self.severity = severity;
        self
    }

    /// Set who created this log entry
    pub fn with_created_by(mut self, creator: impl Into<String>) -> Self {
        self.created_by = Some(creator.into());
        self
    }
}

/// Log an audit entry to the database
pub async fn log_audit(pool: &PgPool, entry: &AuditLogEntry) -> Result<String, sqlx::Error> {
    let id = uuid::Uuid::new_v4();

    sqlx::query(
        "INSERT INTO audit_logs (
            id, event_type, action, resource_type, resource_id, resource_description,
            request_path, request_method, query_params,
            api_key_hash, user_email, user_id, ip_address, user_agent,
            changes, old_value, new_value,
            status_code, success, error_message,
            created_by, severity
        ) VALUES (
            $1, $2, $3, $4, $5, $6,
            $7, $8, $9,
            $10, $11, $12, $13, $14,
            $15, $16, $17,
            $18, $19, $20,
            $21, $22
        )",
    )
    .bind(id)
    .bind(entry.event_type.as_str())
    .bind(&entry.action)
    .bind(&entry.resource_type)
    .bind(&entry.resource_id)
    .bind(&entry.resource_description)
    .bind(&entry.request_path)
    .bind(&entry.request_method)
    .bind(&entry.query_params)
    .bind(&entry.api_key_hash)
    .bind(&entry.user_email)
    .bind(&entry.user_id)
    .bind(&entry.ip_address.map(|ip| ip.to_string()))
    .bind(&entry.user_agent)
    .bind(&entry.changes)
    .bind(&entry.old_value)
    .bind(&entry.new_value)
    .bind(entry.status_code)
    .bind(entry.success)
    .bind(&entry.error_message)
    .bind(&entry.created_by)
    .bind(entry.severity.as_str())
    .execute(pool)
    .await?;

    debug!(
        event_type = entry.event_type.as_str(),
        action = %entry.action,
        resource = %entry.resource_type,
        id = %id,
        "Audit log entry created"
    );

    Ok(id.to_string())
}

/// Query audit logs with optional filters
#[derive(Clone, Debug, Default)]
pub struct AuditLogQuery {
    pub event_type: Option<String>,
    pub resource_type: Option<String>,
    pub user_email: Option<String>,
    pub api_key_hash: Option<String>,
    pub severity: Option<String>,
    pub success_only: Option<bool>,
    pub from_date: Option<DateTime<Utc>>,
    pub to_date: Option<DateTime<Utc>>,
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

impl AuditLogQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_event_type(mut self, event_type: impl Into<String>) -> Self {
        self.event_type = Some(event_type.into());
        self
    }

    pub fn with_resource_type(mut self, resource_type: impl Into<String>) -> Self {
        self.resource_type = Some(resource_type.into());
        self
    }

    pub fn with_user_email(mut self, email: impl Into<String>) -> Self {
        self.user_email = Some(email.into());
        self
    }

    pub fn with_severity(mut self, severity: impl Into<String>) -> Self {
        self.severity = Some(severity.into());
        self
    }

    pub fn with_date_range(mut self, from: DateTime<Utc>, to: DateTime<Utc>) -> Self {
        self.from_date = Some(from);
        self.to_date = Some(to);
        self
    }

    pub fn with_pagination(mut self, limit: i64, offset: i64) -> Self {
        self.limit = Some(limit);
        self.offset = Some(offset);
        self
    }
}

/// Default bounded retention window for audit-log queries (days).
pub const DEFAULT_AUDIT_LOG_RETENTION_DAYS: u32 = 90;
/// Default maximum page size for audit-log queries.
pub const DEFAULT_AUDIT_LOG_MAX_PAGE_SIZE: i64 = 500;
/// Default maximum legacy offset for audit-log queries.
pub const DEFAULT_AUDIT_LOG_MAX_OFFSET: i64 = 10_000;

/// Operator-configured bounds for audit-log retention and pagination (Issue #1760).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuditQueryBoundsConfig {
    pub retention_days: u32,
    pub max_page_size: i64,
    pub max_offset: i64,
}

impl Default for AuditQueryBoundsConfig {
    fn default() -> Self {
        Self {
            retention_days: DEFAULT_AUDIT_LOG_RETENTION_DAYS,
            max_page_size: DEFAULT_AUDIT_LOG_MAX_PAGE_SIZE,
            max_offset: DEFAULT_AUDIT_LOG_MAX_OFFSET,
        }
    }
}

impl AuditQueryBoundsConfig {
    pub fn from_config(config: &crate::config::Config) -> Self {
        Self {
            retention_days: config.audit_log_retention_days.clamp(1, 3650),
            max_page_size: config.audit_log_max_page_size.clamp(1, 1000),
            max_offset: config.audit_log_max_offset.clamp(0, 100_000),
        }
    }
}

/// Validated, bounded retention and pagination parameters for an audit-log query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolvedAuditQueryBounds {
    /// Effective inclusive lower timestamp bound (never older than `retention_cutoff`).
    pub effective_from: DateTime<Utc>,
    /// Optional inclusive upper timestamp bound.
    pub to: Option<DateTime<Utc>>,
    /// Earliest timestamp accessible under the configured retention window.
    pub retention_cutoff: DateTime<Utc>,
    /// Configured retention window in days.
    pub retention_days: u32,
    /// `true` when the caller supplied a `from` earlier than `retention_cutoff` and it was clamped.
    pub retention_clamped: bool,
    /// Validated page size (`1..=max_page_size`).
    pub limit: i64,
    /// Validated offset (`0..=max_offset`), guaranteed `0` when a cursor is present.
    pub offset: i64,
}

/// Validate and resolve bounded retention and pagination parameters for audit-log queries.
pub fn resolve_audit_query_bounds(
    now: DateTime<Utc>,
    from: Option<DateTime<Utc>>,
    to: Option<DateTime<Utc>>,
    limit: Option<i64>,
    offset: Option<i64>,
    has_cursor: bool,
    cfg: &AuditQueryBoundsConfig,
) -> Result<ResolvedAuditQueryBounds, crate::error::AppError> {
    let retention_days = cfg.retention_days.clamp(1, 3650);
    let max_page_size = cfg.max_page_size.clamp(1, 1000);
    let max_offset = cfg.max_offset.clamp(0, 100_000);
    let retention_cutoff = now - chrono::Duration::days(i64::from(retention_days));

    if let Some(l) = limit {
        if l < 1 {
            return Err(crate::error::AppError::validation(
                "'limit' must be >= 1",
            ));
        }
    }
    let resolved_limit = limit.unwrap_or(100).min(max_page_size);

    let resolved_offset = match offset {
        Some(o) if o < 0 => {
            return Err(crate::error::AppError::validation(
                "'offset' must be >= 0",
            ));
        }
        Some(o) if o > max_offset => {
            return Err(crate::error::AppError::validation(format!(
                "'offset' cannot exceed {max_offset}; use 'cursor' for deep pagination"
            )));
        }
        Some(o) => o,
        None => 0,
    };

    if has_cursor && resolved_offset > 0 {
        return Err(crate::error::AppError::validation(
            "cannot combine 'cursor' with a non-zero 'offset'",
        ));
    }

    if let (Some(f), Some(t)) = (from, to) {
        if f >= t {
            return Err(crate::error::AppError::validation(
                "'from' must be before 'to'",
            ));
        }
    }

    if let Some(t) = to {
        if t < retention_cutoff {
            return Err(crate::error::AppError::validation(format!(
                "'to' precedes the audit-log retention cutoff ({})",
                retention_cutoff.to_rfc3339()
            )));
        }
    }

    let (effective_from, retention_clamped) = match from {
        Some(f) if f < retention_cutoff => (retention_cutoff, true),
        Some(f) => (f, false),
        None => (retention_cutoff, false),
    };

    if let Some(t) = to {
        if effective_from >= t {
            return Err(crate::error::AppError::validation(
                "'from' must be before 'to'",
            ));
        }
    }

    Ok(ResolvedAuditQueryBounds {
        effective_from,
        to,
        retention_cutoff,
        retention_days,
        retention_clamped,
        limit: resolved_limit,
        offset: resolved_offset,
    })
}

/// Query audit logs from the database with bounded retention and pagination.
pub async fn query_audit_logs(
    pool: &PgPool,
    query: &AuditLogQuery,
) -> Result<Vec<serde_json::Value>, sqlx::Error> {
    let bounds = resolve_audit_query_bounds(
        Utc::now(),
        query.from_date,
        query.to_date,
        query.limit,
        query.offset,
        false,
        &AuditQueryBoundsConfig::default(),
    )
    .unwrap_or_else(|_| {
        let cutoff = Utc::now() - chrono::Duration::days(i64::from(DEFAULT_AUDIT_LOG_RETENTION_DAYS));
        ResolvedAuditQueryBounds {
            effective_from: cutoff,
            to: query.to_date,
            retention_cutoff: cutoff,
            retention_days: DEFAULT_AUDIT_LOG_RETENTION_DAYS,
            retention_clamped: true,
            limit: query.limit.unwrap_or(100).clamp(1, DEFAULT_AUDIT_LOG_MAX_PAGE_SIZE),
            offset: query.offset.unwrap_or(0).clamp(0, DEFAULT_AUDIT_LOG_MAX_OFFSET),
        }
    });

    let mut qb = sqlx::QueryBuilder::<sqlx::Postgres>::new(
        "SELECT to_jsonb(a.*) FROM audit_logs a WHERE (a.expires_at IS NULL OR a.expires_at > NOW()) AND a.created_at >= ",
    );
    qb.push_bind(bounds.effective_from);

    if let Some(to_date) = bounds.to {
        qb.push(" AND a.created_at <= ").push_bind(to_date);
    }
    if let Some(event_type) = &query.event_type {
        qb.push(" AND a.event_type = ").push_bind(event_type);
    }
    if let Some(resource_type) = &query.resource_type {
        qb.push(" AND a.resource_type = ").push_bind(resource_type);
    }
    if let Some(user_email) = &query.user_email {
        qb.push(" AND a.user_email = ").push_bind(user_email);
    }
    if let Some(api_key_hash) = &query.api_key_hash {
        qb.push(" AND a.api_key_hash = ").push_bind(api_key_hash);
    }
    if let Some(severity) = &query.severity {
        qb.push(" AND a.severity = ").push_bind(severity);
    }
    if query.success_only == Some(true) {
        qb.push(" AND a.success = true");
    }

    qb.push(" ORDER BY a.created_at DESC, a.id DESC LIMIT ")
        .push_bind(bounds.limit)
        .push(" OFFSET ")
        .push_bind(bounds.offset);

    let rows = qb
        .build_query_scalar::<serde_json::Value>()
        .fetch_all(pool)
        .await?;

    Ok(rows)
}

/// Convenience helper: log a simple event by action name and optional detail.
///
/// This is a lightweight wrapper around [`log_audit`] for callsites that only
/// need to record an action string without building a full [`AuditLogEntry`].
/// Failures are silently ignored (the result is only used for diagnostics) so
/// callers should not rely on the return value for control flow.
pub async fn log_event(pool: &PgPool, action: &str, detail: Option<&str>) -> Result<String, sqlx::Error> {
    let entry = AuditLogEntry::new(AuditEventType::AdminApiCall, action, "system")
        .with_resource_description(detail.unwrap_or(action));
    log_audit(pool, &entry).await
}

/// Clean up expired audit logs (run periodically)
pub async fn cleanup_expired_audit_logs(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let result = sqlx::query("SELECT cleanup_expired_audit_logs()")
        .execute(pool)
        .await?;

    debug!(
        rows_deleted = result.rows_affected(),
        "Cleaned up expired audit logs"
    );

    Ok(result.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_audit_log_entry_builder() {
        let entry = AuditLogEntry::new(AuditEventType::Delete, "DELETE_SCHEMA", "schema")
            .with_resource_id("schema_123")
            .with_severity(AuditSeverity::Critical);

        assert_eq!(entry.action, "DELETE_SCHEMA");
        assert_eq!(entry.resource_type, "schema");
        assert_eq!(entry.resource_id, Some("schema_123".to_string()));
        assert_eq!(entry.severity, AuditSeverity::Critical);
    }

    #[test]
    fn test_severity_as_str() {
        assert_eq!(AuditSeverity::Low.as_str(), "LOW");
        assert_eq!(AuditSeverity::Critical.as_str(), "CRITICAL");
    }

    #[test]
    fn test_api_key_hashing() {
        let entry1 = AuditLogEntry::new(AuditEventType::Delete, "TEST", "test")
            .with_api_key("my_secret_key");
        let entry2 = AuditLogEntry::new(AuditEventType::Delete, "TEST", "test")
            .with_api_key("my_secret_key");

        assert_eq!(entry1.api_key_hash, entry2.api_key_hash);
    }

    #[test]
    fn test_with_client_ip_records_resolved_ip() {
        let client_ip = ClientIp::from_peer("203.0.113.7".parse().unwrap());
        let entry = AuditLogEntry::new(AuditEventType::Delete, "DELETE_SCHEMA", "schema")
            .with_client_ip(&client_ip);

        assert_eq!(entry.ip_address, Some("203.0.113.7".parse().unwrap()));
    }

    #[test]
    fn resolve_bounds_defaults_from_to_retention_cutoff() {
        let now = Utc::now();
        let cfg = AuditQueryBoundsConfig {
            retention_days: 30,
            max_page_size: 250,
            max_offset: 5_000,
        };
        let bounds = resolve_audit_query_bounds(now, None, None, None, None, false, &cfg)
            .expect("default bounds should succeed");

        assert_eq!(bounds.retention_days, 30);
        assert_eq!(bounds.effective_from, now - chrono::Duration::days(30));
        assert!(!bounds.retention_clamped);
        assert_eq!(bounds.limit, 100);
        assert_eq!(bounds.offset, 0);
    }

    #[test]
    fn resolve_bounds_clamps_from_older_than_retention() {
        let now = Utc::now();
        let cfg = AuditQueryBoundsConfig {
            retention_days: 90,
            max_page_size: 500,
            max_offset: 10_000,
        };
        let old_from = now - chrono::Duration::days(365);
        let bounds = resolve_audit_query_bounds(now, Some(old_from), None, Some(1000), None, false, &cfg)
            .expect("old from should clamp cleanly");

        assert!(bounds.retention_clamped);
        assert_eq!(bounds.effective_from, bounds.retention_cutoff);
        assert_eq!(bounds.limit, 500);
    }

    #[test]
    fn resolve_bounds_rejects_to_before_retention_and_invalid_pagination() {
        let now = Utc::now();
        let cfg = AuditQueryBoundsConfig::default();

        // 'to' older than retention cutoff
        let old_to = now - chrono::Duration::days(120);
        assert!(resolve_audit_query_bounds(now, None, Some(old_to), None, None, false, &cfg).is_err());

        // limit <= 0
        assert!(resolve_audit_query_bounds(now, None, None, Some(0), None, false, &cfg).is_err());
        assert!(resolve_audit_query_bounds(now, None, None, Some(-5), None, false, &cfg).is_err());

        // offset < 0 or > max_offset
        assert!(resolve_audit_query_bounds(now, None, None, None, Some(-1), false, &cfg).is_err());
        assert!(resolve_audit_query_bounds(now, None, None, None, Some(10_001), false, &cfg).is_err());

        // cursor + non-zero offset
        assert!(resolve_audit_query_bounds(now, None, None, None, Some(10), true, &cfg).is_err());

        // cursor + offset 0 is allowed
        assert!(resolve_audit_query_bounds(now, None, None, Some(50), Some(0), true, &cfg).is_ok());
    }
}
