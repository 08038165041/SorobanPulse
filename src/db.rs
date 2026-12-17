//! Schema migrations and per-query timeout helpers. Pool construction lives
//! in [`crate::db_pool`] (issue #1244).

use sqlx::PgPool;
use tracing::{info, info_span, Instrument};
use crate::advisory_lock::{AdvisoryLock, AdvisoryLockConfig};

/// Per-endpoint query timeout configuration (in milliseconds)
pub struct QueryTimeouts {
    pub fast_lookup: u64,     // Simple lookups by ID/hash (e.g., 1000ms)
    pub standard_query: u64,  // Standard paginated queries (e.g., 5000ms)
    pub expensive_query: u64, // Expensive queries like COUNT(*) (e.g., 10000ms)
}

impl Default for QueryTimeouts {
    fn default() -> Self {
        Self {
            fast_lookup: 1000,
            standard_query: 5000,
            expensive_query: 10000,
        }
    }
}

/// Helper to set per-query timeout using SET LOCAL statement_timeout
/// This should be called at the beginning of a transaction.
///
/// # Pooled-connection safety
///
/// Session-level `SET` must never be used on connections acquired from the
/// shared pool: it persists for the life of the connection and leaks into
/// whichever unrelated request checks the connection out next (issue #1438).
/// Always scope planner/runtime settings with `SET LOCAL` inside an explicit
/// transaction, or use `set_config(name, value, true)` with bound parameters.
/// As defense in depth, the pool is built with an `after_release` hook that
/// resets any leaked session state (see [`crate::db_pool`]).
pub async fn set_query_timeout(
    conn: &mut sqlx::PgConnection,
    timeout_ms: u64,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!("SET LOCAL statement_timeout = '{timeout_ms}ms'"))
        .execute(&mut *conn)
        .await
        .map(|_| ())
}

/// Redact potentially sensitive details (credentials, connection strings) from
/// error messages before they are written to logs.
fn sanitize_error(message: &str) -> String {
    let mut out = message.to_string();
    // Strip anything that looks like a URL with embedded credentials.
    if let Some(start) = out.find("://") {
        let prefix_start = out[..start]
            .rfind(|c: char| c.is_whitespace() || c == '"' || c == '\'')
            .map(|i| i + 1)
            .unwrap_or(0);
        let end = out[start..]
            .find(|c: char| c.is_whitespace() || c == '"' || c == '\'')
            .map(|i| start + i)
            .unwrap_or(out.len());
        out.replace_range(prefix_start..end, "<redacted>");
    }
    // Redact common password key/value patterns.
    for key in ["password=", "password:", "pwd="] {
        let mut search_from = 0;
        while let Some(idx) = out[search_from..].to_lowercase().find(key) {
            let abs = search_from + idx;
            let value_start = abs + key.len();
            let value_end = out[value_start..]
                .find(|c: char| c.is_whitespace() || c == ';' || c == ',' || c == '"' || c == '\'')
                .map(|i| value_start + i)
                .unwrap_or(out.len());
            out.replace_range(value_start..value_end, "<redacted>");
            search_from = value_start + "<redacted>".len();
        }
    }
    out
}

/// Runs migrations under a Postgres session-level advisory lock so that
/// concurrent replicas starting simultaneously do not race each other.
/// The lock is always released — even if migration fails.
/// Returns the number of migrations applied.
///
/// Any migration failure is propagated as an error so callers (e.g. startup)
/// abort rather than continue with a partial schema (issue #1724).
pub async fn run_migrations(pool: &PgPool) -> Result<usize, sqlx::migrate::MigrateError> {
    const MIGRATION_LOCK_ID: i64 = 0xD0C0_1234_i64; // arbitrary stable key

    async move {
        let mut conn = pool
            .acquire()
            .await
            .map_err(sqlx::migrate::MigrateError::from)?;

        // Use the new AdvisoryLock with improved error handling and metrics
        let config = AdvisoryLockConfig {
            acquire_timeout_ms: 30000,
            lock_timeout_ms: 5000,
            max_retries: 3,
        };
        let lock = AdvisoryLock::with_config(MIGRATION_LOCK_ID, config);

        // Validate connection before acquiring lock
        lock.validate_connection(&mut conn)
            .await
            .map_err(|e| {
                tracing::error!(error = %sanitize_error(&e.to_string()), "Migration connection validation failed");
                sqlx::Error::Configuration(format!("Connection validation failed: {}", e).into())
            })?;

        // Acquire the advisory lock with retry logic
        let lock_guard = lock
            .acquire(&mut conn)
            .await
            .map_err(|e| {
                tracing::error!(error = %sanitize_error(&e.to_string()), "Migration advisory lock acquisition failed");
                sqlx::Error::Configuration(format!("Advisory lock acquisition failed: {}", e).into())
            })?;

        // Record which migrations are already applied before running, so we can
        // identify exactly which ones this run applies.
        let before: Vec<(i64,)> =
            sqlx::query_as("SELECT version FROM _sqlx_migrations WHERE success = true")
                .fetch_all(&mut *conn)
                .await
                .unwrap_or_default();
        let before_versions: std::collections::HashSet<i64> =
            before.iter().map(|(v,)| *v).collect();

        let result = sqlx::migrate!("./migrations").run(&mut *conn).await;

        // Query the full migration ledger after running so we can log the
        // version, description, and execution time of each newly applied one.
        // execution_time is stored in nanoseconds by sqlx.
        let after: Vec<(i64, String, i64)> = sqlx::query_as(
            "SELECT version, description, execution_time \
             FROM _sqlx_migrations WHERE success = true ORDER BY version",
        )
        .fetch_all(&mut *conn)
        .await
        .unwrap_or_default();

        // Always release — ignore unlock errors so the migration result is returned.
        let _ = lock.release(&mut conn, lock_guard).await;

        if let Err(err) = result {
            // Surface the failure with a sanitized message (no connection
            // strings or credentials) so startup aborts instead of continuing
            // with a partially migrated schema (issue #1724).
            tracing::error!(
                error = %sanitize_error(&err.to_string()),
                "Database migration failed; aborting startup"
            );
            return Err(err);
        }

        let newly_applied: Vec<&(i64, String, i64)> = after
            .iter()
            .filter(|(version, _, _)| !before_versions.contains(version))
            .collect();

        if newly_applied.is_empty() {
            info!("No migrations to apply — schema is up to date");
        } else {
            for (version, description, execution_time_ns) in &newly_applied {
                let execution_time_ms = (*execution_time_ns as f64) / 1_000_000.0;
                info!(
                    version = version,
                    description = description.as_str(),
                    execution_time_ms = execution_time_ms,
                    "Applied migration"
                );
            }
            info!(count = newly_applied.len(), "Migrations applied");
        }

        // Emit metrics: count of migrations applied this run, and the highest
        // applied version currently in the schema.
        crate::metrics::record_migrations_applied(newly_applied.len() as u64);
        if let Some((max_version, _, _)) = after.iter().max_by_key(|(v, _, _)| *v) {
            crate::metrics::set_last_migration_version(*max_version);
        }

        Ok(newly_applied.len())
    }
    .instrument(info_span!("db.run_migrations"))
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test]
    async fn run_migrations_returns_nonnegative_count(pool: PgPool) {
        // sqlx::test already runs migrations; calling again should return 0 (nothing new).
        let count = run_migrations(&pool)
            .await
            .expect("migrations must succeed");
        assert_eq!(
            count, 0,
            "re-running migrations on an up-to-date schema should apply 0"
        );
    }

    #[sqlx::test(migrations = false)]
    async fn run_migrations_on_fresh_db_returns_positive_count(pool: PgPool) {
        let count = run_migrations(&pool)
            .await
            .expect("migrations must succeed");
        assert!(count > 0, "fresh database should have migrations applied");
    }

    #[sqlx::test(migrations = false)]
    async fn run_migrations_logs_each_applied_then_reports_none_on_rerun(pool: PgPool) {
        // First run on a fresh DB applies every migration and logs each one.
        let first = run_migrations(&pool)
            .await
            .expect("first migration run must succeed");
        assert!(first > 0, "fresh database should apply migrations");

        // Second run finds the schema up to date: nothing new is applied and the
        // "No migrations to apply" branch is taken.
        let second = run_migrations(&pool)
            .await
            .expect("second migration run must succeed");
        assert_eq!(
            second, 0,
            "re-running on an up-to-date schema should apply 0 migrations"
        );

        // The highest applied version should be queryable from the ledger.
        let max_version: i64 =
            sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations WHERE success = true")
                .fetch_one(&pool)
                .await
                .expect("ledger query must succeed");
        assert!(max_version > 0, "a positive max migration version is expected");
    }

    #[test]
    fn sanitize_error_redacts_credentials_and_connection_strings() {
        let msg = "error connecting to postgres://user:supersecret@db.internal:5432/app failed";
        let sanitized = sanitize_error(msg);
        assert!(!sanitized.contains("supersecret"), "password must be redacted");
        assert!(sanitized.contains("<redacted>"));
        assert!(sanitized.contains("failed"));

        let kv = "connection failed password=hunter2 host=db";
        let sanitized_kv = sanitize_error(kv);
        assert!(!sanitized_kv.contains("hunter2"));
        assert!(sanitized_kv.contains("host=db"));

        // Plain messages without secrets are preserved.
        assert_eq!(sanitize_error("syntax error at or near \"foo\""), "syntax error at or near \"foo\"");
    }

    #[sqlx::test(migrations = false)]
    async fn run_migrations_surfaces_failure_instead_of_partial_schema(pool: PgPool) {
        // Simulate a previously failed migration recorded in the ledger: sqlx
        // refuses to continue and reports a VersionMismatch/Dirty error, which
        // must be propagated rather than swallowed.
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS _sqlx_migrations ( \
                version BIGINT PRIMARY KEY, \
                description TEXT NOT NULL, \
                installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), \
                success BOOLEAN NOT NULL, \
                checksum BYTEA NOT NULL, \
                execution_time BIGINT NOT NULL \
            )",
        )
        .execute(&pool)
        .await
        .expect("ledger table creation must succeed");

        sqlx::query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time) \
             VALUES (1, 'failed_migration', false, '\\x00'::bytea, 0)",
        )
        .execute(&pool)
        .await
        .expect("inserting failed ledger row must succeed");

        let result = run_migrations(&pool).await;
        assert!(
            result.is_err(),
            "a failed migration must surface as an error, not a partial schema"
        );
    }
}
