//! Schema migrations and per-query timeout helpers. Pool construction lives
//! in [`crate::db_pool`] (issue #1244).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::PgPool;
use tracing::{info, info_span, warn, Instrument};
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

/// Outcome of a cancellation-aware, timeout-bounded query execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryTimeoutOutcome {
    /// The query completed before the deadline.
    Completed,
    /// The query was cancelled because the caller's cancellation token fired.
    Cancelled,
    /// The query exceeded its statement timeout and was aborted by Postgres.
    TimedOut,
}

/// Error returned by [`run_with_timeout`].
#[derive(Debug)]
pub enum QueryTimeoutError {
    /// The query failed for a reason other than cancellation or timeout.
    Database(sqlx::Error),
    /// The caller's cancellation token fired before the query completed.
    Cancelled,
    /// The query exceeded the configured timeout.
    TimedOut,
}

impl std::fmt::Display for QueryTimeoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QueryTimeoutError::Database(e) => write!(f, "database error: {e}"),
            QueryTimeoutError::Cancelled => write!(f, "query cancelled by caller"),
            QueryTimeoutError::TimedOut => write!(f, "query timed out"),
        }
    }
}

impl std::error::Error for QueryTimeoutError {}

impl From<sqlx::Error> for QueryTimeoutError {
    fn from(e: sqlx::Error) -> Self {
        QueryTimeoutError::Database(e)
    }
}

/// Returns true if the given sqlx error represents a Postgres statement timeout
/// (SQLSTATE `57014`, query_canceled).
pub fn is_statement_timeout(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => db_err.code().as_deref() == Some("57014"),
        _ => false,
    }
}

/// Runs `fut` inside a transaction with a transaction-local `statement_timeout`
/// of `timeout_ms`, racing it against `cancel` (a future that resolves when the
/// caller wants to abort). The timeout is always scoped with `SET LOCAL` so it
/// cannot leak onto pooled connections.
///
/// On cancellation the transaction is rolled back and
/// [`QueryTimeoutError::Cancelled`] is returned. On statement timeout
/// [`QueryTimeoutError::TimedOut`] is returned.
pub async fn run_with_timeout<T, F, Fut, C>(
    pool: &PgPool,
    timeout_ms: u64,
    cancel: C,
    f: F,
) -> Result<T, QueryTimeoutError>
where
    F: FnOnce(&mut sqlx::PgConnection) -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
    C: std::future::Future<Output = ()>,
{
    let mut tx = pool.acquire().await.map_err(QueryTimeoutError::Database)?;
    // Acquire a connection and start an explicit transaction so SET LOCAL is scoped.
    let mut tx = sqlx::Acquire::begin(&mut *tx)
        .await
        .map_err(QueryTimeoutError::Database)?;

    set_query_timeout(&mut tx, timeout_ms)
        .await
        .map_err(QueryTimeoutError::Database)?;

    let result = {
        let query_fut = f(&mut tx);
        tokio::pin!(query_fut);
        tokio::pin!(cancel);
        tokio::select! {
            biased;
            _ = &mut cancel => {
                let _ = tx.rollback().await;
                return Err(QueryTimeoutError::Cancelled);
            }
            res = &mut query_fut => res,
        }
    };

    match result {
        Ok(value) => {
            tx.commit().await.map_err(QueryTimeoutError::Database)?;
            Ok(value)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            if is_statement_timeout(&e) {
                Err(QueryTimeoutError::TimedOut)
            } else {
                Err(QueryTimeoutError::Database(e))
            }
        }
    }
}

/// Per-tenant query budget configuration.
#[derive(Debug, Clone)]
pub struct TenantBudgetConfig {
    /// Maximum number of queries a tenant may run within `window`.
    pub max_queries: u64,
    /// Sliding window duration for budget accounting.
    pub window: Duration,
}

impl Default for TenantBudgetConfig {
    fn default() -> Self {
        Self {
            max_queries: 100,
            window: Duration::from_secs(60),
        }
    }
}

/// Observable admission decision for a per-tenant query budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionDecision {
    /// The query was admitted; `remaining` is the budget left in the window.
    Admitted { remaining: u64 },
    /// The query was rejected because the tenant exhausted its budget.
    Rejected { retry_after: Duration },
}

#[derive(Debug, Default)]
struct TenantWindow {
    count: u64,
    window_start: Option<Instant>,
}

/// Tracks per-tenant query budgets and exposes observable admission decisions.
///
/// Accounting is in-memory and process-local; it is intended to bound
/// concurrent/rapid query load per tenant and to surface decisions to operators
/// via metrics and logs.
#[derive(Debug)]
pub struct TenantQueryBudget {
    config: TenantBudgetConfig,
    tenants: Mutex<HashMap<String, TenantWindow>>,
    admitted_total: AtomicU64,
    rejected_total: AtomicU64,
}

impl TenantQueryBudget {
    pub fn new(config: TenantBudgetConfig) -> Self {
        Self {
            config,
            tenants: Mutex::new(HashMap::new()),
            admitted_total: AtomicU64::new(0),
            rejected_total: AtomicU64::new(0),
        }
    }

    /// Attempts to admit a query for `tenant_id`, returning the observable
    /// decision. Rejections are logged (without tenant secrets) and counted.
    pub fn try_admit(&self, tenant_id: &str) -> AdmissionDecision {
        let now = Instant::now();
        let decision = {
            let mut guard = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
            let entry = guard.entry(tenant_id.to_string()).or_default();
            let expired = match entry.window_start {
                Some(start) => now.duration_since(start) >= self.config.window,
                None => true,
            };
            if expired {
                entry.window_start = Some(now);
                entry.count = 0;
            }
            if entry.count < self.config.max_queries {
                entry.count += 1;
                let remaining = self.config.max_queries.saturating_sub(entry.count);
                AdmissionDecision::Admitted { remaining }
            } else {
                let start = entry.window_start.unwrap_or(now);
                let elapsed = now.duration_since(start);
                let retry_after = self.config.window.saturating_sub(elapsed);
                AdmissionDecision::Rejected { retry_after }
            }
        };

        match decision {
            AdmissionDecision::Admitted { .. } => {
                self.admitted_total.fetch_add(1, Ordering::Relaxed);
            }
            AdmissionDecision::Rejected { retry_after } => {
                self.rejected_total.fetch_add(1, Ordering::Relaxed);
                warn!(
                    tenant_id = tenant_id,
                    retry_after_ms = retry_after.as_millis() as u64,
                    "tenant query budget exhausted; admission rejected"
                );
            }
        }
        decision
    }

    /// Total number of admitted queries since construction.
    pub fn admitted_total(&self) -> u64 {
        self.admitted_total.load(Ordering::Relaxed)
    }

    /// Total number of rejected queries since construction.
    pub fn rejected_total(&self) -> u64 {
        self.rejected_total.load(Ordering::Relaxed)
    }

    /// Returns the remaining budget for a tenant without consuming any.
    pub fn remaining(&self, tenant_id: &str) -> u64 {
        let now = Instant::now();
        let guard = self.tenants.lock().unwrap_or_else(|e| e.into_inner());
        match guard.get(tenant_id) {
            Some(entry) => {
                let expired = match entry.window_start {
                    Some(start) => now.duration_since(start) >= self.config.window,
                    None => true,
                };
                if expired {
                    self.config.max_queries
                } else {
                    self.config.max_queries.saturating_sub(entry.count)
                }
            }
            None => self.config.max_queries,
        }
    }
}

/// Convenience wrapper: admits a query for `tenant_id` under `budget` and, if
/// admitted, runs it with cancellation-aware timeout enforcement.
pub async fn run_with_budget_and_timeout<T, F, Fut, C>(
    pool: &PgPool,
    budget: &Arc<TenantQueryBudget>,
    tenant_id: &str,
    timeout_ms: u64,
    cancel: C,
    f: F,
) -> Result<T, QueryTimeoutError>
where
    F: FnOnce(&mut sqlx::PgConnection) -> Fut,
    Fut: std::future::Future<Output = Result<T, sqlx::Error>>,
    C: std::future::Future<Output = ()>,
{
    match budget.try_admit(tenant_id) {
        AdmissionDecision::Admitted { .. } => {
            run_with_timeout(pool, timeout_ms, cancel, f).await
        }
        AdmissionDecision::Rejected { .. } => Err(QueryTimeoutError::Cancelled),
    }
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
    fn tenant_budget_admits_then_rejects_and_recovers() {
        let budget = TenantQueryBudget::new(TenantBudgetConfig {
            max_queries: 2,
            window: Duration::from_millis(50),
        });

        assert_eq!(
            budget.try_admit("tenant-a"),
            AdmissionDecision::Admitted { remaining: 1 }
        );
        assert_eq!(
            budget.try_admit("tenant-a"),
            AdmissionDecision::Admitted { remaining: 0 }
        );
        match budget.try_admit("tenant-a") {
            AdmissionDecision::Rejected { retry_after } => {
                assert!(retry_after <= Duration::from_millis(50));
            }
            other => panic!("expected rejection, got {other:?}"),
        }
        assert_eq!(budget.admitted_total(), 2);
        assert_eq!(budget.rejected_total(), 1);

        // Tenant isolation: another tenant has its own budget.
        assert_eq!(
            budget.try_admit("tenant-b"),
            AdmissionDecision::Admitted { remaining: 1 }
        );

        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(
            budget.try_admit("tenant-a"),
            AdmissionDecision::Admitted { remaining: 1 }
        );
    }

    #[sqlx::test]
    async fn run_with_timeout_times_out_slow_query(pool: PgPool) {
        let result: Result<i32, QueryTimeoutError> = run_with_timeout(
            &pool,
            50,
            std::future::pending::<()>(),
            |conn| {
                Box::pin(async move {
                    sqlx::query_scalar("SELECT pg_sleep(2)::text::int")
                        .fetch_one(&mut *conn)
                        .await
                })
            },
        )
        .await;
        assert!(
            matches!(result, Err(QueryTimeoutError::TimedOut)),
            "expected timeout, got {result:?}"
        );
    }

    #[sqlx::test]
    async fn run_with_timeout_cancels_on_token(pool: PgPool) {
        let result: Result<i32, QueryTimeoutError> = run_with_timeout(
            &pool,
            5000,
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
            },
            |conn| {
                Box::pin(async move {
                    sqlx::query_scalar("SELECT pg_sleep(2)::text::int")
                        .fetch_one(&mut *conn)
                        .await
                })
            },
        )
        .await;
        assert!(
            matches!(result, Err(QueryTimeoutError::Cancelled)),
            "expected cancellation, got {result:?}"
        );
    }

    #[sqlx::test]
    async fn run_with_timeout_completes_fast_query(pool: PgPool) {
        let value: i32 = run_with_timeout(
            &pool,
            1000,
            std::future::pending::<()>(),
            |conn| {
                Box::pin(async move {
                    sqlx::query_scalar("SELECT 42")
                        .fetch_one(&mut *conn)
                        .await
                })
            },
        )
        .await
        .expect("fast query must succeed");
        assert_eq!(value, 42);
    }
}
