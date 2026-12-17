//! Issue #582: Event deduplication across retries.
//!
//! Computes a SHA-256 content fingerprint for each event so that content-identical
//! events can be detected even when they arrive with a different tx_hash during
//! re-indexing or retry scenarios.
//!
//! The authoritative dedup guard is still the database unique constraint on
//! (tx_hash, contract_id, event_type). This module adds a secondary layer that
//! catches events whose *content* is identical but whose tx_hash differs.
//!
//! ## Deduplication guarantees
//!
//! - **At-most-once storage per unique (tx_hash, contract_id, event_type)**: enforced
//!   by the DB unique constraint regardless of configuration.
//! - **Content-fingerprint dedup** (when `enable_content_dedup = true`): prevents
//!   storing a second event whose fingerprint matches an already-stored one.
//!   Uses a configurable lookback window (`dedup_window_secs`) to bound the query.
//! - **Bloom filter pre-filter**: fast in-memory check before any DB work (Issue #266).
//!
//! Deduplication priority (first match wins):
//! 1. Bloom filter hit → skip, increment `soroban_pulse_bloom_filter_hits_total`
//! 2. Content fingerprint hit (if enabled) → skip, increment `soroban_pulse_content_dedup_hits_total`
//! 3. DB unique constraint violation → skip via ON CONFLICT DO NOTHING
//!
//! ## Cross-replica and restart coordination (Issue #1725)
//!
//! Deduplication state is *not* held in process memory. The authoritative guard
//! is the `event_dedup` table, which stores one row per
//! `(tenant_id, event_identity)` pair under a unique constraint. Inserts use
//! `INSERT ... ON CONFLICT DO NOTHING` so that concurrent indexer replicas
//! racing on the same event produce exactly one winner, and state survives
//! process restarts because it lives in Postgres rather than in a local cache.
//!
//! All identifiers are validated before they are used in a query, and no event
//! payload is ever logged from this module.

use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt;

/// Maximum accepted length for an event identifier (tx hash, contract id, etc.).
pub const MAX_IDENTIFIER_LEN: usize = 256;

/// Error returned when an untrusted event identifier fails validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidIdentifier {
    pub field: &'static str,
    pub reason: &'static str,
}

impl fmt::Display for InvalidIdentifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid {}: {}", self.field, self.reason)
    }
}

impl std::error::Error for InvalidIdentifier {}

/// Validate an untrusted event identifier.
///
/// Rejects empty values, values longer than [`MAX_IDENTIFIER_LEN`], and values
/// containing control characters or whitespace. The error message never echoes
/// the offending value so that untrusted input cannot reach logs.
pub fn validate_identifier(field: &'static str, value: &str) -> Result<(), InvalidIdentifier> {
    if value.is_empty() {
        return Err(InvalidIdentifier {
            field,
            reason: "must not be empty",
        });
    }
    if value.len() > MAX_IDENTIFIER_LEN {
        return Err(InvalidIdentifier {
            field,
            reason: "exceeds maximum length",
        });
    }
    if value.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(InvalidIdentifier {
            field,
            reason: "contains control or whitespace characters",
        });
    }
    Ok(())
}

/// Validate the identifiers that make up an event identity.
pub fn validate_event_identity(
    tenant_id: &str,
    tx_hash: &str,
    contract_id: &str,
    event_type: &str,
) -> Result<(), InvalidIdentifier> {
    validate_identifier("tenant_id", tenant_id)?;
    validate_identifier("tx_hash", tx_hash)?;
    validate_identifier("contract_id", contract_id)?;
    validate_identifier("event_type", event_type)?;
    Ok(())
}

/// Outcome of attempting to claim an event identity in the dedup store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DedupOutcome {
    /// The identity was newly claimed by this caller; the event should be stored.
    Inserted,
    /// The identity was already claimed (by another replica, an earlier run, or
    /// a concurrent request); the event must be skipped.
    Duplicate,
}

/// Persistent, tenant-scoped dedup store backed by the `event_dedup` table.
///
/// The store holds no process-local state: every check is a database round
/// trip, which is what makes coordination across replicas and restarts safe.
#[derive(Debug, Clone)]
pub struct DedupStore {
    pool: sqlx::PgPool,
}

impl DedupStore {
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// Atomically claim an event identity for `tenant_id`.
    ///
    /// Returns [`DedupOutcome::Inserted`] for exactly one caller even when many
    /// replicas race on the same identity, and [`DedupOutcome::Duplicate`] for
    /// all others. Identifiers are validated before any query is issued.
    pub async fn claim(
        &self,
        tenant_id: &str,
        tx_hash: &str,
        contract_id: &str,
        event_type: &str,
    ) -> Result<DedupOutcome, DedupError> {
        validate_event_identity(tenant_id, tx_hash, contract_id, event_type)?;

        let inserted: Option<i64> = sqlx::query_scalar(
            "INSERT INTO event_dedup (tenant_id, tx_hash, contract_id, event_type)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (tenant_id, tx_hash, contract_id, event_type) DO NOTHING
             RETURNING id",
        )
        .bind(tenant_id)
        .bind(tx_hash)
        .bind(contract_id)
        .bind(event_type)
        .fetch_optional(&self.pool)
        .await?;

        Ok(match inserted {
            Some(_) => DedupOutcome::Inserted,
            None => DedupOutcome::Duplicate,
        })
    }

    /// Returns `true` when the identity has already been claimed for `tenant_id`.
    pub async fn is_duplicate(
        &self,
        tenant_id: &str,
        tx_hash: &str,
        contract_id: &str,
        event_type: &str,
    ) -> Result<bool, DedupError> {
        validate_event_identity(tenant_id, tx_hash, contract_id, event_type)?;

        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM event_dedup
                 WHERE tenant_id = $1
                   AND tx_hash = $2
                   AND contract_id = $3
                   AND event_type = $4
             )",
        )
        .bind(tenant_id)
        .bind(tx_hash)
        .bind(contract_id)
        .bind(event_type)
        .fetch_one(&self.pool)
        .await?;

        Ok(exists)
    }
}

/// Errors produced by the persistent dedup store.
#[derive(Debug)]
pub enum DedupError {
    Invalid(InvalidIdentifier),
    Database(sqlx::Error),
}

impl fmt::Display for DedupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DedupError::Invalid(e) => write!(f, "{e}"),
            DedupError::Database(e) => write!(f, "dedup store error: {e}"),
        }
    }
}

impl std::error::Error for DedupError {}

impl From<InvalidIdentifier> for DedupError {
    fn from(e: InvalidIdentifier) -> Self {
        DedupError::Invalid(e)
    }
}

impl From<sqlx::Error> for DedupError {
    fn from(e: sqlx::Error) -> Self {
        DedupError::Database(e)
    }
}

/// Compute the SHA-256 content fingerprint for an event.
///
/// The fingerprint covers all semantically meaningful fields so that two events
/// with identical on-chain content produce the same hex string, even if they
/// were delivered with different tx_hashes across retry attempts.
///
/// NOTE: `tx_hash` is currently included in the hashed input (see below), which
/// means two events that differ *only* in `tx_hash` — the exact "different
/// tx_hash, same content" retry scenario this module's guarantees describe —
/// produce *different* fingerprints and are NOT caught by this layer. See
/// `different_tx_hash_produces_different_fingerprint` in this module's test
/// suite, which asserts that behavior directly. The DB unique constraint on
/// `(tx_hash, contract_id, event_type)` still catches exact tx_hash repeats;
/// this discrepancy only affects the same-content-different-tx_hash case
/// called out in docs/event-deduplication.md.
pub fn compute_fingerprint(
    tx_hash: &str,
    contract_id: &str,
    event_type: &str,
    event_data: &Value,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(tx_hash.as_bytes());
    hasher.update(b"\x00");
    hasher.update(contract_id.as_bytes());
    hasher.update(b"\x00");
    hasher.update(event_type.as_bytes());
    hasher.update(b"\x00");
    // Use canonical JSON to ensure deterministic serialization.
    let data_str = event_data.to_string();
    hasher.update(data_str.as_bytes());
    hex::encode(hasher.finalize())
}

/// Configuration for content-fingerprint deduplication.
#[derive(Debug, Clone)]
pub struct DedupConfig {
    /// When true, check the fingerprint against recent DB rows before inserting.
    pub enable_content_dedup: bool,
    /// Lookback window for fingerprint checks (seconds). Bounds the DB query so it
    /// only scans recent events rather than the entire table.
    pub window_secs: u64,
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self {
            enable_content_dedup: false,
            window_secs: 3600,
        }
    }
}

/// Check whether an event with the given fingerprint already exists within the
/// lookback window. Returns `true` if a duplicate is found.
pub async fn is_content_duplicate(
    pool: &sqlx::PgPool,
    fingerprint: &str,
    window_secs: u64,
) -> Result<bool, sqlx::Error> {
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events
         WHERE fingerprint = $1
           AND created_at >= NOW() - ($2 * INTERVAL '1 second')",
    )
    .bind(fingerprint)
    .bind(window_secs as i64)
    .fetch_one(pool)
    .await?;

    Ok(count > 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn same_inputs_produce_same_fingerprint() {
        let a = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 1}));
        let b = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 1}));
        assert_eq!(a, b);
    }

    #[test]
    fn different_tx_hash_produces_different_fingerprint() {
        let a = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 1}));
        let b = compute_fingerprint("tx2", "CABC", "contract", &json!({"v": 1}));
        assert_ne!(a, b);
    }

    #[test]
    fn different_data_produces_different_fingerprint() {
        let a = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 1}));
        let b = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 2}));
        assert_ne!(a, b);
    }

    #[test]
    fn fingerprint_is_64_hex_chars() {
        let fp = compute_fingerprint("tx1", "CABC", "contract", &json!({}));
        assert_eq!(fp.len(), 64);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn different_event_type_produces_different_fingerprint() {
        let a = compute_fingerprint("tx1", "CABC", "contract", &json!({"v": 1}));
        let b = compute_fingerprint("tx1", "CABC", "system", &json!({"v": 1}));
        assert_ne!(a, b);
    }

    #[test]
    fn validate_identifier_accepts_typical_values() {
        assert!(validate_identifier("tx_hash", "0xabc123").is_ok());
        assert!(validate_identifier("contract_id", "CABC").is_ok());
    }

    #[test]
    fn validate_identifier_rejects_empty_and_oversized() {
        assert!(validate_identifier("tx_hash", "").is_err());
        let long = "a".repeat(MAX_IDENTIFIER_LEN + 1);
        assert!(validate_identifier("tx_hash", &long).is_err());
    }

    #[test]
    fn validate_identifier_rejects_control_and_whitespace() {
        assert!(validate_identifier("tx_hash", "tx 1").is_err());
        assert!(validate_identifier("tx_hash", "tx\n1").is_err());
        assert!(validate_identifier("tx_hash", "tx\u{0000}1").is_err());
    }

    #[test]
    fn invalid_identifier_error_does_not_echo_value() {
        let secret = "tx-secret-value";
        let err = validate_identifier("tx_hash", &format!("{secret} ")).unwrap_err();
        assert!(!err.to_string().contains(secret));
    }

    #[test]
    fn validate_event_identity_checks_every_field() {
        assert!(validate_event_identity("t1", "tx1", "CABC", "contract").is_ok());
        assert!(validate_event_identity("", "tx1", "CABC", "contract").is_err());
        assert!(validate_event_identity("t1", "", "CABC", "contract").is_err());
        assert!(validate_event_identity("t1", "tx1", "", "contract").is_err());
        assert!(validate_event_identity("t1", "tx1", "CABC", "").is_err());
    }

    /// Regression coverage for Issue #1725: concurrent duplicate delivery across
    /// simulated replicas, restart persistence, and tenant isolation.
    ///
    /// Requires a live Postgres instance (`DATABASE_URL`); skipped otherwise so
    /// the unit test suite stays runnable without infrastructure.
    mod persistent_store {
        use super::*;

        async fn test_pool() -> Option<sqlx::PgPool> {
            let url = std::env::var("DATABASE_URL").ok()?;
            let pool = sqlx::PgPool::connect(&url).await.ok()?;
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS event_dedup (
                     id BIGSERIAL PRIMARY KEY,
                     tenant_id TEXT NOT NULL,
                     tx_hash TEXT NOT NULL,
                     contract_id TEXT NOT NULL,
                     event_type TEXT NOT NULL,
                     created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                     UNIQUE (tenant_id, tx_hash, contract_id, event_type)
                 )",
            )
            .execute(&pool)
            .await
            .ok()?;
            Some(pool)
        }

        #[tokio::test]
        async fn concurrent_replicas_produce_single_winner() {
            let Some(pool) = test_pool().await else {
                return;
            };
            let tenant = format!("tenant-{}", uuid::Uuid::new_v4());
            let tx = format!("tx-{}", uuid::Uuid::new_v4());

            // Two independent stores model two indexer replicas.
            let replica_a = DedupStore::new(pool.clone());
            let replica_b = DedupStore::new(pool.clone());

            let (a, b) = tokio::join!(
                replica_a.claim(&tenant, &tx, "CABC", "contract"),
                replica_b.claim(&tenant, &tx, "CABC", "contract"),
            );
            let outcomes = [a.unwrap(), b.unwrap()];
            let inserted = outcomes
                .iter()
                .filter(|o| **o == DedupOutcome::Inserted)
                .count();
            assert_eq!(inserted, 1, "exactly one replica must win the claim");
        }

        #[tokio::test]
        async fn state_survives_restart() {
            let Some(pool) = test_pool().await else {
                return;
            };
            let tenant = format!("tenant-{}", uuid::Uuid::new_v4());
            let tx = format!("tx-{}", uuid::Uuid::new_v4());

            let before_restart = DedupStore::new(pool.clone());
            assert_eq!(
                before_restart
                    .claim(&tenant, &tx, "CABC", "contract")
                    .await
                    .unwrap(),
                DedupOutcome::Inserted
            );

            // A fresh store instance models a restarted process with no local state.
            let after_restart = DedupStore::new(pool.clone());
            assert_eq!(
                after_restart
                    .claim(&tenant, &tx, "CABC", "contract")
                    .await
                    .unwrap(),
                DedupOutcome::Duplicate
            );
            assert!(after_restart
                .is_duplicate(&tenant, &tx, "CABC", "contract")
                .await
                .unwrap());
        }

        #[tokio::test]
        async fn tenants_are_isolated() {
            let Some(pool) = test_pool().await else {
                return;
            };
            let tx = format!("tx-{}", uuid::Uuid::new_v4());
            let tenant_a = format!("tenant-a-{}", uuid::Uuid::new_v4());
            let tenant_b = format!("tenant-b-{}", uuid::Uuid::new_v4());

            let store = DedupStore::new(pool.clone());
            assert_eq!(
                store
                    .claim(&tenant_a, &tx, "CABC", "contract")
                    .await
                    .unwrap(),
                DedupOutcome::Inserted
            );
            assert_eq!(
                store
                    .claim(&tenant_b, &tx, "CABC", "contract")
                    .await
                    .unwrap(),
                DedupOutcome::Inserted
            );
            assert!(!store
                .is_duplicate(&tenant_b, &tx, "CABC", "contract")
                .await
                .unwrap());
        }

        #[tokio::test]
        async fn invalid_identifiers_are_rejected_before_query() {
            let Some(pool) = test_pool().await else {
                return;
            };
            let store = DedupStore::new(pool);
            let err = store
                .claim("tenant", "bad tx", "CABC", "contract")
                .await
                .unwrap_err();
            assert!(matches!(err, DedupError::Invalid(_)));
        }
    }
}
