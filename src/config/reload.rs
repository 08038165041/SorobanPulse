//! Versioned operational configuration reloads and structured rejection reporting
//! (Issue #1753).
//!
//! Every accepted reload increments a monotonic `config_version` (starting at `1`),
//! records `last_reloaded_at`, and updates the live runtime snapshot atomically.
//! Any invalid, out-of-range, immutable, or unknown field causes the entire reload
//! request to be rejected without partial mutation or version bump, while returning
//! all [`RejectedConfigUpdate`] entries so operators and API consumers can fix every
//! issue in one round trip. Secret values are never logged or echoed.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::RwLock;

/// Maximum permitted value for IP-level `rate_limit_per_minute`.
pub const MAX_RATE_LIMIT_PER_MINUTE: u32 = 1_000_000;
/// Maximum permitted value for per-key rate limit overrides (0 disables).
pub const MAX_KEY_RATE_LIMIT: u32 = 10_000_000;
/// Allowed bounds for SSE keepalive interval in seconds.
pub const MIN_SSE_KEEPALIVE_SECS: u64 = 1;
pub const MAX_SSE_KEEPALIVE_SECS: u64 = 60;
/// Allowed bounds for slow query threshold in milliseconds.
pub const MIN_SLOW_QUERY_THRESHOLD_MS: u64 = 1;
pub const MAX_SLOW_QUERY_THRESHOLD_MS: u64 = 600_000;

/// A single rejected configuration field update.
///
/// The raw value is intentionally omitted so sensitive or untrusted input is
/// never echoed back in responses or written to logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct RejectedConfigUpdate {
    /// Name of the configuration field that was rejected.
    pub field: String,
    /// Predictable, non-sensitive explanation of why the update was rejected.
    pub reason: String,
}

/// Snapshot of the currently active runtime operational configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationalConfigSnapshot {
    pub version: u64,
    pub last_reloaded_at: Option<DateTime<Utc>>,
    pub log_level: String,
    pub rate_limit_per_minute: u32,
    pub sse_keepalive_secs: u64,
    pub slow_query_threshold_ms: Option<u64>,
    pub rate_limit_key_per_minute: Option<u32>,
    pub rate_limit_key_per_hour: Option<u32>,
    pub rate_limit_key_per_day: Option<u32>,
    pub last_rejected: Vec<RejectedConfigUpdate>,
}

/// Incoming patch for operational configuration reload.
#[derive(Debug, Clone, Default)]
pub struct OperationalConfigPatch {
    /// Optional optimistic-concurrency guard: if set, reload fails with
    /// [`ConfigReloadError::VersionConflict`] unless it matches the current version.
    pub expected_version: Option<u64>,
    pub log_level: Option<String>,
    pub rate_limit_per_minute: Option<u32>,
    pub rate_limit_key_per_minute: Option<u32>,
    pub rate_limit_key_per_hour: Option<u32>,
    pub rate_limit_key_per_day: Option<u32>,
    pub sse_keepalive_secs: Option<u64>,
    pub slow_query_threshold_ms: Option<u64>,
    /// Names of any unknown or immutable fields supplied in the request payload.
    /// Values are discarded immediately and never stored or logged.
    pub unknown_fields: Vec<String>,
}

/// Result of attempting to apply an [`OperationalConfigPatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigReloadOutcome {
    /// `true` when all requested fields were valid (including no-op reloads).
    /// `false` when one or more fields were rejected and no changes were applied.
    pub applied: bool,
    /// Current active configuration version after this call.
    pub config_version: u64,
    /// Configuration version immediately before this call.
    pub previous_version: u64,
    /// Timestamp of the most recent applied reload, if any.
    pub reloaded_at: Option<DateTime<Utc>>,
    /// Human-readable list of applied field updates (empty when rejected or no-op).
    pub updated_fields: Vec<String>,
    /// All rejected field updates (empty when `applied == true`).
    pub rejected_updates: Vec<RejectedConfigUpdate>,
}

/// Error returned when a reload cannot be evaluated against the current version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigReloadError {
    VersionConflict { expected: u64, current: u64 },
}

/// Thread-safe, versioned manager for runtime operational configuration reloads.
pub struct ConfigReloadManager {
    state: RwLock<OperationalConfigSnapshot>,
}

impl ConfigReloadManager {
    /// Create a new manager initialized at version `1` with startup defaults.
    pub fn new(log_level: String, rate_limit_per_minute: u32, sse_keepalive_secs: u64) -> Self {
        Self {
            state: RwLock::new(OperationalConfigSnapshot {
                version: 1,
                last_reloaded_at: None,
                log_level,
                rate_limit_per_minute,
                sse_keepalive_secs,
                slow_query_threshold_ms: None,
                rate_limit_key_per_minute: None,
                rate_limit_key_per_hour: None,
                rate_limit_key_per_day: None,
                last_rejected: Vec::new(),
            }),
        }
    }

    /// Return a consistent snapshot of the current operational configuration.
    pub fn snapshot(&self) -> OperationalConfigSnapshot {
        self.state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Validate and atomically apply an [`OperationalConfigPatch`].
    ///
    /// All fields are validated before any mutation occurs. If any field is
    /// invalid, immutable, or unknown, no settings are modified, `version` is
    /// unchanged, and every rejected field is reported in `rejected_updates`.
    pub fn apply(
        &self,
        patch: &OperationalConfigPatch,
    ) -> Result<ConfigReloadOutcome, ConfigReloadError> {
        let mut guard = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if let Some(expected) = patch.expected_version {
            if expected != guard.version {
                return Err(ConfigReloadError::VersionConflict {
                    expected,
                    current: guard.version,
                });
            }
        }

        let mut rejected: Vec<RejectedConfigUpdate> = Vec::new();
        let mut updated_fields: Vec<String> = Vec::new();

        // Reject any unknown or immutable fields (sorted for deterministic reporting).
        let mut unknown = patch.unknown_fields.clone();
        unknown.sort();
        unknown.dedup();
        for raw_name in unknown {
            let safe_name: String = raw_name
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-' || *c == '.')
                .take(64)
                .collect();
            let field = if safe_name.is_empty() {
                "<unknown>".to_string()
            } else {
                safe_name
            };
            rejected.push(RejectedConfigUpdate {
                field,
                reason: "field is immutable or unknown and cannot be hot-reloaded".to_string(),
            });
        }

        // Validate rate_limit_per_minute
        if let Some(rate_limit) = patch.rate_limit_per_minute {
            if rate_limit == 0 || rate_limit > MAX_RATE_LIMIT_PER_MINUTE {
                rejected.push(RejectedConfigUpdate {
                    field: "rate_limit_per_minute".to_string(),
                    reason: format!(
                        "rate_limit_per_minute must be between 1 and {MAX_RATE_LIMIT_PER_MINUTE}"
                    ),
                });
            } else {
                updated_fields.push(format!("rate_limit_per_minute: {rate_limit}"));
            }
        }

        // Validate per-key rate limits (0 disables)
        if let Some(v) = patch.rate_limit_key_per_minute {
            if v > MAX_KEY_RATE_LIMIT {
                rejected.push(RejectedConfigUpdate {
                    field: "rate_limit_key_per_minute".to_string(),
                    reason: format!(
                        "rate_limit_key_per_minute must be between 0 and {MAX_KEY_RATE_LIMIT}"
                    ),
                });
            } else {
                updated_fields.push(format!("rate_limit_key_per_minute: {v}"));
            }
        }

        if let Some(v) = patch.rate_limit_key_per_hour {
            if v > MAX_KEY_RATE_LIMIT {
                rejected.push(RejectedConfigUpdate {
                    field: "rate_limit_key_per_hour".to_string(),
                    reason: format!(
                        "rate_limit_key_per_hour must be between 0 and {MAX_KEY_RATE_LIMIT}"
                    ),
                });
            } else {
                updated_fields.push(format!("rate_limit_key_per_hour: {v}"));
            }
        }

        if let Some(v) = patch.rate_limit_key_per_day {
            if v > MAX_KEY_RATE_LIMIT {
                rejected.push(RejectedConfigUpdate {
                    field: "rate_limit_key_per_day".to_string(),
                    reason: format!(
                        "rate_limit_key_per_day must be between 0 and {MAX_KEY_RATE_LIMIT}"
                    ),
                });
            } else {
                updated_fields.push(format!("rate_limit_key_per_day: {v}"));
            }
        }

        // Validate log_level
        let normalized_log_level = if let Some(ref level) = patch.log_level {
            let lower = level.trim().to_ascii_lowercase();
            if matches!(lower.as_str(), "trace" | "debug" | "info" | "warn" | "error") {
                updated_fields.push(format!("log_level: {lower}"));
                Some(lower)
            } else {
                rejected.push(RejectedConfigUpdate {
                    field: "log_level".to_string(),
                    reason: "log_level must be one of: trace, debug, info, warn, error".to_string(),
                });
                None
            }
        } else {
            None
        };

        // Validate sse_keepalive_secs
        if let Some(sse_keepalive) = patch.sse_keepalive_secs {
            if !(MIN_SSE_KEEPALIVE_SECS..=MAX_SSE_KEEPALIVE_SECS).contains(&sse_keepalive) {
                rejected.push(RejectedConfigUpdate {
                    field: "sse_keepalive_secs".to_string(),
                    reason: format!(
                        "sse_keepalive_secs must be between {MIN_SSE_KEEPALIVE_SECS} and {MAX_SSE_KEEPALIVE_SECS}"
                    ),
                });
            } else {
                updated_fields.push(format!("sse_keepalive_secs: {sse_keepalive}"));
            }
        }

        // Validate slow_query_threshold_ms
        if let Some(threshold_ms) = patch.slow_query_threshold_ms {
            if !(MIN_SLOW_QUERY_THRESHOLD_MS..=MAX_SLOW_QUERY_THRESHOLD_MS).contains(&threshold_ms)
            {
                rejected.push(RejectedConfigUpdate {
                    field: "slow_query_threshold_ms".to_string(),
                    reason: format!(
                        "slow_query_threshold_ms must be between {MIN_SLOW_QUERY_THRESHOLD_MS} and {MAX_SLOW_QUERY_THRESHOLD_MS}"
                    ),
                });
            } else {
                updated_fields.push(format!("slow_query_threshold_ms: {threshold_ms}"));
            }
        }

        let previous_version = guard.version;

        // Atomic rejection: do not mutate state or bump version if any field was rejected.
        if !rejected.is_empty() {
            guard.last_rejected = rejected.clone();
            return Ok(ConfigReloadOutcome {
                applied: false,
                config_version: previous_version,
                previous_version,
                reloaded_at: guard.last_reloaded_at,
                updated_fields: Vec::new(),
                rejected_updates: rejected,
            });
        }

        // Apply all validated changes atomically.
        if let Some(rate_limit) = patch.rate_limit_per_minute {
            guard.rate_limit_per_minute = rate_limit;
        }
        if let Some(v) = patch.rate_limit_key_per_minute {
            guard.rate_limit_key_per_minute = if v == 0 { None } else { Some(v) };
        }
        if let Some(v) = patch.rate_limit_key_per_hour {
            guard.rate_limit_key_per_hour = if v == 0 { None } else { Some(v) };
        }
        if let Some(v) = patch.rate_limit_key_per_day {
            guard.rate_limit_key_per_day = if v == 0 { None } else { Some(v) };
        }
        if let Some(level) = normalized_log_level {
            guard.log_level = level;
        }
        if let Some(sse_keepalive) = patch.sse_keepalive_secs {
            guard.sse_keepalive_secs = sse_keepalive;
        }
        if let Some(threshold_ms) = patch.slow_query_threshold_ms {
            guard.slow_query_threshold_ms = Some(threshold_ms);
        }

        if !updated_fields.is_empty() {
            guard.version = guard.version.saturating_add(1);
            guard.last_reloaded_at = Some(Utc::now());
            guard.last_rejected.clear();
        }

        Ok(ConfigReloadOutcome {
            applied: true,
            config_version: guard.version,
            previous_version,
            reloaded_at: guard.last_reloaded_at,
            updated_fields,
            rejected_updates: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_snapshot_starts_at_version_one() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let snap = mgr.snapshot();
        assert_eq!(snap.version, 1);
        assert!(snap.last_reloaded_at.is_none());
        assert_eq!(snap.log_level, "info");
        assert_eq!(snap.rate_limit_per_minute, 60);
        assert_eq!(snap.sse_keepalive_secs, 15);
        assert!(snap.last_rejected.is_empty());
    }

    #[test]
    fn valid_reload_increments_version_and_updates_state() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let outcome = mgr
            .apply(&OperationalConfigPatch {
                log_level: Some("DEBUG".to_string()),
                rate_limit_per_minute: Some(120),
                sse_keepalive_secs: Some(30),
                ..Default::default()
            })
            .expect("reload should not conflict");

        assert!(outcome.applied);
        assert_eq!(outcome.previous_version, 1);
        assert_eq!(outcome.config_version, 2);
        assert!(outcome.reloaded_at.is_some());
        assert!(outcome.rejected_updates.is_empty());
        assert_eq!(outcome.updated_fields.len(), 3);

        let snap = mgr.snapshot();
        assert_eq!(snap.version, 2);
        assert_eq!(snap.log_level, "debug");
        assert_eq!(snap.rate_limit_per_minute, 120);
        assert_eq!(snap.sse_keepalive_secs, 30);
    }

    #[test]
    fn noop_reload_preserves_version() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let outcome = mgr
            .apply(&OperationalConfigPatch::default())
            .expect("noop should succeed");

        assert!(outcome.applied);
        assert_eq!(outcome.previous_version, 1);
        assert_eq!(outcome.config_version, 1);
        assert!(outcome.updated_fields.is_empty());
        assert!(outcome.rejected_updates.is_empty());
    }

    #[test]
    fn invalid_updates_are_all_reported_without_partial_mutation() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let outcome = mgr
            .apply(&OperationalConfigPatch {
                log_level: Some("verbose".to_string()),
                rate_limit_per_minute: Some(0),
                sse_keepalive_secs: Some(90),
                unknown_fields: vec!["database_url".to_string(), "admin_api_key".to_string()],
                ..Default::default()
            })
            .expect("validation rejection should return outcome");

        assert!(!outcome.applied);
        assert_eq!(outcome.config_version, 1);
        assert_eq!(outcome.previous_version, 1);
        assert!(outcome.updated_fields.is_empty());
        assert_eq!(outcome.rejected_updates.len(), 5);

        let fields: Vec<&str> = outcome
            .rejected_updates
            .iter()
            .map(|r| r.field.as_str())
            .collect();
        assert!(fields.contains(&"admin_api_key"));
        assert!(fields.contains(&"database_url"));
        assert!(fields.contains(&"rate_limit_per_minute"));
        assert!(fields.contains(&"log_level"));
        assert!(fields.contains(&"sse_keepalive_secs"));

        // State must remain untouched.
        let snap = mgr.snapshot();
        assert_eq!(snap.version, 1);
        assert_eq!(snap.log_level, "info");
        assert_eq!(snap.rate_limit_per_minute, 60);
        assert_eq!(snap.sse_keepalive_secs, 15);
        assert_eq!(snap.last_rejected.len(), 5);
    }

    #[test]
    fn expected_version_conflict_rejects_without_mutation() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let err = mgr
            .apply(&OperationalConfigPatch {
                expected_version: Some(42),
                log_level: Some("warn".to_string()),
                ..Default::default()
            })
            .expect_err("mismatched expected_version must conflict");

        assert_eq!(
            err,
            ConfigReloadError::VersionConflict {
                expected: 42,
                current: 1,
            }
        );
        assert_eq!(mgr.snapshot().log_level, "info");
        assert_eq!(mgr.snapshot().version, 1);
    }

    #[test]
    fn sequential_valid_reloads_increment_monotonically() {
        let mgr = ConfigReloadManager::new("info".to_string(), 60, 15);
        let o1 = mgr
            .apply(&OperationalConfigPatch {
                expected_version: Some(1),
                log_level: Some("warn".to_string()),
                ..Default::default()
            })
            .expect("first reload");
        assert_eq!(o1.config_version, 2);

        let o2 = mgr
            .apply(&OperationalConfigPatch {
                expected_version: Some(2),
                rate_limit_per_minute: Some(200),
                ..Default::default()
            })
            .expect("second reload");
        assert_eq!(o2.previous_version, 2);
        assert_eq!(o2.config_version, 3);
    }
}
