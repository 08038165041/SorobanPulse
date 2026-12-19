//! Dry-run previews for retention and archival operations (Issue #1752).
//!
//! Computes exact counts, cutoff timestamps, archive dates, estimated reclaimed
//! bytes, partition drop candidates, and non-mutating storage-tier transition
//! previews without deleting rows, dropping partitions, or writing to S3.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::retention_tiers::{
    CompressionAlgorithm, RetentionAction, RetentionCandidate, RetentionPolicy, StorageTier,
};
use crate::warehouse::tenant_retention::{validate_tenant_id, EffectiveRetentionPolicy};

pub const DEFAULT_PREVIEW_SAMPLE_LIMIT: usize = 25;
pub const HARD_MAX_PREVIEW_SAMPLE_LIMIT: usize = 1_000;

/// Scope of operations included in a dry-run preview.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetentionOperationKind {
    Prune,
    Archive,
    All,
}

impl Default for RetentionOperationKind {
    fn default() -> Self {
        Self::All
    }
}

/// Request payload for `POST /v1/admin/retention/dry-run`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, utoipa::ToSchema)]
pub struct RetentionDryRunRequest {
    /// Operation to preview: `"prune"`, `"archive"`, or `"all"` (default).
    #[serde(default)]
    pub operation: RetentionOperationKind,
    /// Optional override for retention days to simulate.
    #[serde(default)]
    pub retention_days: Option<u64>,
    /// Optional override for archive threshold days to simulate.
    #[serde(default)]
    pub archive_after_days: Option<u32>,
    /// Optional tenant scope (global admins only; tenant-scoped callers are pinned to their tenant).
    #[serde(default)]
    pub tenant_id: Option<String>,
    /// Optional contract ID filter.
    #[serde(default)]
    pub contract_id: Option<String>,
    /// Maximum number of sample event IDs to include (default 25, capped by server config).
    #[serde(default)]
    pub sample_limit: Option<usize>,
}

/// Validated, normalized dry-run parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedDryRunParams {
    pub operation: RetentionOperationKind,
    pub retention_days: u64,
    pub archive_after_days: u32,
    pub tenant_id: Option<String>,
    pub contract_id: Option<String>,
    pub sample_limit: usize,
    pub policy_source: String,
    pub retention_cutoff: DateTime<Utc>,
    pub archive_cutoff: DateTime<Utc>,
}

/// Preview entry for a single PostgreSQL partition evaluated by `drop_old_partitions(..., true)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct PartitionPreview {
    pub partition_name: String,
    pub would_drop: bool,
    pub reason: String,
}

/// Pure, side-effect-free simulation summary for multi-tier storage transitions.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct TierPreviewSummary {
    pub candidates_evaluated: u64,
    pub would_retain: u64,
    pub would_move_to_warm: u64,
    pub would_move_to_cold: u64,
    pub would_delete: u64,
    pub bytes_before_total: u64,
    pub estimated_bytes_after_total: u64,
    pub estimated_bytes_saved: u64,
}

/// Structured dry-run preview returned to operators.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct RetentionDryRunPreview {
    /// Always `true` — indicates this response came from a non-destructive preview.
    pub dry_run: bool,
    /// Always `false` — guarantees no database or object-store mutations were performed.
    pub mutated: bool,
    pub operation: RetentionOperationKind,
    pub tenant_id: Option<String>,
    pub contract_id: Option<String>,
    pub policy_source: String,
    pub effective_retention_days: u64,
    pub effective_archive_after_days: u32,
    pub retention_cutoff: DateTime<Utc>,
    pub archive_cutoff: DateTime<Utc>,
    pub events_eligible_for_prune: u64,
    pub events_eligible_for_archive: u64,
    pub estimated_bytes_to_reclaim: u64,
    pub estimated_archive_bytes: u64,
    pub archive_dates: Vec<String>,
    pub partitions_eligible_to_drop: Vec<PartitionPreview>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tier_summary: Option<TierPreviewSummary>,
    pub sample_event_ids: Vec<String>,
    pub warnings: Vec<String>,
}

/// Validate a dry-run request and merge with the effective retention policy.
pub fn validate_dry_run_request(
    req: &RetentionDryRunRequest,
    effective_policy: &EffectiveRetentionPolicy,
    max_sample_limit: usize,
    max_retention_days: u64,
    now: DateTime<Utc>,
) -> Result<ValidatedDryRunParams, String> {
    if let Some(ref tid) = req.tenant_id {
        validate_tenant_id(tid)?;
    }

    let retention_days = req.retention_days.unwrap_or(effective_policy.retention_days);
    if retention_days > max_retention_days {
        return Err(format!(
            "retention_days ({retention_days}) exceeds maximum allowed ({max_retention_days})"
        ));
    }

    let archive_after_days = req
        .archive_after_days
        .unwrap_or(effective_policy.archive_after_days);
    if archive_after_days == 0 {
        return Err("archive_after_days must be >= 1".to_string());
    }
    if u64::from(archive_after_days) > max_retention_days {
        return Err(format!(
            "archive_after_days ({archive_after_days}) exceeds maximum allowed ({max_retention_days})"
        ));
    }

    let cap = max_sample_limit.clamp(1, HARD_MAX_PREVIEW_SAMPLE_LIMIT);
    let sample_limit = req
        .sample_limit
        .unwrap_or(DEFAULT_PREVIEW_SAMPLE_LIMIT)
        .min(cap);

    let policy_source = if req.retention_days.is_some() || req.archive_after_days.is_some() {
        "request_override".to_string()
    } else {
        effective_policy.source.clone()
    };

    let retention_cutoff = now - Duration::days(retention_days as i64);
    let archive_cutoff = now - Duration::days(i64::from(archive_after_days));

    Ok(ValidatedDryRunParams {
        operation: req.operation,
        retention_days,
        archive_after_days,
        tenant_id: effective_policy.tenant_id.clone(),
        contract_id: req.contract_id.clone(),
        sample_limit,
        policy_source,
        retention_cutoff,
        archive_cutoff,
    })
}

/// Build actionable operator warnings for a retention/archival dry-run preview.
pub fn build_preview_warnings(
    params: &ValidatedDryRunParams,
    archive_bucket_configured: bool,
) -> Vec<String> {
    let mut warnings = Vec::new();
    if params.retention_days == 0 {
        warnings.push(
            "retention_days is 0; automatic event pruning is disabled for this scope".to_string(),
        );
    } else if u64::from(params.archive_after_days) >= params.retention_days {
        warnings.push(format!(
            "archive_after_days ({}) >= retention_days ({}); events may be pruned before archival",
            params.archive_after_days, params.retention_days
        ));
    }
    if matches!(
        params.operation,
        RetentionOperationKind::Archive | RetentionOperationKind::All
    ) && !archive_bucket_configured
    {
        warnings.push(
            "ARCHIVE_S3_BUCKET is not configured; live archival is currently disabled".to_string(),
        );
    }
    warnings
}

fn estimated_compression_ratio(algorithm: CompressionAlgorithm) -> f64 {
    match algorithm {
        CompressionAlgorithm::None => 1.0,
        CompressionAlgorithm::Gzip => 0.35,
        CompressionAlgorithm::Zstd => 0.25,
    }
}

/// Pure, non-mutating simulation of `RetentionPolicy` over a slice of candidates.
pub fn preview_tier_transitions(
    policy: &RetentionPolicy,
    candidates: &[RetentionCandidate],
    now_unix: u64,
) -> TierPreviewSummary {
    let mut summary = TierPreviewSummary::default();
    for candidate in candidates {
        summary.candidates_evaluated += 1;
        summary.bytes_before_total += candidate.size_bytes;

        let age_secs = now_unix.saturating_sub(candidate.created_at_unix);
        let action = policy.evaluate(candidate.tier, age_secs);

        let bytes_after = match action {
            RetentionAction::Retain => {
                summary.would_retain += 1;
                candidate.size_bytes
            }
            RetentionAction::Delete => {
                summary.would_delete += 1;
                0
            }
            RetentionAction::MoveTier { to, compression } => {
                match to {
                    StorageTier::Warm => summary.would_move_to_warm += 1,
                    StorageTier::Cold => summary.would_move_to_cold += 1,
                    StorageTier::Hot => {}
                }
                (candidate.size_bytes as f64 * estimated_compression_ratio(compression)) as u64
            }
        };

        summary.estimated_bytes_after_total += bytes_after;
    }

    summary.estimated_bytes_saved = summary
        .bytes_before_total
        .saturating_sub(summary.estimated_bytes_after_total);
    summary
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_effective() -> EffectiveRetentionPolicy {
        EffectiveRetentionPolicy {
            tenant_id: Some("tenant-a".to_string()),
            retention_days: 90,
            archive_after_days: 30,
            hot_to_warm_days: None,
            warm_to_cold_days: None,
            source: "global_default".to_string(),
        }
    }

    #[test]
    fn validates_and_clamps_dry_run_request() {
        let now = Utc::now();
        let req = RetentionDryRunRequest {
            operation: RetentionOperationKind::All,
            retention_days: Some(60),
            archive_after_days: Some(14),
            tenant_id: Some("tenant-a".to_string()),
            contract_id: None,
            sample_limit: Some(500),
        };
        let validated =
            validate_dry_run_request(&req, &default_effective(), 50, 3650, now).expect("valid");
        assert_eq!(validated.retention_days, 60);
        assert_eq!(validated.archive_after_days, 14);
        assert_eq!(validated.sample_limit, 50);
        assert_eq!(validated.policy_source, "request_override");
    }

    #[test]
    fn rejects_invalid_dry_run_inputs() {
        let now = Utc::now();
        let zero_archive = RetentionDryRunRequest {
            archive_after_days: Some(0),
            ..Default::default()
        };
        assert!(validate_dry_run_request(&zero_archive, &default_effective(), 50, 3650, now).is_err());

        let excessive = RetentionDryRunRequest {
            retention_days: Some(10_000),
            ..Default::default()
        };
        assert!(validate_dry_run_request(&excessive, &default_effective(), 50, 3650, now).is_err());
    }

    #[test]
    fn emits_operator_warnings_when_archive_exceeds_retention_or_bucket_missing() {
        let now = Utc::now();
        let req = RetentionDryRunRequest {
            operation: RetentionOperationKind::All,
            retention_days: Some(15),
            archive_after_days: Some(30),
            ..Default::default()
        };
        let validated =
            validate_dry_run_request(&req, &default_effective(), 50, 3650, now).expect("valid");
        let warnings = build_preview_warnings(&validated, false);
        assert_eq!(warnings.len(), 2);
    }

    #[test]
    fn preview_tier_transitions_is_pure_and_accurate() {
        let policy = RetentionPolicy::standard("default");
        let now = 400 * 24 * 3600;
        let candidates = vec![
            RetentionCandidate {
                id: "recent".into(),
                tier: StorageTier::Hot,
                created_at_unix: now - 3600,
                size_bytes: 1_000,
            },
            RetentionCandidate {
                id: "warm_due".into(),
                tier: StorageTier::Hot,
                created_at_unix: now - 10 * 24 * 3600,
                size_bytes: 10_000,
            },
            RetentionCandidate {
                id: "cold_due".into(),
                tier: StorageTier::Warm,
                created_at_unix: now - 60 * 24 * 3600,
                size_bytes: 20_000,
            },
            RetentionCandidate {
                id: "delete_due".into(),
                tier: StorageTier::Cold,
                created_at_unix: now - 380 * 24 * 3600,
                size_bytes: 5_000,
            },
        ];

        let summary = preview_tier_transitions(&policy, &candidates, now);
        assert_eq!(summary.candidates_evaluated, 4);
        assert_eq!(summary.would_retain, 1);
        assert_eq!(summary.would_move_to_warm, 1);
        assert_eq!(summary.would_move_to_cold, 1);
        assert_eq!(summary.would_delete, 1);
        assert_eq!(summary.bytes_before_total, 36_000);
        assert!(summary.estimated_bytes_saved > 0);
    }
}
