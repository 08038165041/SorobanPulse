//! Configurable per-tenant event retention policies (Issue #1756).
//!
//! Allows operators to configure retention windows (`retention_days`,
//! `archive_after_days`, and optional storage-tier thresholds) per tenant while
//! preserving existing global defaults (`RETENTION_DAYS`, `ARCHIVE_AFTER_DAYS`)
//! for tenants without an explicit override.

use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

const MAX_TENANT_ID_LEN: usize = 64;
pub const DEFAULT_MIN_RETENTION_DAYS: u64 = 1;
pub const DEFAULT_MAX_RETENTION_DAYS: u64 = 3_650;

/// Per-tenant event retention and archival policy override.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct TenantRetentionPolicy {
    /// Tenant identifier (alphanumeric, `-`, `_`, 1..=64 chars).
    pub tenant_id: String,
    /// Number of days to retain events for this tenant. `0` disables pruning.
    pub retention_days: u64,
    /// Optional archival threshold in days; defaults to global `ARCHIVE_AFTER_DAYS`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive_after_days: Option<u32>,
    /// Optional hot-to-warm tier transition threshold in days.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hot_to_warm_days: Option<u32>,
    /// Optional warm-to-cold tier transition threshold in days.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warm_to_cold_days: Option<u32>,
    /// Whether this override is currently active. When `false`, global defaults apply.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    /// Last modification timestamp (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

fn default_enabled() -> bool {
    true
}

/// Resolved retention policy actually applied to a tenant (or globally).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct EffectiveRetentionPolicy {
    pub tenant_id: Option<String>,
    pub retention_days: u64,
    pub archive_after_days: u32,
    pub hot_to_warm_days: Option<u32>,
    pub warm_to_cold_days: Option<u32>,
    /// `"tenant_override"` when an active per-tenant policy applies, `"global_default"` otherwise.
    pub source: String,
}

/// Validate a tenant identifier against injection or path traversal characters.
pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    if tenant_id.is_empty() || tenant_id.len() > MAX_TENANT_ID_LEN {
        return Err(format!(
            "tenant_id must be between 1 and {MAX_TENANT_ID_LEN} characters"
        ));
    }
    if !tenant_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
    {
        return Err(
            "tenant_id must contain only ASCII alphanumeric characters, '_' or '-'".to_string(),
        );
    }
    Ok(())
}

/// Validate a per-tenant retention policy against configured safety bounds.
pub fn validate_tenant_retention_policy(
    policy: &TenantRetentionPolicy,
    min_days: u64,
    max_days: u64,
) -> Result<(), String> {
    validate_tenant_id(&policy.tenant_id)?;

    if policy.retention_days != 0 {
        if policy.retention_days < min_days {
            return Err(format!(
                "retention_days ({}) must be 0 (retain forever) or >= {}",
                policy.retention_days, min_days
            ));
        }
        if policy.retention_days > max_days {
            return Err(format!(
                "retention_days ({}) exceeds maximum allowed ({})",
                policy.retention_days, max_days
            ));
        }
    }

    if let Some(archive_days) = policy.archive_after_days {
        if archive_days == 0 {
            return Err("archive_after_days must be >= 1 when specified".to_string());
        }
        if policy.retention_days > 0 && u64::from(archive_days) > policy.retention_days {
            return Err(format!(
                "archive_after_days ({archive_days}) cannot exceed retention_days ({})",
                policy.retention_days
            ));
        }
    }

    if let (Some(hw), Some(wc)) = (policy.hot_to_warm_days, policy.warm_to_cold_days) {
        if hw > wc {
            return Err(format!(
                "hot_to_warm_days ({hw}) cannot exceed warm_to_cold_days ({wc})"
            ));
        }
    }

    if let Some(wc) = policy.warm_to_cold_days {
        if policy.retention_days > 0 && u64::from(wc) > policy.retention_days {
            return Err(format!(
                "warm_to_cold_days ({wc}) cannot exceed retention_days ({})",
                policy.retention_days
            ));
        }
    }

    Ok(())
}

#[derive(Debug, Deserialize)]
struct EnvPolicyEntry {
    retention_days: u64,
    #[serde(default)]
    archive_after_days: Option<u32>,
    #[serde(default)]
    hot_to_warm_days: Option<u32>,
    #[serde(default)]
    warm_to_cold_days: Option<u32>,
    #[serde(default = "default_enabled")]
    enabled: bool,
}

/// Parse `TENANT_RETENTION_POLICIES` from either JSON object format:
/// `{"tenant-a": {"retention_days": 30, "archive_after_days": 7}}`
/// or compact CSV format: `tenant-a=30,tenant-b=180`.
pub fn parse_tenant_retention_env(
    raw: &str,
    min_days: u64,
    max_days: u64,
) -> Result<HashMap<String, TenantRetentionPolicy>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(HashMap::new());
    }

    let mut policies = HashMap::new();

    if trimmed.starts_with('{') {
        let parsed: HashMap<String, EnvPolicyEntry> = serde_json::from_str(trimmed)
            .map_err(|e| format!("invalid TENANT_RETENTION_POLICIES JSON: {e}"))?;
        for (tenant_id, entry) in parsed {
            let policy = TenantRetentionPolicy {
                tenant_id: tenant_id.clone(),
                retention_days: entry.retention_days,
                archive_after_days: entry.archive_after_days,
                hot_to_warm_days: entry.hot_to_warm_days,
                warm_to_cold_days: entry.warm_to_cold_days,
                enabled: entry.enabled,
                updated_at: None,
            };
            validate_tenant_retention_policy(&policy, min_days, max_days)?;
            policies.insert(tenant_id, policy);
        }
    } else {
        for pair in trimmed.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }
            let (tenant_id, days_str) = pair.split_once('=').ok_or_else(|| {
                format!("invalid TENANT_RETENTION_POLICIES entry '{pair}'; expected tenant=days")
            })?;
            let tenant_id = tenant_id.trim().to_string();
            let retention_days: u64 = days_str.trim().parse().map_err(|_| {
                format!("invalid retention_days '{}' for tenant '{}'", days_str.trim(), tenant_id)
            })?;
            let policy = TenantRetentionPolicy {
                tenant_id: tenant_id.clone(),
                retention_days,
                archive_after_days: None,
                hot_to_warm_days: None,
                warm_to_cold_days: None,
                enabled: true,
                updated_at: None,
            };
            validate_tenant_retention_policy(&policy, min_days, max_days)?;
            policies.insert(tenant_id, policy);
        }
    }

    Ok(policies)
}

/// Thread-safe runtime store for per-tenant retention policies.
#[derive(Debug, Default)]
pub struct TenantRetentionPolicyStore {
    overrides: RwLock<HashMap<String, TenantRetentionPolicy>>,
}

impl TenantRetentionPolicyStore {
    pub fn new(initial: HashMap<String, TenantRetentionPolicy>) -> Self {
        Self {
            overrides: RwLock::new(initial),
        }
    }

    /// Resolve the effective retention policy for `tenant_id`, consulting runtime
    /// overrides first, then static config overrides, then global defaults.
    pub fn resolve_effective(
        &self,
        tenant_id: Option<&str>,
        config_policies: &HashMap<String, TenantRetentionPolicy>,
        default_retention_days: u64,
        default_archive_after_days: u32,
    ) -> EffectiveRetentionPolicy {
        if let Some(tid) = tenant_id {
            if let Ok(guard) = self.overrides.read() {
                if let Some(p) = guard.get(tid) {
                    if p.enabled {
                        return EffectiveRetentionPolicy {
                            tenant_id: Some(tid.to_string()),
                            retention_days: p.retention_days,
                            archive_after_days: p
                                .archive_after_days
                                .unwrap_or(default_archive_after_days),
                            hot_to_warm_days: p.hot_to_warm_days,
                            warm_to_cold_days: p.warm_to_cold_days,
                            source: "tenant_override".to_string(),
                        };
                    }
                }
            }
            if let Some(p) = config_policies.get(tid) {
                if p.enabled {
                    return EffectiveRetentionPolicy {
                        tenant_id: Some(tid.to_string()),
                        retention_days: p.retention_days,
                        archive_after_days: p
                            .archive_after_days
                            .unwrap_or(default_archive_after_days),
                        hot_to_warm_days: p.hot_to_warm_days,
                        warm_to_cold_days: p.warm_to_cold_days,
                        source: "tenant_override".to_string(),
                    };
                }
            }
        }

        EffectiveRetentionPolicy {
            tenant_id: tenant_id.map(ToOwned::to_owned),
            retention_days: default_retention_days,
            archive_after_days: default_archive_after_days,
            hot_to_warm_days: None,
            warm_to_cold_days: None,
            source: "global_default".to_string(),
        }
    }

    /// Insert or update a tenant's retention policy after validating bounds.
    pub fn upsert(
        &self,
        mut policy: TenantRetentionPolicy,
        min_days: u64,
        max_days: u64,
    ) -> Result<TenantRetentionPolicy, String> {
        validate_tenant_retention_policy(&policy, min_days, max_days)?;
        policy.updated_at = Some(Utc::now());
        let mut guard = self
            .overrides
            .write()
            .map_err(|_| "tenant retention policy store lock poisoned".to_string())?;
        guard.insert(policy.tenant_id.clone(), policy.clone());
        Ok(policy)
    }

    /// Fetch a stored runtime override for `tenant_id`.
    pub fn get(&self, tenant_id: &str) -> Option<TenantRetentionPolicy> {
        self.overrides
            .read()
            .ok()
            .and_then(|g| g.get(tenant_id).cloned())
    }

    /// Delete a stored runtime override for `tenant_id`.
    pub fn delete(&self, tenant_id: &str) -> bool {
        self.overrides
            .write()
            .ok()
            .and_then(|mut g| g.remove(tenant_id))
            .is_some()
    }

    /// List all active/stored overrides merged with static config policies.
    pub fn list_merged(
        &self,
        config_policies: &HashMap<String, TenantRetentionPolicy>,
    ) -> Vec<TenantRetentionPolicy> {
        let mut merged = config_policies.clone();
        if let Ok(guard) = self.overrides.read() {
            for (k, v) in guard.iter() {
                merged.insert(k.clone(), v.clone());
            }
        }
        let mut items: Vec<TenantRetentionPolicy> = merged.into_values().collect();
        items.sort_by(|a, b| a.tenant_id.cmp(&b.tenant_id));
        items
    }
}

static GLOBAL_TENANT_RETENTION_STORE: OnceLock<TenantRetentionPolicyStore> = OnceLock::new();

pub fn global_tenant_retention_store() -> &'static TenantRetentionPolicyStore {
    GLOBAL_TENANT_RETENTION_STORE.get_or_init(TenantRetentionPolicyStore::default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_json_and_csv_env_formats() {
        let json = r#"{"tenant-a":{"retention_days":30,"archive_after_days":7},"tenant-b":{"retention_days":0}}"#;
        let parsed = parse_tenant_retention_env(json, 1, 3650).expect("valid json");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed["tenant-a"].retention_days, 30);
        assert_eq!(parsed["tenant-a"].archive_after_days, Some(7));
        assert_eq!(parsed["tenant-b"].retention_days, 0);

        let csv = "alpha=14, beta_2=180";
        let parsed_csv = parse_tenant_retention_env(csv, 1, 3650).expect("valid csv");
        assert_eq!(parsed_csv["alpha"].retention_days, 14);
        assert_eq!(parsed_csv["beta_2"].retention_days, 180);
    }

    #[test]
    fn rejects_invalid_bounds_and_tenant_ids() {
        let bad_tenant = TenantRetentionPolicy {
            tenant_id: "../admin".to_string(),
            retention_days: 30,
            archive_after_days: None,
            hot_to_warm_days: None,
            warm_to_cold_days: None,
            enabled: true,
            updated_at: None,
        };
        assert!(validate_tenant_retention_policy(&bad_tenant, 1, 3650).is_err());

        let bad_archive = TenantRetentionPolicy {
            tenant_id: "tenant-a".to_string(),
            retention_days: 15,
            archive_after_days: Some(30),
            hot_to_warm_days: None,
            warm_to_cold_days: None,
            enabled: true,
            updated_at: None,
        };
        assert!(validate_tenant_retention_policy(&bad_archive, 1, 3650).is_err());

        let out_of_range = TenantRetentionPolicy {
            tenant_id: "tenant-a".to_string(),
            retention_days: 9999,
            archive_after_days: None,
            hot_to_warm_days: None,
            warm_to_cold_days: None,
            enabled: true,
            updated_at: None,
        };
        assert!(validate_tenant_retention_policy(&out_of_range, 1, 3650).is_err());
    }

    #[test]
    fn resolves_tenant_override_and_falls_back_to_global_default() {
        let store = TenantRetentionPolicyStore::default();
        let static_map = HashMap::new();

        // Fallback when no override exists.
        let eff = store.resolve_effective(Some("tenant-x"), &static_map, 90, 30);
        assert_eq!(eff.retention_days, 90);
        assert_eq!(eff.archive_after_days, 30);
        assert_eq!(eff.source, "global_default");

        // Upsert override for tenant-x.
        store
            .upsert(
                TenantRetentionPolicy {
                    tenant_id: "tenant-x".to_string(),
                    retention_days: 45,
                    archive_after_days: Some(10),
                    hot_to_warm_days: Some(7),
                    warm_to_cold_days: Some(21),
                    enabled: true,
                    updated_at: None,
                },
                1,
                3650,
            )
            .expect("upsert succeeds");

        let eff_override = store.resolve_effective(Some("tenant-x"), &static_map, 90, 30);
        assert_eq!(eff_override.retention_days, 45);
        assert_eq!(eff_override.archive_after_days, 10);
        assert_eq!(eff_override.source, "tenant_override");

        // Other tenants remain unaffected.
        let eff_other = store.resolve_effective(Some("tenant-y"), &static_map, 90, 30);
        assert_eq!(eff_other.retention_days, 90);
        assert_eq!(eff_other.source, "global_default");

        assert!(store.delete("tenant-x"));
        let eff_after_delete = store.resolve_effective(Some("tenant-x"), &static_map, 90, 30);
        assert_eq!(eff_after_delete.retention_days, 90);
        assert_eq!(eff_after_delete.source, "global_default");
    }
}
