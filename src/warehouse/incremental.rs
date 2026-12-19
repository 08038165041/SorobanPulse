//! Incremental (watermark-based) load support with resumable checkpoints for warehouse exports.
//!
//! Issue #1750: Adds tenant-isolated, resumable checkpoints so interrupted
//! multi-batch incremental exports can resume cleanly from the last committed
//! `(watermark, event_id)` position without re-exporting already committed
//! batches or skipping rows that share an identical timestamp.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{OnceLock, RwLock};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::Utc;
use serde::{Deserialize, Serialize};

use super::{
    WarehouseError, WarehouseExportConfig, WarehouseExportResult, WarehouseExporter, WarehouseKind,
};

const MAX_IDENTIFIER_LEN: usize = 128;
const MAX_RESUME_TOKEN_LEN: usize = 1024;
const DEFAULT_TIE_BREAKER_COLUMN: &str = "event_id";

/// Lifecycle status of a warehouse incremental export checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointStatus {
    InProgress,
    Completed,
    Failed,
}

/// Persisted state for a resumable warehouse incremental export.
///
/// Never stores credentials, OAuth tokens, or raw secret values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportCheckpoint {
    pub checkpoint_id: String,
    pub tenant_id: Option<String>,
    pub kind: String,
    pub dataset_or_schema: String,
    pub table: String,
    pub watermark_column: String,
    pub last_watermark: Option<String>,
    pub last_event_id: Option<String>,
    pub rows_exported: u64,
    pub batches_completed: u32,
    pub status: CheckpointStatus,
    pub updated_at: String,
    pub resume_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ResumeTokenPayload {
    v: u8,
    checkpoint_id: String,
    tenant_id: Option<String>,
    kind: String,
    dataset_or_schema: String,
    table: String,
    last_watermark: Option<String>,
    last_event_id: Option<String>,
}

/// Result of a resumable incremental export, including checkpoint metadata even
/// when a run is partially committed before a mid-export failure.
#[derive(Debug, Clone)]
pub struct ResumableExportResult {
    pub export: WarehouseExportResult,
    pub checkpoint: ExportCheckpoint,
    pub resumed_from_watermark: Option<String>,
}

/// Error returned by a resumable incremental export that also carries the last
/// committed checkpoint so callers can resume from that exact boundary.
#[derive(Debug, Clone)]
pub struct ResumableExportError {
    pub error: WarehouseError,
    pub checkpoint: Option<ExportCheckpoint>,
}

impl std::fmt::Display for ResumableExportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

impl std::error::Error for ResumableExportError {}

/// Validate an untrusted identifier (dataset/schema, table, column, or tenant ID).
pub fn validate_checkpoint_identifier(value: &str, field: &str) -> Result<(), WarehouseError> {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_LEN {
        return Err(WarehouseError::Validation(format!(
            "{field} must be between 1 and {MAX_IDENTIFIER_LEN} characters"
        )));
    }
    if value.contains("..") || value.contains('/') || value.contains('\\') {
        return Err(WarehouseError::Validation(format!(
            "{field} contains forbidden path characters"
        )));
    }
    if !value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(WarehouseError::Validation(format!(
            "{field} must contain only ASCII alphanumeric characters, '_', '-', or '.'"
        )));
    }
    Ok(())
}

/// Build a deterministic, tenant-isolated checkpoint identifier.
pub fn build_checkpoint_id(
    tenant_id: Option<&str>,
    kind: WarehouseKind,
    dataset_or_schema: &str,
    table: &str,
) -> Result<String, WarehouseError> {
    if let Some(tid) = tenant_id {
        validate_checkpoint_identifier(tid, "tenant_id")?;
    }
    validate_checkpoint_identifier(dataset_or_schema, "dataset_or_schema")?;
    validate_checkpoint_identifier(table, "table")?;

    let scope = tenant_id.unwrap_or("global");
    Ok(format!("{scope}:{kind}:{dataset_or_schema}:{table}"))
}

/// Encode an opaque, URL-safe resume token for a checkpoint.
pub fn encode_resume_token(checkpoint: &ExportCheckpoint) -> Result<String, WarehouseError> {
    let payload = ResumeTokenPayload {
        v: 1,
        checkpoint_id: checkpoint.checkpoint_id.clone(),
        tenant_id: checkpoint.tenant_id.clone(),
        kind: checkpoint.kind.clone(),
        dataset_or_schema: checkpoint.dataset_or_schema.clone(),
        table: checkpoint.table.clone(),
        last_watermark: checkpoint.last_watermark.clone(),
        last_event_id: checkpoint.last_event_id.clone(),
    };
    let bytes = serde_json::to_vec(&payload)
        .map_err(|e| WarehouseError::Serialization(format!("failed to encode resume token: {e}")))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// Decode and validate a caller-supplied resume token.
fn decode_resume_token(token: &str) -> Result<ResumeTokenPayload, WarehouseError> {
    if token.is_empty() || token.len() > MAX_RESUME_TOKEN_LEN {
        return Err(WarehouseError::Validation(
            "resume_token is empty or exceeds maximum length".to_string(),
        ));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(token.as_bytes())
        .map_err(|_| WarehouseError::Validation("resume_token is not valid base64url".to_string()))?;
    let payload: ResumeTokenPayload = serde_json::from_slice(&decoded)
        .map_err(|_| WarehouseError::Validation("resume_token payload is malformed".to_string()))?;
    if payload.v != 1 {
        return Err(WarehouseError::Validation(format!(
            "unsupported resume_token version: {}",
            payload.v
        )));
    }
    if let Some(ref tid) = payload.tenant_id {
        validate_checkpoint_identifier(tid, "tenant_id")?;
    }
    validate_checkpoint_identifier(&payload.dataset_or_schema, "dataset_or_schema")?;
    validate_checkpoint_identifier(&payload.table, "table")?;
    Ok(payload)
}

/// Persistence abstraction for warehouse export checkpoints.
pub trait CheckpointStore: Send + Sync {
    fn get(&self, checkpoint_id: &str) -> Result<Option<ExportCheckpoint>, WarehouseError>;
    fn save(&self, checkpoint: &ExportCheckpoint) -> Result<(), WarehouseError>;
    fn delete(&self, checkpoint_id: &str) -> Result<bool, WarehouseError>;
    fn list(&self, tenant_id: Option<&str>) -> Result<Vec<ExportCheckpoint>, WarehouseError>;
}

/// Thread-safe in-memory checkpoint store.
#[derive(Debug, Default)]
pub struct InMemoryCheckpointStore {
    inner: RwLock<HashMap<String, ExportCheckpoint>>,
}

impl InMemoryCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl CheckpointStore for InMemoryCheckpointStore {
    fn get(&self, checkpoint_id: &str) -> Result<Option<ExportCheckpoint>, WarehouseError> {
        let guard = self
            .inner
            .read()
            .map_err(|_| WarehouseError::Checkpoint("checkpoint store lock poisoned".to_string()))?;
        Ok(guard.get(checkpoint_id).cloned())
    }

    fn save(&self, checkpoint: &ExportCheckpoint) -> Result<(), WarehouseError> {
        let mut guard = self
            .inner
            .write()
            .map_err(|_| WarehouseError::Checkpoint("checkpoint store lock poisoned".to_string()))?;
        guard.insert(checkpoint.checkpoint_id.clone(), checkpoint.clone());
        Ok(())
    }

    fn delete(&self, checkpoint_id: &str) -> Result<bool, WarehouseError> {
        let mut guard = self
            .inner
            .write()
            .map_err(|_| WarehouseError::Checkpoint("checkpoint store lock poisoned".to_string()))?;
        Ok(guard.remove(checkpoint_id).is_some())
    }

    fn list(&self, tenant_id: Option<&str>) -> Result<Vec<ExportCheckpoint>, WarehouseError> {
        let guard = self
            .inner
            .read()
            .map_err(|_| WarehouseError::Checkpoint("checkpoint store lock poisoned".to_string()))?;
        let mut items: Vec<ExportCheckpoint> = guard
            .values()
            .filter(|cp| match tenant_id {
                Some(tid) => cp.tenant_id.as_deref() == Some(tid),
                None => true,
            })
            .cloned()
            .collect();
        items.sort_by(|a, b| a.checkpoint_id.cmp(&b.checkpoint_id));
        Ok(items)
    }
}

/// File-backed checkpoint store using atomic write-then-rename.
#[derive(Debug, Clone)]
pub struct FileCheckpointStore {
    dir: PathBuf,
}

impl FileCheckpointStore {
    pub fn new(dir: impl AsRef<Path>) -> Result<Self, WarehouseError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to create checkpoint directory: {e}"))
        })?;
        Ok(Self { dir })
    }

    fn path_for(&self, checkpoint_id: &str) -> Result<PathBuf, WarehouseError> {
        if checkpoint_id.is_empty()
            || checkpoint_id.contains("..")
            || checkpoint_id.contains('/')
            || checkpoint_id.contains('\\')
        {
            return Err(WarehouseError::Validation(
                "invalid checkpoint_id".to_string(),
            ));
        }
        let encoded = URL_SAFE_NO_PAD.encode(checkpoint_id.as_bytes());
        Ok(self.dir.join(format!("{encoded}.json")))
    }
}

impl CheckpointStore for FileCheckpointStore {
    fn get(&self, checkpoint_id: &str) -> Result<Option<ExportCheckpoint>, WarehouseError> {
        let path = self.path_for(checkpoint_id)?;
        if !path.exists() {
            return Ok(None);
        }
        let data = fs::read_to_string(&path).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to read checkpoint file: {e}"))
        })?;
        let cp: ExportCheckpoint = serde_json::from_str(&data).map_err(|e| {
            WarehouseError::Serialization(format!("failed to parse checkpoint JSON: {e}"))
        })?;
        Ok(Some(cp))
    }

    fn save(&self, checkpoint: &ExportCheckpoint) -> Result<(), WarehouseError> {
        let path = self.path_for(&checkpoint.checkpoint_id)?;
        let tmp_path = path.with_extension("json.tmp");
        let serialized = serde_json::to_string_pretty(checkpoint).map_err(|e| {
            WarehouseError::Serialization(format!("failed to serialize checkpoint: {e}"))
        })?;
        fs::write(&tmp_path, serialized).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to write temporary checkpoint file: {e}"))
        })?;
        fs::rename(&tmp_path, &path).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to commit checkpoint file: {e}"))
        })?;
        Ok(())
    }

    fn delete(&self, checkpoint_id: &str) -> Result<bool, WarehouseError> {
        let path = self.path_for(checkpoint_id)?;
        if !path.exists() {
            return Ok(false);
        }
        fs::remove_file(&path).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to remove checkpoint file: {e}"))
        })?;
        Ok(true)
    }

    fn list(&self, tenant_id: Option<&str>) -> Result<Vec<ExportCheckpoint>, WarehouseError> {
        let mut items = Vec::new();
        let entries = fs::read_dir(&self.dir).map_err(|e| {
            WarehouseError::Checkpoint(format!("failed to read checkpoint directory: {e}"))
        })?;
        for entry in entries {
            let entry = match entry {
                Ok(e) => e,
                Err(_) => continue,
            };
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                continue;
            }
            if let Ok(raw) = fs::read_to_string(&path) {
                if let Ok(cp) = serde_json::from_str::<ExportCheckpoint>(&raw) {
                    if tenant_id.map_or(true, |tid| cp.tenant_id.as_deref() == Some(tid)) {
                        items.push(cp);
                    }
                }
            }
        }
        items.sort_by(|a, b| a.checkpoint_id.cmp(&b.checkpoint_id));
        Ok(items)
    }
}

/// Process-wide default checkpoint store used by `WatermarkStore` and admin handlers
/// when no external checkpoint directory is configured.
static GLOBAL_CHECKPOINT_STORE: OnceLock<InMemoryCheckpointStore> = OnceLock::new();

pub fn global_checkpoint_store() -> &'static InMemoryCheckpointStore {
    GLOBAL_CHECKPOINT_STORE.get_or_init(InMemoryCheckpointStore::new)
}

/// Tracks the last successfully exported watermark value per `(kind, dataset, table)`.
///
/// Preserves the existing public API while delegating to the global checkpoint store.
pub struct WatermarkStore;

impl WatermarkStore {
    /// Fetch the last watermark recorded for a destination table.
    /// Returns `None` if no prior export has run (full load required).
    pub fn get(config: &WarehouseExportConfig) -> Option<String> {
        let key = build_checkpoint_id(None, config.kind, &config.dataset_or_schema, &config.table)
            .ok()?;
        global_checkpoint_store()
            .get(&key)
            .ok()
            .flatten()
            .and_then(|cp| cp.last_watermark)
    }

    /// Persist the newest watermark seen after a successful export.
    pub fn set(config: &WarehouseExportConfig, watermark: &str) {
        let Ok(checkpoint_id) =
            build_checkpoint_id(None, config.kind, &config.dataset_or_schema, &config.table)
        else {
            return;
        };
        let mut checkpoint = global_checkpoint_store()
            .get(&checkpoint_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| ExportCheckpoint {
                checkpoint_id: checkpoint_id.clone(),
                tenant_id: None,
                kind: config.kind.to_string(),
                dataset_or_schema: config.dataset_or_schema.clone(),
                table: config.table.clone(),
                watermark_column: config.watermark_column.clone(),
                last_watermark: None,
                last_event_id: None,
                rows_exported: 0,
                batches_completed: 0,
                status: CheckpointStatus::Completed,
                updated_at: Utc::now().to_rfc3339(),
                resume_token: String::new(),
            });
        checkpoint.last_watermark = Some(watermark.to_string());
        checkpoint.status = CheckpointStatus::Completed;
        checkpoint.updated_at = Utc::now().to_rfc3339();
        if let Ok(token) = encode_resume_token(&checkpoint) {
            checkpoint.resume_token = token;
        }
        let _ = global_checkpoint_store().save(&checkpoint);
    }
}

fn row_watermark_key(row: &serde_json::Value, watermark_column: &str) -> (Option<String>, Option<String>) {
    let wm = row
        .get(watermark_column)
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    let tie = row
        .get(DEFAULT_TIE_BREAKER_COLUMN)
        .or_else(|| row.get("id"))
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    (wm, tie)
}

fn is_after_checkpoint(
    row_wm: Option<&str>,
    row_id: Option<&str>,
    cp_wm: Option<&str>,
    cp_id: Option<&str>,
) -> bool {
    let Some(last_wm) = cp_wm else {
        return true;
    };
    let Some(wm) = row_wm else {
        return true;
    };
    if wm > last_wm {
        return true;
    }
    if wm < last_wm {
        return false;
    }
    match (row_id, cp_id) {
        (Some(rid), Some(cid)) => rid > cid,
        _ => false,
    }
}

/// Filters `rows` down to those newer than the stored watermark, exports
/// them in checkpointed batches, then advances the watermark on success.
///
/// Preserves the exact legacy signature for backward compatibility.
pub fn export_incremental(
    exporter: &dyn WarehouseExporter,
    config: &WarehouseExportConfig,
    rows: &[serde_json::Value],
) -> Result<WarehouseExportResult, WarehouseError> {
    export_incremental_resumable(exporter, config, rows, global_checkpoint_store(), None, None)
        .map(|res| res.export)
        .map_err(|err| err.error)
}

/// Resumable incremental export with per-batch checkpoint commits and tenant isolation.
///
/// If a batch fails mid-run, the checkpoint is persisted at the last successfully
/// exported batch with `CheckpointStatus::Failed` so a subsequent call with the
/// returned checkpoint / `resume_token` continues without duplicating committed rows.
pub fn export_incremental_resumable(
    exporter: &dyn WarehouseExporter,
    config: &WarehouseExportConfig,
    rows: &[serde_json::Value],
    store: &dyn CheckpointStore,
    tenant_id: Option<&str>,
    resume_token: Option<&str>,
) -> Result<ResumableExportResult, ResumableExportError> {
    if config.batch_size == 0 {
        return Err(ResumableExportError {
            error: WarehouseError::Validation("batch_size must be > 0".to_string()),
            checkpoint: None,
        });
    }
    if let Err(e) = validate_checkpoint_identifier(&config.watermark_column, "watermark_column") {
        return Err(ResumableExportError {
            error: e,
            checkpoint: None,
        });
    }

    let checkpoint_id = match build_checkpoint_id(
        tenant_id,
        config.kind,
        &config.dataset_or_schema,
        &config.table,
    ) {
        Ok(id) => id,
        Err(e) => {
            return Err(ResumableExportError {
                error: e,
                checkpoint: None,
            })
        }
    };

    let mut checkpoint = match store.get(&checkpoint_id) {
        Ok(Some(existing)) => {
            if existing.tenant_id.as_deref() != tenant_id {
                return Err(ResumableExportError {
                    error: WarehouseError::Auth(
                        "checkpoint tenant mismatch".to_string(),
                    ),
                    checkpoint: None,
                });
            }
            existing
        }
        Ok(None) => ExportCheckpoint {
            checkpoint_id: checkpoint_id.clone(),
            tenant_id: tenant_id.map(ToOwned::to_owned),
            kind: config.kind.to_string(),
            dataset_or_schema: config.dataset_or_schema.clone(),
            table: config.table.clone(),
            watermark_column: config.watermark_column.clone(),
            last_watermark: None,
            last_event_id: None,
            rows_exported: 0,
            batches_completed: 0,
            status: CheckpointStatus::InProgress,
            updated_at: Utc::now().to_rfc3339(),
            resume_token: String::new(),
        },
        Err(e) => {
            return Err(ResumableExportError {
                error: e,
                checkpoint: None,
            })
        }
    };

    if let Some(token) = resume_token {
        let decoded = match decode_resume_token(token) {
            Ok(p) => p,
            Err(e) => {
                return Err(ResumableExportError {
                    error: e,
                    checkpoint: Some(checkpoint),
                })
            }
        };
        if decoded.tenant_id.as_deref() != tenant_id
            || decoded.checkpoint_id != checkpoint_id
            || decoded.kind != config.kind.to_string()
            || decoded.dataset_or_schema != config.dataset_or_schema
            || decoded.table != config.table
        {
            return Err(ResumableExportError {
                error: WarehouseError::Validation(
                    "resume_token does not match target warehouse destination or tenant"
                        .to_string(),
                ),
                checkpoint: Some(checkpoint),
            });
        }
        checkpoint.last_watermark = decoded.last_watermark;
        checkpoint.last_event_id = decoded.last_event_id;
    }

    let resumed_from_watermark = checkpoint.last_watermark.clone();

    let mut pending: Vec<(Option<String>, Option<String>, serde_json::Value)> = rows
        .iter()
        .filter_map(|row| {
            let (wm, tie) = row_watermark_key(row, &config.watermark_column);
            if is_after_checkpoint(
                wm.as_deref(),
                tie.as_deref(),
                checkpoint.last_watermark.as_deref(),
                checkpoint.last_event_id.as_deref(),
            ) {
                Some((wm, tie, row.clone()))
            } else {
                None
            }
        })
        .collect();

    // Sort deterministically by (watermark, event_id) so per-batch checkpoint
    // boundaries are strictly monotonic and resumable.
    pending.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    let mut aggregate = WarehouseExportResult {
        rows_exported: 0,
        batches: 0,
        last_watermark: checkpoint.last_watermark.clone(),
        errors: Vec::new(),
    };

    for chunk in pending.chunks(config.batch_size) {
        let batch_rows: Vec<serde_json::Value> = chunk.iter().map(|(_, _, r)| r.clone()).collect();
        match exporter.export_rows(config, &batch_rows) {
            Ok(batch_res) => {
                aggregate.rows_exported += batch_res.rows_exported;
                aggregate.batches += batch_res.batches;
                aggregate.errors.extend(batch_res.errors);

                if let Some((wm, tie, _)) = chunk.last() {
                    if wm.is_some() {
                        checkpoint.last_watermark = wm.clone();
                        checkpoint.last_event_id = tie.clone();
                        aggregate.last_watermark = wm.clone();
                    }
                }
                checkpoint.rows_exported += batch_res.rows_exported;
                checkpoint.batches_completed += batch_res.batches;
                checkpoint.status = CheckpointStatus::InProgress;
                checkpoint.updated_at = Utc::now().to_rfc3339();
                checkpoint.resume_token = encode_resume_token(&checkpoint).map_err(|e| {
                    ResumableExportError {
                        error: e,
                        checkpoint: Some(checkpoint.clone()),
                    }
                })?;

                if let Err(e) = store.save(&checkpoint) {
                    return Err(ResumableExportError {
                        error: e,
                        checkpoint: Some(checkpoint),
                    });
                }
            }
            Err(err) => {
                checkpoint.status = CheckpointStatus::Failed;
                checkpoint.updated_at = Utc::now().to_rfc3339();
                if let Ok(token) = encode_resume_token(&checkpoint) {
                    checkpoint.resume_token = token;
                }
                let _ = store.save(&checkpoint);
                return Err(ResumableExportError {
                    error: err,
                    checkpoint: Some(checkpoint),
                });
            }
        }
    }

    checkpoint.status = CheckpointStatus::Completed;
    checkpoint.updated_at = Utc::now().to_rfc3339();
    checkpoint.resume_token =
        encode_resume_token(&checkpoint).map_err(|e| ResumableExportError {
            error: e,
            checkpoint: Some(checkpoint.clone()),
        })?;
    if let Err(e) = store.save(&checkpoint) {
        return Err(ResumableExportError {
            error: e,
            checkpoint: Some(checkpoint),
        });
    }

    Ok(ResumableExportResult {
        export: aggregate,
        checkpoint,
        resumed_from_watermark,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailAfterNExporter {
        fail_on_call: usize,
        calls: AtomicUsize,
        exported_ids: RwLock<Vec<String>>,
    }

    impl FailAfterNExporter {
        fn new(fail_on_call: usize) -> Self {
            Self {
                fail_on_call,
                calls: AtomicUsize::new(0),
                exported_ids: RwLock::new(Vec::new()),
            }
        }

        fn ids(&self) -> Vec<String> {
            self.exported_ids.read().unwrap().clone()
        }
    }

    impl WarehouseExporter for FailAfterNExporter {
        fn ensure_schema(&self, _config: &WarehouseExportConfig) -> Result<(), WarehouseError> {
            Ok(())
        }

        fn export_rows(
            &self,
            _config: &WarehouseExportConfig,
            rows: &[serde_json::Value],
        ) -> Result<WarehouseExportResult, WarehouseError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_on_call > 0 && call == self.fail_on_call {
                return Err(WarehouseError::Network("simulated transient failure".into()));
            }
            let mut ids = self.exported_ids.write().unwrap();
            for r in rows {
                if let Some(id) = r.get("event_id").and_then(|v| v.as_str()) {
                    ids.push(id.to_string());
                }
            }
            Ok(WarehouseExportResult {
                rows_exported: rows.len() as u64,
                batches: 1,
                last_watermark: None,
                errors: Vec::new(),
            })
        }
    }

    fn sample_rows() -> Vec<serde_json::Value> {
        vec![
            serde_json::json!({"event_id": "e1", "ingested_at": "2026-01-01T00:00:01Z"}),
            serde_json::json!({"event_id": "e2", "ingested_at": "2026-01-01T00:00:02Z"}),
            serde_json::json!({"event_id": "e3", "ingested_at": "2026-01-01T00:00:02Z"}),
            serde_json::json!({"event_id": "e4", "ingested_at": "2026-01-01T00:00:03Z"}),
            serde_json::json!({"event_id": "e5", "ingested_at": "2026-01-01T00:00:04Z"}),
        ]
    }

    #[test]
    fn resumes_from_last_committed_batch_without_duplicates_or_skips() {
        let store = InMemoryCheckpointStore::new();
        let config = WarehouseExportConfig {
            batch_size: 2,
            ..WarehouseExportConfig::default()
        };
        let rows = sample_rows();

        // Fail on batch 2: batch 1 (e1, e2) commits; e3 shares timestamp with e2.
        let failing = FailAfterNExporter::new(2);
        let err = export_incremental_resumable(
            &failing,
            &config,
            &rows,
            &store,
            Some("tenant-a"),
            None,
        )
        .expect_err("batch 2 should fail");

        let failed_cp = err.checkpoint.expect("checkpoint should be returned on failure");
        assert_eq!(failed_cp.status, CheckpointStatus::Failed);
        assert_eq!(failed_cp.last_watermark.as_deref(), Some("2026-01-01T00:00:02Z"));
        assert_eq!(failed_cp.last_event_id.as_deref(), Some("e2"));
        assert_eq!(failing.ids(), vec!["e1", "e2"]);

        // Resume with the checkpoint token using a healthy exporter.
        let healthy = FailAfterNExporter::new(0);
        let resumed = export_incremental_resumable(
            &healthy,
            &config,
            &rows,
            &store,
            Some("tenant-a"),
            Some(&failed_cp.resume_token),
        )
        .expect("resume should succeed");

        assert_eq!(resumed.checkpoint.status, CheckpointStatus::Completed);
        assert_eq!(resumed.export.rows_exported, 3);
        assert_eq!(healthy.ids(), vec!["e3", "e4", "e5"]);
        assert_eq!(
            resumed.checkpoint.last_watermark.as_deref(),
            Some("2026-01-01T00:00:04Z")
        );
    }

    #[test]
    fn enforces_tenant_isolation_on_resume_token() {
        let store = InMemoryCheckpointStore::new();
        let config = WarehouseExportConfig {
            batch_size: 2,
            ..WarehouseExportConfig::default()
        };
        let rows = sample_rows();
        let exporter = FailAfterNExporter::new(0);

        let first = export_incremental_resumable(
            &exporter,
            &config,
            &rows[..2],
            &store,
            Some("tenant-a"),
            None,
        )
        .expect("first export succeeds");

        let err = export_incremental_resumable(
            &exporter,
            &config,
            &rows,
            &store,
            Some("tenant-b"),
            Some(&first.checkpoint.resume_token),
        )
        .expect_err("cross-tenant resume token must be rejected");

        assert!(matches!(err.error, WarehouseError::Validation(_)));
    }

    #[test]
    fn rejects_invalid_identifiers_and_zero_batch_size() {
        let store = InMemoryCheckpointStore::new();
        let exporter = FailAfterNExporter::new(0);
        let bad_config = WarehouseExportConfig {
            batch_size: 0,
            ..WarehouseExportConfig::default()
        };
        let err = export_incremental_resumable(&exporter, &bad_config, &[], &store, None, None)
            .expect_err("zero batch size must fail");
        assert!(matches!(err.error, WarehouseError::Validation(_)));

        assert!(validate_checkpoint_identifier("../escape", "table").is_err());
        assert!(validate_checkpoint_identifier("valid_table-1.0", "table").is_ok());
    }

    #[test]
    fn file_checkpoint_store_round_trips_and_isolates_tenants() {
        let dir = std::env::temp_dir().join(format!(
            "soroban_pulse_cp_test_{}",
            uuid::Uuid::new_v4()
        ));
        let store = FileCheckpointStore::new(&dir).expect("create store");
        let config = WarehouseExportConfig {
            batch_size: 5,
            ..WarehouseExportConfig::default()
        };
        let exporter = FailAfterNExporter::new(0);
        let rows = sample_rows();

        let res_a = export_incremental_resumable(
            &exporter,
            &config,
            &rows[..2],
            &store,
            Some("tenant-a"),
            None,
        )
        .expect("save tenant-a");
        let _res_b = export_incremental_resumable(
            &exporter,
            &config,
            &rows[..3],
            &store,
            Some("tenant-b"),
            None,
        )
        .expect("save tenant-b");

        let loaded = store
            .get(&res_a.checkpoint.checkpoint_id)
            .expect("get")
            .expect("exists");
        assert_eq!(loaded.tenant_id.as_deref(), Some("tenant-a"));
        assert_eq!(store.list(Some("tenant-a")).expect("list").len(), 1);
        assert_eq!(store.list(None).expect("list all").len(), 2);
        assert!(store.delete(&res_a.checkpoint.checkpoint_id).expect("delete"));

        let _ = fs::remove_dir_all(&dir);
    }
}
