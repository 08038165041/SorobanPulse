//! Data warehouse export integrations (BigQuery, Snowflake).
//!
//! This module extends the existing `parquet_export` pipeline so that
//! exported event batches can be loaded directly into external analytics
//! warehouses instead of (or in addition to) local/S3 parquet files.

pub mod bigquery;
pub mod snowflake;
pub mod schema_drift;
pub mod schema_mapping;
pub mod incremental;
pub mod transform;
pub mod retention_preview;
pub mod query_plan;
pub mod tenant_retention;

use std::fmt;
use serde::{Deserialize, Serialize};

/// Supported destination warehouses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WarehouseKind {
    BigQuery,
    Snowflake,
}

impl fmt::Display for WarehouseKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WarehouseKind::BigQuery => write!(f, "bigquery"),
            WarehouseKind::Snowflake => write!(f, "snowflake"),
        }
    }
}

/// Configuration shared by all warehouse exporters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WarehouseExportConfig {
    pub kind: WarehouseKind,
    pub dataset_or_schema: String,
    pub table: String,
    /// If true, only rows newer than the last watermark are exported.
    pub incremental: bool,
    /// Column used to track incremental progress (usually `ingested_at`).
    pub watermark_column: String,
    /// Max rows per batch sent to the warehouse API.
    pub batch_size: usize,
    /// Optional event field projection applied before warehouse export (Issue #1767).
    /// When `None`, all non-internal fields are exported (existing behavior).
    pub projection_fields: Option<Vec<String>>,
}

impl Default for WarehouseExportConfig {
    fn default() -> Self {
        Self {
            kind: WarehouseKind::BigQuery,
            dataset_or_schema: "soroban_pulse".to_string(),
            table: "events".to_string(),
            incremental: true,
            watermark_column: "ingested_at".to_string(),
            batch_size: 5_000,
            projection_fields: None,
        }
    }
}

/// Result of a single warehouse export run.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WarehouseExportResult {
    pub rows_exported: u64,
    pub batches: u32,
    pub last_watermark: Option<String>,
    pub errors: Vec<String>,
}

/// Trait implemented by each warehouse-specific client.
pub trait WarehouseExporter {
    /// Export a slice of already-serialized rows (as JSON objects) to the
    /// warehouse table described by `config`.
    fn export_rows(
        &self,
        config: &WarehouseExportConfig,
        rows: &[serde_json::Value],
    ) -> Result<WarehouseExportResult, WarehouseError>;

    /// Ensure the destination table exists and matches the expected schema,
    /// creating or altering it if necessary.
    fn ensure_schema(&self, config: &WarehouseExportConfig) -> Result<(), WarehouseError>;
}

#[derive(Debug, Clone)]
pub enum WarehouseError {
    Auth(String),
    Schema(String),
    Network(String),
    Serialization(String),
    Validation(String),
    Checkpoint(String),
}

impl fmt::Display for WarehouseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WarehouseError::Auth(m) => write!(f, "warehouse auth error: {m}"),
            WarehouseError::Schema(m) => write!(f, "warehouse schema error: {m}"),
            WarehouseError::Network(m) => write!(f, "warehouse network error: {m}"),
            WarehouseError::Serialization(m) => write!(f, "warehouse serialization error: {m}"),
            WarehouseError::Validation(m) => write!(f, "warehouse validation error: {m}"),
            WarehouseError::Checkpoint(m) => write!(f, "warehouse checkpoint error: {m}"),
        }
    }
}

impl std::error::Error for WarehouseError {}

/// Entry point used by `parquet_export` to fan out a batch of rows to a
/// configured warehouse destination after (or instead of) writing parquet.
pub fn export_to_warehouse(
    exporter: &dyn WarehouseExporter,
    config: &WarehouseExportConfig,
    rows: &[serde_json::Value],
) -> Result<WarehouseExportResult, WarehouseError> {
    exporter.ensure_schema(config)?;

    let transformed =
        transform::apply_transforms_with_projection(rows, config.projection_fields.as_deref());

    if config.incremental {
        incremental::export_incremental(exporter, config, &transformed)
    } else {
        exporter.export_rows(config, &transformed)
    }
}

/// Export an arbitrary iterator of event rows to a warehouse in bounded chunks
/// of `config.batch_size` (clamped to `[1, 100_000]`) so large exports never
/// buffer the full dataset in memory (issue #1751).
pub fn export_streaming_to_warehouse<I>(
    exporter: &dyn WarehouseExporter,
    config: &WarehouseExportConfig,
    rows: I,
) -> Result<WarehouseExportResult, WarehouseError>
where
    I: IntoIterator<Item = serde_json::Value>,
{
    exporter.ensure_schema(config)?;

    let batch_size = config.batch_size.clamp(1, 100_000);
    let mut aggregate = WarehouseExportResult::default();
    let mut chunk: Vec<serde_json::Value> = Vec::with_capacity(batch_size.min(4_096));

    for row in rows {
        chunk.push(row);
        if chunk.len() >= batch_size {
            let transformed = transform::apply_default_transforms(&chunk);
            chunk.clear();
            let batch_res = if config.incremental {
                incremental::export_incremental(exporter, config, &transformed)?
            } else {
                exporter.export_rows(config, &transformed)?
            };
            aggregate.rows_exported += batch_res.rows_exported;
            aggregate.batches += batch_res.batches.max(1);
            if batch_res.last_watermark.is_some() {
                aggregate.last_watermark = batch_res.last_watermark;
            }
            aggregate.errors.extend(batch_res.errors);
        }
    }

    if !chunk.is_empty() {
        let transformed = transform::apply_default_transforms(&chunk);
        let batch_res = if config.incremental {
            incremental::export_incremental(exporter, config, &transformed)?
        } else {
            exporter.export_rows(config, &transformed)?
        };
        aggregate.rows_exported += batch_res.rows_exported;
        aggregate.batches += batch_res.batches.max(1);
        if batch_res.last_watermark.is_some() {
            aggregate.last_watermark = batch_res.last_watermark;
        }
        aggregate.errors.extend(batch_res.errors);
    }

    Ok(aggregate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingExporter {
        calls: AtomicUsize,
    }

    impl WarehouseExporter for CountingExporter {
        fn export_rows(
            &self,
            _config: &WarehouseExportConfig,
            rows: &[serde_json::Value],
        ) -> Result<WarehouseExportResult, WarehouseError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(WarehouseExportResult {
                rows_exported: rows.len() as u64,
                batches: 1,
                last_watermark: rows
                    .last()
                    .and_then(|r| r.get("ingested_at"))
                    .and_then(|v| v.as_str())
                    .map(String::from),
                errors: Vec::new(),
            })
        }

        fn ensure_schema(&self, _config: &WarehouseExportConfig) -> Result<(), WarehouseError> {
            Ok(())
        }
    }

    #[test]
    fn export_streaming_to_warehouse_chunks_bounded_batches() {
        let exporter = CountingExporter {
            calls: AtomicUsize::new(0),
        };
        let cfg = WarehouseExportConfig {
            batch_size: 2,
            incremental: false,
            ..WarehouseExportConfig::default()
        };
        let rows = (0..5).map(|i| {
            serde_json::json!({
                "id": format!("evt-{i}"),
                "ingested_at": format!("2026-01-01T00:00:0{i}Z")
            })
        });

        let result = export_streaming_to_warehouse(&exporter, &cfg, rows).unwrap();
        assert_eq!(result.rows_exported, 5);
        assert_eq!(result.batches, 3);
        assert_eq!(exporter.calls.load(Ordering::SeqCst), 3);
        assert_eq!(
            result.last_watermark.as_deref(),
            Some("2026-01-01T00:00:04Z")
        );
    }

    #[test]
    fn export_streaming_to_warehouse_handles_empty_input() {
        let exporter = CountingExporter {
            calls: AtomicUsize::new(0),
        };
        let cfg = WarehouseExportConfig {
            batch_size: 0, // clamped to 1
            incremental: false,
            ..WarehouseExportConfig::default()
        };
        let result = export_streaming_to_warehouse(&exporter, &cfg, std::iter::empty()).unwrap();
        assert_eq!(result.rows_exported, 0);
        assert_eq!(result.batches, 0);
        assert_eq!(exporter.calls.load(Ordering::SeqCst), 0);
    }
}
