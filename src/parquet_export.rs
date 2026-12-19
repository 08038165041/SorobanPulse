//! Issue #373: Streaming Parquet export with bounded memory usage.
//! Writes Parquet row groups incrementally as batches are fetched from the database.
//!
//! Data warehouse export: rows produced here can additionally be routed to
//! BigQuery/Snowflake via `crate::warehouse::export_to_warehouse`, reusing
//! the same `EventRow` batches instead of writing to a local parquet file.
//! See `docs/data-warehouse.md` for configuration details.

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Utc};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::io::{Cursor, Write};
use std::sync::{Arc, Mutex, PoisonError};
use uuid::Uuid;

/// Default row group size for streaming Parquet exports (issue #1751).
pub const DEFAULT_STREAMING_ROW_GROUP_SIZE: usize = 4_096;
/// Maximum row group size allowed for streaming Parquet exports.
pub const MAX_STREAMING_ROW_GROUP_SIZE: usize = 100_000;

/// IANA media type for Parquet files (issue #1349).
pub const PARQUET_CONTENT_TYPE: &str = "application/vnd.apache.parquet";

/// One exported event. Mirrors the columns of the `events` table / `Event`
/// model; timestamps are stored as microseconds since the Unix epoch and
/// `event_data` as its JSON string.
pub struct EventRow {
    pub id: Uuid,
    pub contract_id: String,
    pub event_type: String,
    pub tx_hash: String,
    pub ledger: i64,
    pub timestamp: DateTime<Utc>,
    pub event_data: Value,
    pub created_at: DateTime<Utc>,
}

/// Create a Parquet schema for events.
pub fn create_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("contract_id", DataType::Utf8, false),
        Field::new("event_type", DataType::Utf8, false),
        Field::new("tx_hash", DataType::Utf8, false),
        Field::new("ledger", DataType::Int64, false),
        Field::new("timestamp_us", DataType::Int64, false),
        Field::new("event_data", DataType::Utf8, false),
        Field::new("created_at_us", DataType::Int64, false),
    ]))
}

/// Create a Parquet schema for events, allowing optional renaming of fields via `field_map`.
pub fn create_schema_with_field_map(field_map: Option<&std::collections::HashMap<String, String>>) -> Arc<Schema> {
    let id = field_map.and_then(|m| m.get("id")).map(|s| s.as_str()).unwrap_or("id");
    let contract_id = field_map.and_then(|m| m.get("contract_id")).map(|s| s.as_str()).unwrap_or("contract_id");
    let event_type = field_map.and_then(|m| m.get("event_type")).map(|s| s.as_str()).unwrap_or("event_type");
    let tx_hash = field_map.and_then(|m| m.get("tx_hash")).map(|s| s.as_str()).unwrap_or("tx_hash");
    let ledger = field_map.and_then(|m| m.get("ledger")).map(|s| s.as_str()).unwrap_or("ledger");
    let timestamp = field_map.and_then(|m| m.get("timestamp_us")).map(|s| s.as_str()).unwrap_or("timestamp_us");
    let event_data = field_map.and_then(|m| m.get("event_data")).map(|s| s.as_str()).unwrap_or("event_data");
    let created_at = field_map.and_then(|m| m.get("created_at_us")).map(|s| s.as_str()).unwrap_or("created_at_us");

    Arc::new(Schema::new(vec![
        Field::new(id, DataType::Utf8, false),
        Field::new(contract_id, DataType::Utf8, false),
        Field::new(event_type, DataType::Utf8, false),
        Field::new(tx_hash, DataType::Utf8, false),
        Field::new(ledger, DataType::Int64, false),
        Field::new(timestamp, DataType::Int64, false),
        Field::new(event_data, DataType::Utf8, false),
        Field::new(created_at, DataType::Int64, false),
    ]))
}

/// Convert a batch of EventRows to a RecordBatch.
pub fn events_to_batch(schema: &Arc<Schema>, events: &[EventRow]) -> Result<RecordBatch, parquet::errors::ParquetError> {
    let ids: ArrayRef = Arc::new(StringArray::from(
        events.iter().map(|e| e.id.to_string()).collect::<Vec<_>>(),
    ));
    let contract_ids: ArrayRef = Arc::new(StringArray::from(
        events
            .iter()
            .map(|e| e.contract_id.clone())
            .collect::<Vec<_>>(),
    ));
    let event_types: ArrayRef = Arc::new(StringArray::from(
        events
            .iter()
            .map(|e| e.event_type.clone())
            .collect::<Vec<_>>(),
    ));
    let tx_hashes: ArrayRef = Arc::new(StringArray::from(
        events.iter().map(|e| e.tx_hash.clone()).collect::<Vec<_>>(),
    ));
    let ledgers: ArrayRef = Arc::new(Int64Array::from(
        events.iter().map(|e| e.ledger).collect::<Vec<_>>(),
    ));
    let timestamps: ArrayRef = Arc::new(Int64Array::from(
        events
            .iter()
            .map(|e| e.timestamp.timestamp_micros())
            .collect::<Vec<_>>(),
    ));
    let event_datas: ArrayRef = Arc::new(StringArray::from(
        events
            .iter()
            .map(|e| e.event_data.to_string())
            .collect::<Vec<_>>(),
    ));
    let created_ats: ArrayRef = Arc::new(Int64Array::from(
        events
            .iter()
            .map(|e| e.created_at.timestamp_micros())
            .collect::<Vec<_>>(),
    ));

    RecordBatch::try_new(
        schema.clone(),
        vec![
            ids,
            contract_ids,
            event_types,
            tx_hashes,
            ledgers,
            timestamps,
            event_datas,
            created_ats,
        ],
    )
    .map_err(|e| parquet::errors::ParquetError::General(e.to_string()))
}

/// Serialize a slice of `EventRow` to Parquet bytes (legacy, for backward compatibility).
pub fn write_events_parquet(events: &[EventRow]) -> Result<Vec<u8>, parquet::errors::ParquetError> {
    let schema = create_schema();
    let batch = events_to_batch(&schema, events)?;

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();

    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(buf)
}

/// Write parquet bytes using an optional `field_map` to rename columns.
pub fn write_events_parquet_with_field_map(events: &[EventRow], field_map: Option<&std::collections::HashMap<String,String>>) -> Result<Vec<u8>, parquet::errors::ParquetError> {
    let schema = create_schema_with_field_map(field_map);
    let batch = events_to_batch(&schema, events)?;

    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();

    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(buf)
}

/// Create a streaming Parquet writer for incremental writes.
pub fn create_streaming_writer(batch_size: usize) -> Result<StreamingParquetWriter, parquet::errors::ParquetError> {
    let schema = create_schema();
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();

    let buf = Cursor::new(Vec::new());
    let writer = ArrowWriter::try_new(buf, schema.clone(), Some(props))?;

    Ok(StreamingParquetWriter {
        writer,
        schema,
        batch_size,
    })
}

/// Streaming Parquet writer that writes row groups incrementally.
pub struct StreamingParquetWriter {
    writer: ArrowWriter<Cursor<Vec<u8>>>,
    schema: Arc<Schema>,
    batch_size: usize,
}

impl StreamingParquetWriter {
    /// Write a batch of events as a row group.
    pub fn write_batch(&mut self, events: &[EventRow]) -> Result<(), parquet::errors::ParquetError> {
        if events.is_empty() {
            return Ok(());
        }
        let batch = events_to_batch(&self.schema, events)?;
        self.writer.write(&batch)?;
        Ok(())
    }

    /// Finalize the writer and return the complete Parquet bytes.
    pub fn finish(mut self) -> Result<Vec<u8>, parquet::errors::ParquetError> {
        self.writer.close()?;
        Ok(self.writer.into_inner().into_inner())
    }
}

/// Thread-safe shared byte buffer used as the `std::io::Write` sink for
/// [`ChunkedParquetStreamWriter`] so completed row groups can be drained
/// incrementally into HTTP response chunks with bounded memory (issue #1751).
#[derive(Clone, Default)]
pub struct SharedChunkBuffer {
    inner: Arc<Mutex<Vec<u8>>>,
}

impl SharedChunkBuffer {
    /// Create a new empty chunk buffer.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Drain all currently buffered bytes as a `bytes::Bytes` chunk.
    /// Returns `None` if no bytes have been written since the last drain.
    #[must_use]
    pub fn take_chunk(&self) -> Option<bytes::Bytes> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_empty() {
            return None;
        }
        let drained = std::mem::take(&mut *guard);
        Some(bytes::Bytes::from(drained))
    }
}

impl Write for SharedChunkBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Incremental streaming Parquet writer that emits bounded byte chunks as each
/// row group is flushed, plus a final footer chunk on [`Self::finish`] (issue #1751).
pub struct ChunkedParquetStreamWriter {
    writer: ArrowWriter<SharedChunkBuffer>,
    buffer: SharedChunkBuffer,
    schema: Arc<Schema>,
    row_group_size: usize,
    pending: Vec<EventRow>,
    rows_written: usize,
    row_groups_written: usize,
}

impl ChunkedParquetStreamWriter {
    /// Create a new chunked streaming Parquet writer.
    ///
    /// `row_group_size` is clamped to `[1, MAX_STREAMING_ROW_GROUP_SIZE]` to
    /// guarantee bounded memory usage even if misconfigured.
    pub fn new(
        row_group_size: usize,
        field_map: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<Self, parquet::errors::ParquetError> {
        let clamped_rg = row_group_size.clamp(1, MAX_STREAMING_ROW_GROUP_SIZE);
        let schema = create_schema_with_field_map(field_map);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_size(clamped_rg)
            .build();

        let buffer = SharedChunkBuffer::new();
        let writer = ArrowWriter::try_new(buffer.clone(), schema.clone(), Some(props))?;

        Ok(Self {
            writer,
            buffer,
            schema,
            row_group_size: clamped_rg,
            pending: Vec::with_capacity(clamped_rg.min(4_096)),
            rows_written: 0,
            row_groups_written: 0,
        })
    }

    /// Push a single event row. When the internal pending buffer reaches
    /// `row_group_size`, writes and flushes a Parquet row group and returns
    /// the newly produced bytes ready to stream to the caller.
    pub fn push_row(
        &mut self,
        row: EventRow,
    ) -> Result<Option<bytes::Bytes>, parquet::errors::ParquetError> {
        self.pending.push(row);
        if self.pending.len() >= self.row_group_size {
            self.flush_pending()
        } else {
            Ok(None)
        }
    }

    /// Flush any currently buffered rows as a Parquet row group and drain
    /// any newly emitted bytes.
    pub fn flush_pending(&mut self) -> Result<Option<bytes::Bytes>, parquet::errors::ParquetError> {
        if self.pending.is_empty() {
            return Ok(self.buffer.take_chunk());
        }
        let batch = events_to_batch(&self.schema, &self.pending)?;
        let count = self.pending.len();
        self.pending.clear();
        self.writer.write(&batch)?;
        self.writer.flush()?;
        self.rows_written += count;
        self.row_groups_written += 1;
        Ok(self.buffer.take_chunk())
    }

    /// Flush remaining buffered rows, write the Parquet file footer, and
    /// return the final bytes chunk.
    pub fn finish(mut self) -> Result<bytes::Bytes, parquet::errors::ParquetError> {
        if !self.pending.is_empty() {
            let batch = events_to_batch(&self.schema, &self.pending)?;
            let count = self.pending.len();
            self.pending.clear();
            self.writer.write(&batch)?;
            self.rows_written += count;
            self.row_groups_written += 1;
        }
        self.writer.close()?;
        Ok(self.buffer.take_chunk().unwrap_or_default())
    }

    /// Number of rows flushed so far.
    #[must_use]
    pub fn rows_written(&self) -> usize {
        self.rows_written
    }

    /// Number of Parquet row groups written so far.
    #[must_use]
    pub fn row_groups_written(&self) -> usize {
        self.row_groups_written
    }

    /// Configured (clamped) row group size.
    #[must_use]
    pub fn row_group_size(&self) -> usize {
        self.row_group_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    fn sample(n: i64) -> EventRow {
        EventRow {
            id: Uuid::new_v4(),
            contract_id: format!("CABC{n}"),
            event_type: "contract".into(),
            tx_hash: format!("hash{n}"),
            ledger: 1000 + n,
            timestamp: Utc::now(),
            event_data: serde_json::json!({ "n": n }),
            created_at: Utc::now(),
        }
    }

    /// Issue #1349: a written file reads back with the `parquet` crate.
    #[test]
    fn parquet_round_trip() {
        let rows: Vec<EventRow> = (0..5).map(sample).collect();
        let bytes = write_events_parquet(&rows).expect("write parquet");
        assert_eq!(&bytes[..4], b"PAR1", "missing Parquet magic header");

        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).expect("read parquet");
        let meta = reader.metadata();
        assert_eq!(meta.file_metadata().num_rows(), 5);
        let cols: Vec<String> = meta
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        assert_eq!(
            cols,
            ["id", "contract_id", "event_type", "tx_hash", "ledger", "timestamp_us", "event_data", "created_at_us"]
        );

        let ledgers: Vec<i64> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| r.unwrap().get_long(4).unwrap())
            .collect();
        assert_eq!(ledgers, vec![1000, 1001, 1002, 1003, 1004]);
    }

    #[test]
    fn streaming_writer_round_trip() {
        let mut w = create_streaming_writer(2).unwrap();
        w.write_batch(&[sample(1), sample(2)]).unwrap();
        w.write_batch(&[sample(3)]).unwrap();
        let bytes = w.finish().unwrap();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 3);
    }

    #[test]
    fn chunked_stream_writer_emits_multiple_row_groups_incrementally() {
        let mut writer = ChunkedParquetStreamWriter::new(2, None).unwrap();
        let mut chunks: Vec<bytes::Bytes> = Vec::new();

        for n in 0..5 {
            if let Some(chunk) = writer.push_row(sample(n)).unwrap() {
                assert!(!chunk.is_empty());
                chunks.push(chunk);
            }
        }
        // 5 rows with row_group_size=2 should have flushed 2 row groups mid-stream
        assert_eq!(writer.row_groups_written(), 2);
        assert_eq!(writer.rows_written(), 4);
        assert!(
            !chunks.is_empty(),
            "expected incremental chunks before finish()"
        );

        let tail = writer.finish().unwrap();
        chunks.push(tail);

        let mut combined = Vec::new();
        for c in chunks {
            combined.extend_from_slice(&c);
        }
        assert_eq!(&combined[..4], b"PAR1");
        assert_eq!(&combined[combined.len() - 4..], b"PAR1");

        let reader = SerializedFileReader::new(bytes::Bytes::from(combined)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 5);
        assert_eq!(reader.metadata().num_row_groups(), 3);
    }

    #[test]
    fn chunked_stream_writer_empty_produces_valid_parquet() {
        let writer = ChunkedParquetStreamWriter::new(10, None).unwrap();
        let bytes = writer.finish().unwrap();
        assert_eq!(&bytes[..4], b"PAR1");
        let reader = SerializedFileReader::new(bytes).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 0);
    }

    #[test]
    fn chunked_stream_writer_applies_field_map_and_clamps_row_group_size() {
        let mut map = std::collections::HashMap::new();
        map.insert("contract_id".to_string(), "contract".to_string());
        map.insert("ledger".to_string(), "block_height".to_string());

        let mut writer = ChunkedParquetStreamWriter::new(0, Some(&map)).unwrap();
        assert_eq!(writer.row_group_size(), 1);
        let mut combined = Vec::new();
        if let Some(c) = writer.push_row(sample(7)).unwrap() {
            combined.extend_from_slice(&c);
        }
        combined.extend_from_slice(&writer.finish().unwrap());

        let reader = SerializedFileReader::new(bytes::Bytes::from(combined)).unwrap();
        let cols: Vec<String> = reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        assert!(cols.contains(&"contract".to_string()));
        assert!(cols.contains(&"block_height".to_string()));
    }
}
