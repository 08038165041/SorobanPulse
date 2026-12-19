//! Data transformation applied to rows before they reach a warehouse.

use serde_json::Value;

/// Applies the default set of warehouse-safe transforms:
/// - flattens nested `topics` arrays into a JSON string for warehouses
///   that don't support native array columns in streaming inserts.
/// - normalizes timestamps to RFC3339 UTC.
/// - drops internal-only fields prefixed with `_`.
pub fn apply_default_transforms(rows: &[Value]) -> Vec<Value> {
    rows.iter().map(transform_row).collect()
}

/// Applies the default warehouse-safe transforms and, when `projection` is
/// configured, retains only the requested non-internal fields (Issue #1767).
///
/// Internal fields prefixed with `_` and `tenant_id` are never exposed even if
/// requested in `projection`. When `projection` is `None` or empty, behavior is
/// identical to [`apply_default_transforms`].
pub fn apply_transforms_with_projection(
    rows: &[Value],
    projection: Option<&[String]>,
) -> Vec<Value> {
    let transformed = apply_default_transforms(rows);
    match projection {
        Some(fields) if !fields.is_empty() => transformed
            .into_iter()
            .map(|row| project_row(&row, fields))
            .collect(),
        _ => transformed,
    }
}

/// Project a single JSON object row to the requested field names.
///
/// Non-object values are returned unchanged. Internal (`_`-prefixed) fields
/// and `tenant_id` are always excluded to preserve tenant isolation.
pub fn project_row(row: &Value, fields: &[String]) -> Value {
    let Some(obj) = row.as_object() else {
        return row.clone();
    };
    let mut out = serde_json::Map::new();
    for field in fields {
        let key = field.trim();
        if key.is_empty() || key.starts_with('_') || key == "tenant_id" {
            continue;
        }
        if let Some(val) = obj.get(key) {
            out.insert(key.to_string(), val.clone());
        }
    }
    Value::Object(out)
}

fn transform_row(row: &Value) -> Value {
    let mut out = row.clone();
    if let Some(obj) = out.as_object_mut() {
        obj.retain(|k, _| !k.starts_with('_'));

        if let Some(topics) = obj.get("topics").cloned() {
            if topics.is_array() {
                obj.insert("topics".to_string(), Value::String(topics.to_string()));
            }
        }

        if let Some(ts) = obj.get("ingested_at").and_then(|v| v.as_str()) {
            obj.insert(
                "ingested_at".to_string(),
                Value::String(normalize_timestamp(ts)),
            );
        }
    }
    out
}

fn normalize_timestamp(raw: &str) -> String {
    if raw.ends_with('Z') || raw.contains('+') {
        raw.to_string()
    } else {
        format!("{raw}Z")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drops_internal_fields() {
        let row = serde_json::json!({ "event_id": "e1", "_internal": true });
        let out = apply_default_transforms(&[row]);
        assert!(out[0].get("_internal").is_none());
        assert_eq!(out[0]["event_id"], "e1");
    }

    #[test]
    fn normalizes_missing_z_suffix() {
        assert_eq!(normalize_timestamp("2024-01-01T00:00:00"), "2024-01-01T00:00:00Z");
        assert_eq!(normalize_timestamp("2024-01-01T00:00:00Z"), "2024-01-01T00:00:00Z");
    }

    #[test]
    fn flattens_topics_array() {
        let row = serde_json::json!({ "topics": ["a", "b"] });
        let out = apply_default_transforms(&[row]);
        assert!(out[0]["topics"].is_string());
    }

    #[test]
    fn projects_only_requested_fields_and_excludes_internal_and_tenant() {
        let row = serde_json::json!({
            "id": "e1",
            "contract_id": "CABC",
            "ledger": 42,
            "tenant_id": "tenant-secret",
            "_internal": true
        });
        let fields = vec![
            "id".to_string(),
            "ledger".to_string(),
            "tenant_id".to_string(),
            "_internal".to_string(),
        ];
        let out = apply_transforms_with_projection(&[row], Some(&fields));
        assert_eq!(out[0], serde_json::json!({ "id": "e1", "ledger": 42 }));
    }

    #[test]
    fn none_projection_preserves_default_transform_behavior() {
        let row = serde_json::json!({ "id": "e1", "ledger": 42, "_internal": true });
        let out = apply_transforms_with_projection(&[row], None);
        assert_eq!(out[0], serde_json::json!({ "id": "e1", "ledger": 42 }));
    }
}
