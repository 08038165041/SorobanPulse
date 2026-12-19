//! Request-scoped query-plan diagnostics for administrators (Issue #1754).
//!
//! Provides safe, admin-only query-plan inspection via `EXPLAIN (FORMAT JSON)`
//! (and optional `ANALYZE` when explicitly enabled by configuration), with
//! strict read-only SQL guards, tenant isolation, and secret redaction.

use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Request header enabling request-scoped query-plan diagnostics for admins.
/// Accepted values: `"true"`, `"1"`, `"explain"`, `"analyze"`.
pub const EXPLAIN_PLAN_HEADER: &str = "x-explain-plan";

/// Options resolved for a single request's query-plan diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryPlanOptions {
    /// Whether to run `EXPLAIN ANALYZE` (executes the read-only query).
    pub analyze: bool,
    /// Whether to include buffer usage statistics (requires `analyze = true`).
    pub buffers: bool,
}

/// Summary extracted from a PostgreSQL `EXPLAIN (FORMAT JSON)` document.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct QueryPlanSummary {
    pub planning_time_ms: Option<f64>,
    pub execution_time_ms: Option<f64>,
    pub estimated_cost: Option<f64>,
    pub estimated_rows: Option<f64>,
    pub node_types: Vec<String>,
    pub uses_seq_scan: bool,
    pub warnings: Vec<String>,
}

/// Complete request-scoped query-plan diagnostic payload returned to admins.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct QueryPlanDiagnostics {
    pub request_id: String,
    pub tenant_id: Option<String>,
    pub query_kind: String,
    pub mode: String,
    pub summary: QueryPlanSummary,
    /// Sanitized PostgreSQL EXPLAIN JSON output (secrets redacted).
    pub plan: Value,
}

/// Parse request-scoped query-plan options from `X-Explain-Plan` header.
///
/// Returns `Ok(None)` when diagnostics are not requested, `Ok(Some(opts))`
/// when validly requested, or `Err(msg)` on malformed or disallowed values.
pub fn parse_request_plan_options(
    headers: &HeaderMap,
    allow_analyze: bool,
) -> Result<Option<QueryPlanOptions>, String> {
    let Some(raw) = headers.get(EXPLAIN_PLAN_HEADER) else {
        return Ok(None);
    };
    let val = raw
        .to_str()
        .map_err(|_| "X-Explain-Plan header must be valid ASCII".to_string())?
        .trim()
        .to_ascii_lowercase();

    match val.as_str() {
        "" | "false" | "0" | "off" => Ok(None),
        "true" | "1" | "explain" => Ok(Some(QueryPlanOptions {
            analyze: false,
            buffers: false,
        })),
        "analyze" => {
            if !allow_analyze {
                return Err(
                    "EXPLAIN ANALYZE is disabled by server configuration (QUERY_PLAN_DIAGNOSTICS_ALLOW_ANALYZE=false)"
                        .to_string(),
                );
            }
            Ok(Some(QueryPlanOptions {
                analyze: true,
                buffers: false,
            }))
        }
        "analyze,buffers" | "buffers" => {
            if !allow_analyze {
                return Err(
                    "EXPLAIN ANALYZE is disabled by server configuration (QUERY_PLAN_DIAGNOSTICS_ALLOW_ANALYZE=false)"
                        .to_string(),
                );
            }
            Ok(Some(QueryPlanOptions {
                analyze: true,
                buffers: true,
            }))
        }
        _ => Err(format!(
            "invalid X-Explain-Plan value '{val}'; expected true, false, explain, analyze, or analyze,buffers"
        )),
    }
}

/// Build the PostgreSQL `EXPLAIN (...)` prefix for validated `QueryPlanOptions`.
pub fn build_explain_prefix(opts: QueryPlanOptions) -> &'static str {
    match (opts.analyze, opts.buffers) {
        (true, true) => "EXPLAIN (ANALYZE true, BUFFERS true, FORMAT JSON) ",
        (true, false) => "EXPLAIN (ANALYZE true, FORMAT JSON) ",
        (false, _) => "EXPLAIN (FORMAT JSON) ",
    }
}

/// Validate that a SQL statement is strictly a single read-only `SELECT`
/// statement before wrapping it with `EXPLAIN`.
pub fn validate_read_only_select_sql(sql: &str) -> Result<(), String> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err("SQL query must not be empty".to_string());
    }
    if trimmed.contains(';') || trimmed.contains("--") || trimmed.contains("/*") {
        return Err("SQL query contains disallowed statement separators or comments".to_string());
    }

    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("SELECT ") && !upper.starts_with("WITH ") {
        return Err("only read-only SELECT queries are permitted for EXPLAIN".to_string());
    }

    const FORBIDDEN_KEYWORDS: &[&str] = &[
        "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE", "CREATE", "GRANT", "REVOKE",
        "COPY", "CALL", "EXECUTE", "SET ", "VACUUM", "LOCK ", "DO ",
    ];

    for kw in FORBIDDEN_KEYWORDS {
        let token = kw.trim();
        let has_word = upper
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|word| word == token);
        if has_word {
            return Err(format!(
                "forbidden SQL keyword '{token}' in read-only EXPLAIN query"
            ));
        }
    }

    Ok(())
}

/// Recursively collect node types from a PostgreSQL JSON plan tree.
fn collect_nodes(node: &Value, nodes: &mut Vec<String>, uses_seq_scan: &mut bool) {
    if let Some(obj) = node.as_object() {
        if let Some(nt) = obj.get("Node Type").and_then(|v| v.as_str()) {
            if !nodes.iter().any(|existing| existing == nt) {
                nodes.push(nt.to_string());
            }
            if nt == "Seq Scan" {
                *uses_seq_scan = true;
            }
        }
        if let Some(plans) = obj.get("Plans").and_then(|v| v.as_array()) {
            for child in plans {
                collect_nodes(child, nodes, uses_seq_scan);
            }
        }
    }
}

/// Extract a concise operator-friendly summary from PostgreSQL `EXPLAIN (FORMAT JSON)` output.
pub fn summarize_pg_explain_json(plan_json: &Value) -> QueryPlanSummary {
    let root = plan_json
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(plan_json);

    let planning_time_ms = root.get("Planning Time").and_then(|v| v.as_f64());
    let execution_time_ms = root.get("Execution Time").and_then(|v| v.as_f64());

    let top_plan = root.get("Plan").unwrap_or(root);
    let estimated_cost = top_plan.get("Total Cost").and_then(|v| v.as_f64());
    let estimated_rows = top_plan.get("Plan Rows").and_then(|v| v.as_f64());

    let mut node_types = Vec::new();
    let mut uses_seq_scan = false;
    collect_nodes(top_plan, &mut node_types, &mut uses_seq_scan);

    let mut warnings = Vec::new();
    if uses_seq_scan {
        warnings.push(
            "Sequential scan detected; consider narrowing filters (contract_id, ledger range, timestamp) or adding a supporting index"
                .to_string(),
        );
    }
    if let Some(cost) = estimated_cost {
        if cost > 10_000.0 {
            warnings.push(format!(
                "High estimated query cost ({cost:.1}); consider tightening pagination or time bounds"
            ));
        }
    }

    QueryPlanSummary {
        planning_time_ms,
        execution_time_ms,
        estimated_cost,
        estimated_rows,
        node_types,
        uses_seq_scan,
        warnings,
    }
}

/// Redact potentially sensitive substrings from EXPLAIN filter/condition strings
/// so credentials or tokens never leak in diagnostic responses or logs.
pub fn redact_plan_sensitive_values(plan_json: &Value) -> Value {
    match plan_json {
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), redact_plan_sensitive_values(v));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(redact_plan_sensitive_values).collect()),
        Value::String(s) => {
            let lower = s.to_ascii_lowercase();
            const SENSITIVE_MARKERS: &[&str] = &[
                "api_key",
                "secret",
                "password",
                "authorization",
                "bearer ",
                "token",
                "private_key",
            ];
            if SENSITIVE_MARKERS.iter().any(|m| lower.contains(m)) {
                Value::String("[REDACTED]".to_string())
            } else {
                Value::String(s.clone())
            }
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn parses_header_options_and_enforces_analyze_flag() {
        let mut headers = HeaderMap::new();
        assert_eq!(parse_request_plan_options(&headers, false).unwrap(), None);

        headers.insert(EXPLAIN_PLAN_HEADER, HeaderValue::from_static("true"));
        assert_eq!(
            parse_request_plan_options(&headers, false).unwrap(),
            Some(QueryPlanOptions {
                analyze: false,
                buffers: false,
            })
        );

        headers.insert(EXPLAIN_PLAN_HEADER, HeaderValue::from_static("analyze"));
        assert!(parse_request_plan_options(&headers, false).is_err());
        assert_eq!(
            parse_request_plan_options(&headers, true).unwrap(),
            Some(QueryPlanOptions {
                analyze: true,
                buffers: false,
            })
        );

        headers.insert(EXPLAIN_PLAN_HEADER, HeaderValue::from_static("drop table"));
        assert!(parse_request_plan_options(&headers, true).is_err());
    }

    #[test]
    fn blocks_non_select_and_injected_sql() {
        assert!(validate_read_only_select_sql("SELECT id FROM events WHERE ledger >= $1").is_ok());
        assert!(validate_read_only_select_sql("DELETE FROM events").is_err());
        assert!(validate_read_only_select_sql("SELECT 1; DROP TABLE events").is_err());
        assert!(validate_read_only_select_sql("SELECT 1 -- comment").is_err());
        assert!(validate_read_only_select_sql("WITH x AS (UPDATE events SET ledger = 1) SELECT * FROM x").is_err());
    }

    #[test]
    fn summarizes_pg_explain_json_and_detects_seq_scan() {
        let raw = serde_json::json!([{
            "Planning Time": 0.42,
            "Execution Time": 1.85,
            "Plan": {
                "Node Type": "Limit",
                "Total Cost": 15250.5,
                "Plan Rows": 50.0,
                "Plans": [
                    {
                        "Node Type": "Seq Scan",
                        "Relation Name": "events",
                        "Filter": "(api_key = 'super-secret')"
                    }
                ]
            }
        }]);

        let summary = summarize_pg_explain_json(&raw);
        assert_eq!(summary.planning_time_ms, Some(0.42));
        assert_eq!(summary.execution_time_ms, Some(1.85));
        assert_eq!(summary.estimated_cost, Some(15250.5));
        assert!(summary.uses_seq_scan);
        assert_eq!(summary.node_types, vec!["Limit", "Seq Scan"]);
        assert_eq!(summary.warnings.len(), 2);

        let redacted = redact_plan_sensitive_values(&raw);
        assert_eq!(
            redacted[0]["Plan"]["Plans"][0]["Filter"],
            Value::String("[REDACTED]".to_string())
        );
    }
}
