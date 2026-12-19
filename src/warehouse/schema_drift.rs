//! Deterministic database schema drift analyzer and report generator
//! (Issue #1755).
//!
//! Compares an expected SQL schema snapshot (e.g. from migrations or baseline)
//! against an actual schema snapshot (e.g. `pg_dump --schema-only` in CI),
//! cross-checks the canonical warehouse `events` mapping in
//! [`crate::warehouse::schema_mapping`], and renders deterministic Markdown and
//! JSON drift reports suitable for CI artifacts and `$GITHUB_STEP_SUMMARY`.

use crate::warehouse::schema_mapping::event_columns;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Normalized column specification parsed from SQL DDL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
}

/// Normalized table specification parsed from SQL DDL.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TableSpec {
    pub name: String,
    pub columns: BTreeMap<String, ColumnSpec>,
}

/// Normalized schema snapshot containing tables, columns, and index names.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SchemaSnapshot {
    pub tables: BTreeMap<String, TableSpec>,
    pub indexes: BTreeSet<String>,
}

/// Category of column-level schema drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnDriftKind {
    Missing,
    Unexpected,
    TypeMismatch,
    NullabilityMismatch,
}

/// A single column-level drift finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDrift {
    pub table: String,
    pub column: String,
    pub kind: ColumnDriftKind,
    pub expected: Option<String>,
    pub actual: Option<String>,
}

/// A warehouse column-mapping drift finding against the `events` table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WarehouseMappingDrift {
    pub warehouse_column: String,
    pub expected_db_column: String,
    pub reason: String,
}

/// Generated database schema drift report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaDriftReport {
    pub expected_source: String,
    pub actual_source: String,
    pub has_drift: bool,
    pub table_count_expected: usize,
    pub table_count_actual: usize,
    pub index_count_expected: usize,
    pub index_count_actual: usize,
    pub missing_tables: Vec<String>,
    pub unexpected_tables: Vec<String>,
    pub column_drifts: Vec<ColumnDrift>,
    pub missing_indexes: Vec<String>,
    pub unexpected_indexes: Vec<String>,
    pub warehouse_mapping_drifts: Vec<WarehouseMappingDrift>,
}

impl SchemaDriftReport {
    /// Render a deterministic GitHub-Flavored Markdown drift report.
    pub fn to_markdown(&self) -> String {
        let mut out = String::new();
        out.push_str("# Database Schema Drift Report\n\n");
        let status = if self.has_drift {
            "DRIFT DETECTED"
        } else {
            "NO DRIFT"
        };
        out.push_str(&format!("- **Status**: `{status}`\n"));
        out.push_str(&format!("- **Expected**: `{}`\n", self.expected_source));
        out.push_str(&format!("- **Actual**: `{}`\n", self.actual_source));
        out.push_str(&format!(
            "- **Tables**: {} expected / {} actual\n",
            self.table_count_expected, self.table_count_actual
        ));
        out.push_str(&format!(
            "- **Indexes**: {} expected / {} actual\n\n",
            self.index_count_expected, self.index_count_actual
        ));

        if !self.has_drift {
            out.push_str("All tables, columns, indexes, and warehouse event mappings match.\n");
            return out;
        }

        if !self.missing_tables.is_empty() {
            out.push_str("## Missing Tables\n\n");
            for t in &self.missing_tables {
                out.push_str(&format!("- `{t}`\n"));
            }
            out.push('\n');
        }

        if !self.unexpected_tables.is_empty() {
            out.push_str("## Unexpected Tables\n\n");
            for t in &self.unexpected_tables {
                out.push_str(&format!("- `{t}`\n"));
            }
            out.push('\n');
        }

        if !self.column_drifts.is_empty() {
            out.push_str("## Column Drift\n\n");
            out.push_str("| Table | Column | Kind | Expected | Actual |\n");
            out.push_str("|-------|--------|------|----------|--------|\n");
            for d in &self.column_drifts {
                out.push_str(&format!(
                    "| `{}` | `{}` | `{:?}` | `{}` | `{}` |\n",
                    d.table,
                    d.column,
                    d.kind,
                    d.expected.as_deref().unwrap_or("-"),
                    d.actual.as_deref().unwrap_or("-"),
                ));
            }
            out.push('\n');
        }

        if !self.missing_indexes.is_empty() {
            out.push_str("## Missing Indexes\n\n");
            for idx in &self.missing_indexes {
                out.push_str(&format!("- `{idx}`\n"));
            }
            out.push('\n');
        }

        if !self.unexpected_indexes.is_empty() {
            out.push_str("## Unexpected Indexes\n\n");
            for idx in &self.unexpected_indexes {
                out.push_str(&format!("- `{idx}`\n"));
            }
            out.push('\n');
        }

        if !self.warehouse_mapping_drifts.is_empty() {
            out.push_str("## Warehouse Event Mapping Drift\n\n");
            out.push_str("| Warehouse Column | Expected DB Column | Reason |\n");
            out.push_str("|------------------|--------------------|--------|\n");
            for w in &self.warehouse_mapping_drifts {
                out.push_str(&format!(
                    "| `{}` | `{}` | {} |\n",
                    w.warehouse_column, w.expected_db_column, w.reason
                ));
            }
            out.push('\n');
        }

        out
    }

    /// Serialize the report as pretty-printed JSON.
    pub fn to_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Normalize an identifier by stripping optional `public.` prefix and quotes.
fn normalize_ident(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .trim_end_matches(';')
        .trim_end_matches('(')
        .trim();
    let without_schema = trimmed
        .strip_prefix("public.")
        .or_else(|| trimmed.strip_prefix("\"public\"."))
        .unwrap_or(trimmed);
    without_schema.trim_matches('"').to_ascii_lowercase()
}

/// Normalize common Postgres SQL type aliases to canonical lowercase forms.
fn normalize_sql_type(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "int" | "int4" | "integer" | "serial" => "integer".to_string(),
        "int8" | "bigint" | "bigserial" => "bigint".to_string(),
        "int2" | "smallint" | "smallserial" => "smallint".to_string(),
        "bool" | "boolean" => "boolean".to_string(),
        "timestamptz" | "timestamp with time zone" => "timestamp with time zone".to_string(),
        "timestamp" | "timestamp without time zone" => "timestamp without time zone".to_string(),
        "varchar" | "character varying" => "character varying".to_string(),
        other => other.to_string(),
    }
}

/// Parse a SQL DDL string (migration SQL or `pg_dump --schema-only`) into a
/// normalized [`SchemaSnapshot`].
pub fn parse_sql_schema(sql: &str) -> SchemaSnapshot {
    let mut snapshot = SchemaSnapshot::default();

    // Strip single-line SQL comments before splitting into statements.
    let cleaned: String = sql
        .lines()
        .map(|line| match line.find("--") {
            Some(pos) => &line[..pos],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n");

    for raw_stmt in cleaned.split(';') {
        let stmt = raw_stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        let upper = stmt.to_ascii_uppercase();

        if upper.starts_with("CREATE TABLE") {
            parse_create_table(stmt, &mut snapshot);
        } else if upper.starts_with("ALTER TABLE") {
            parse_alter_table(stmt, &mut snapshot);
        } else if upper.starts_with("CREATE INDEX")
            || upper.starts_with("CREATE UNIQUE INDEX")
        {
            parse_create_index(stmt, &mut snapshot);
        } else if upper.starts_with("DROP TABLE") {
            parse_drop_table(stmt, &mut snapshot);
        } else if upper.starts_with("DROP INDEX") {
            parse_drop_index(stmt, &mut snapshot);
        }
    }

    snapshot
}

fn parse_create_table(stmt: &str, snapshot: &mut SchemaSnapshot) {
    let Some(open_paren) = stmt.find('(') else {
        return;
    };
    let Some(close_paren) = stmt.rfind(')') else {
        return;
    };
    if close_paren <= open_paren {
        return;
    }

    let header = stmt[..open_paren].trim();
    let header_tokens: Vec<&str> = header.split_whitespace().collect();
    let Some(raw_table_name) = header_tokens.last() else {
        return;
    };
    let table_name = normalize_ident(raw_table_name);
    if table_name.is_empty() || table_name == "_sqlx_migrations" {
        return;
    }

    let body = &stmt[open_paren + 1..close_paren];
    let table = snapshot
        .tables
        .entry(table_name.clone())
        .or_insert_with(|| TableSpec {
            name: table_name,
            columns: BTreeMap::new(),
        });

    for item in split_top_level_commas(body) {
        if let Some(col) = parse_column_definition(&item) {
            table.columns.insert(col.name.clone(), col);
        }
    }
}

fn parse_alter_table(stmt: &str, snapshot: &mut SchemaSnapshot) {
    let tokens: Vec<&str> = stmt.split_whitespace().collect();
    if tokens.len() < 5 {
        return;
    }

    // ALTER TABLE [IF EXISTS] [ONLY] <table_name> <action...>
    let mut idx = 2;
    if idx + 1 < tokens.len()
        && tokens[idx].eq_ignore_ascii_case("IF")
        && tokens[idx + 1].eq_ignore_ascii_case("EXISTS")
    {
        idx += 2;
    }
    if idx < tokens.len() && tokens[idx].eq_ignore_ascii_case("ONLY") {
        idx += 1;
    }
    if idx >= tokens.len() {
        return;
    }
    let table_name = normalize_ident(tokens[idx]);
    idx += 1;
    if idx >= tokens.len() {
        return;
    }

    let rest = tokens[idx..].join(" ");
    let rest_upper = rest.to_ascii_uppercase();

    if rest_upper.starts_with("ADD COLUMN") || rest_upper.starts_with("ADD ") {
        let mut col_tokens: Vec<&str> = rest.split_whitespace().collect();
        // Drop "ADD"
        if !col_tokens.is_empty() {
            col_tokens.remove(0);
        }
        // Drop optional "COLUMN"
        if col_tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("COLUMN"))
        {
            col_tokens.remove(0);
        }
        // Drop optional "IF NOT EXISTS"
        if col_tokens.len() >= 3
            && col_tokens[0].eq_ignore_ascii_case("IF")
            && col_tokens[1].eq_ignore_ascii_case("NOT")
            && col_tokens[2].eq_ignore_ascii_case("EXISTS")
        {
            col_tokens.drain(0..3);
        }
        let def = col_tokens.join(" ");
        if let Some(col) = parse_column_definition(&def) {
            let table = snapshot
                .tables
                .entry(table_name.clone())
                .or_insert_with(|| TableSpec {
                    name: table_name,
                    columns: BTreeMap::new(),
                });
            table.columns.insert(col.name.clone(), col);
        }
    } else if rest_upper.starts_with("DROP COLUMN") || rest_upper.starts_with("DROP ") {
        let mut col_tokens: Vec<&str> = rest.split_whitespace().collect();
        if !col_tokens.is_empty() {
            col_tokens.remove(0);
        }
        if col_tokens
            .first()
            .is_some_and(|t| t.eq_ignore_ascii_case("COLUMN"))
        {
            col_tokens.remove(0);
        }
        if col_tokens.len() >= 2
            && col_tokens[0].eq_ignore_ascii_case("IF")
            && col_tokens[1].eq_ignore_ascii_case("EXISTS")
        {
            col_tokens.drain(0..2);
        }
        if let Some(col_name) = col_tokens.first() {
            let normalized = normalize_ident(col_name);
            if let Some(table) = snapshot.tables.get_mut(&table_name) {
                table.columns.remove(&normalized);
            }
        }
    }
}

fn parse_create_index(stmt: &str, snapshot: &mut SchemaSnapshot) {
    let tokens: Vec<&str> = stmt.split_whitespace().collect();
    let mut idx = 0;
    while idx < tokens.len() {
        if tokens[idx].eq_ignore_ascii_case("INDEX") {
            idx += 1;
            break;
        }
        idx += 1;
    }
    if idx < tokens.len() && tokens[idx].eq_ignore_ascii_case("CONCURRENTLY") {
        idx += 1;
    }
    if idx + 2 < tokens.len()
        && tokens[idx].eq_ignore_ascii_case("IF")
        && tokens[idx + 1].eq_ignore_ascii_case("NOT")
        && tokens[idx + 2].eq_ignore_ascii_case("EXISTS")
    {
        idx += 3;
    }
    if idx < tokens.len() {
        let index_name = normalize_ident(tokens[idx]);
        if !index_name.is_empty() && !index_name.eq_ignore_ascii_case("on") {
            snapshot.indexes.insert(index_name);
        }
    }
}

fn parse_drop_table(stmt: &str, snapshot: &mut SchemaSnapshot) {
    let tokens: Vec<&str> = stmt.split_whitespace().collect();
    let mut idx = 2;
    if idx + 1 < tokens.len()
        && tokens[idx].eq_ignore_ascii_case("IF")
        && tokens[idx + 1].eq_ignore_ascii_case("EXISTS")
    {
        idx += 2;
    }
    if idx < tokens.len() {
        let table_name = normalize_ident(tokens[idx]);
        snapshot.tables.remove(&table_name);
    }
}

fn parse_drop_index(stmt: &str, snapshot: &mut SchemaSnapshot) {
    let tokens: Vec<&str> = stmt.split_whitespace().collect();
    let mut idx = 2;
    if idx < tokens.len() && tokens[idx].eq_ignore_ascii_case("CONCURRENTLY") {
        idx += 1;
    }
    if idx + 1 < tokens.len()
        && tokens[idx].eq_ignore_ascii_case("IF")
        && tokens[idx + 1].eq_ignore_ascii_case("EXISTS")
    {
        idx += 2;
    }
    if idx < tokens.len() {
        let index_name = normalize_ident(tokens[idx]);
        snapshot.indexes.remove(&index_name);
    }
}

fn split_top_level_commas(input: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth: i32 = 0;

    for ch in input.chars() {
        match ch {
            '(' => {
                depth += 1;
                current.push(ch);
            }
            ')' => {
                depth = (depth - 1).max(0);
                current.push(ch);
            }
            ',' if depth == 0 => {
                let trimmed = current.trim().to_string();
                if !trimmed.is_empty() {
                    parts.push(trimmed);
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }

    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() {
        parts.push(trimmed);
    }
    parts
}

fn parse_column_definition(item: &str) -> Option<ColumnSpec> {
    let trimmed = item.trim();
    if trimmed.is_empty() {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    for prefix in [
        "PRIMARY KEY",
        "FOREIGN KEY",
        "UNIQUE",
        "CHECK",
        "CONSTRAINT",
        "EXCLUDE",
    ] {
        if upper.starts_with(prefix) {
            return None;
        }
    }

    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 2 {
        return None;
    }

    let col_name = normalize_ident(tokens[0]);
    if col_name.is_empty() {
        return None;
    }

    // Collect type tokens until a constraint keyword appears.
    let mut type_tokens: Vec<&str> = Vec::new();
    for tok in &tokens[1..] {
        let tu = tok.to_ascii_uppercase();
        if matches!(
            tu.as_str(),
            "NOT"
                | "NULL"
                | "DEFAULT"
                | "PRIMARY"
                | "REFERENCES"
                | "UNIQUE"
                | "CHECK"
                | "CONSTRAINT"
                | "GENERATED"
                | "COLLATE"
        ) {
            break;
        }
        type_tokens.push(tok);
    }
    if type_tokens.is_empty() {
        return None;
    }

    let data_type = normalize_sql_type(&type_tokens.join(" "));
    let nullable = !(upper.contains("NOT NULL") || upper.contains("PRIMARY KEY"));

    Some(ColumnSpec {
        name: col_name,
        data_type,
        nullable,
    })
}

/// Verify that the `events` table in `actual` contains the source columns
/// required by [`crate::warehouse::schema_mapping::event_columns`].
pub fn check_warehouse_event_mapping(actual: &SchemaSnapshot) -> Vec<WarehouseMappingDrift> {
    let mut drifts = Vec::new();
    let Some(events_table) = actual.tables.get("events") else {
        return drifts;
    };

    for col in event_columns() {
        let expected_db_col = match col.name.as_str() {
            "event_id" => "id",
            "ledger_sequence" => "ledger",
            "contract_id" => "contract_id",
            "event_type" => "event_type",
            "topics" | "payload" => "event_data",
            "ingested_at" => "created_at",
            "tx_hash" => "tx_hash",
            other => other,
        };

        if !events_table.columns.contains_key(expected_db_col) {
            drifts.push(WarehouseMappingDrift {
                warehouse_column: col.name,
                expected_db_column: expected_db_col.to_string(),
                reason: format!(
                    "warehouse export column requires `events.{expected_db_col}` which is missing from schema"
                ),
            });
        }
    }

    drifts
}

/// Compare two [`SchemaSnapshot`]s and produce a deterministic [`SchemaDriftReport`].
pub fn compare_schemas(
    expected: &SchemaSnapshot,
    actual: &SchemaSnapshot,
    expected_source: impl Into<String>,
    actual_source: impl Into<String>,
) -> SchemaDriftReport {
    let mut missing_tables = Vec::new();
    let mut unexpected_tables = Vec::new();
    let mut column_drifts = Vec::new();

    for (table_name, expected_table) in &expected.tables {
        match actual.tables.get(table_name) {
            None => missing_tables.push(table_name.clone()),
            Some(actual_table) => {
                for (col_name, exp_col) in &expected_table.columns {
                    match actual_table.columns.get(col_name) {
                        None => column_drifts.push(ColumnDrift {
                            table: table_name.clone(),
                            column: col_name.clone(),
                            kind: ColumnDriftKind::Missing,
                            expected: Some(exp_col.data_type.clone()),
                            actual: None,
                        }),
                        Some(act_col) => {
                            if exp_col.data_type != act_col.data_type {
                                column_drifts.push(ColumnDrift {
                                    table: table_name.clone(),
                                    column: col_name.clone(),
                                    kind: ColumnDriftKind::TypeMismatch,
                                    expected: Some(exp_col.data_type.clone()),
                                    actual: Some(act_col.data_type.clone()),
                                });
                            }
                            if exp_col.nullable != act_col.nullable {
                                column_drifts.push(ColumnDrift {
                                    table: table_name.clone(),
                                    column: col_name.clone(),
                                    kind: ColumnDriftKind::NullabilityMismatch,
                                    expected: Some(if exp_col.nullable {
                                        "NULL".to_string()
                                    } else {
                                        "NOT NULL".to_string()
                                    }),
                                    actual: Some(if act_col.nullable {
                                        "NULL".to_string()
                                    } else {
                                        "NOT NULL".to_string()
                                    }),
                                });
                            }
                        }
                    }
                }

                for (col_name, act_col) in &actual_table.columns {
                    if !expected_table.columns.contains_key(col_name) {
                        column_drifts.push(ColumnDrift {
                            table: table_name.clone(),
                            column: col_name.clone(),
                            kind: ColumnDriftKind::Unexpected,
                            expected: None,
                            actual: Some(act_col.data_type.clone()),
                        });
                    }
                }
            }
        }
    }

    for table_name in actual.tables.keys() {
        if !expected.tables.contains_key(table_name) {
            unexpected_tables.push(table_name.clone());
        }
    }

    let missing_indexes: Vec<String> = expected
        .indexes
        .difference(&actual.indexes)
        .cloned()
        .collect();
    let unexpected_indexes: Vec<String> = actual
        .indexes
        .difference(&expected.indexes)
        .cloned()
        .collect();

    let warehouse_mapping_drifts = check_warehouse_event_mapping(actual);

    let has_drift = !missing_tables.is_empty()
        || !unexpected_tables.is_empty()
        || !column_drifts.is_empty()
        || !missing_indexes.is_empty()
        || !unexpected_indexes.is_empty()
        || !warehouse_mapping_drifts.is_empty();

    SchemaDriftReport {
        expected_source: expected_source.into(),
        actual_source: actual_source.into(),
        has_drift,
        table_count_expected: expected.tables.len(),
        table_count_actual: actual.tables.len(),
        index_count_expected: expected.indexes.len(),
        index_count_actual: actual.indexes.len(),
        missing_tables,
        unexpected_tables,
        column_drifts,
        missing_indexes,
        unexpected_indexes,
        warehouse_mapping_drifts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE_EVENTS_SQL: &str = r#"
        CREATE TABLE public.events (
            id TEXT PRIMARY KEY,
            ledger BIGINT NOT NULL,
            contract_id TEXT NOT NULL,
            event_type TEXT NOT NULL,
            event_data JSONB NOT NULL,
            tx_hash TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        );
        CREATE INDEX idx_events_ledger ON public.events (ledger);
    "#;

    #[test]
    fn identical_schemas_report_no_drift() {
        let expected = parse_sql_schema(BASE_EVENTS_SQL);
        let actual = parse_sql_schema(BASE_EVENTS_SQL);
        let report = compare_schemas(&expected, &actual, "migrations", "pg_dump");

        assert!(!report.has_drift);
        assert!(report.missing_tables.is_empty());
        assert!(report.unexpected_tables.is_empty());
        assert!(report.column_drifts.is_empty());
        assert!(report.missing_indexes.is_empty());
        assert!(report.unexpected_indexes.is_empty());
        assert!(report.warehouse_mapping_drifts.is_empty());
        assert!(report.to_markdown().contains("NO DRIFT"));
    }

    #[test]
    fn detects_missing_table_column_type_and_index_drift() {
        let expected = parse_sql_schema(
            r#"
            CREATE TABLE events (
                id TEXT PRIMARY KEY,
                ledger BIGINT NOT NULL,
                contract_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                event_data JSONB NOT NULL,
                tx_hash TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE audit_logs (
                id UUID PRIMARY KEY
            );
            CREATE INDEX idx_events_ledger ON events (ledger);
            "#,
        );

        let actual = parse_sql_schema(
            r#"
            CREATE TABLE events (
                id TEXT PRIMARY KEY,
                ledger INTEGER NOT NULL,
                contract_id TEXT,
                event_type TEXT NOT NULL,
                event_data JSONB NOT NULL,
                created_at TIMESTAMPTZ NOT NULL,
                extra_col TEXT
            );
            CREATE TABLE unexpected_table (id INT PRIMARY KEY);
            CREATE INDEX idx_extra ON events (created_at);
            "#,
        );

        let report = compare_schemas(&expected, &actual, "migrations", "live");
        assert!(report.has_drift);
        assert_eq!(report.missing_tables, vec!["audit_logs"]);
        assert_eq!(report.unexpected_tables, vec!["unexpected_table"]);
        assert_eq!(report.missing_indexes, vec!["idx_events_ledger"]);
        assert_eq!(report.unexpected_indexes, vec!["idx_extra"]);

        assert!(report.column_drifts.iter().any(|d| {
            d.table == "events" && d.column == "ledger" && d.kind == ColumnDriftKind::TypeMismatch
        }));
        assert!(report.column_drifts.iter().any(|d| {
            d.table == "events"
                && d.column == "contract_id"
                && d.kind == ColumnDriftKind::NullabilityMismatch
        }));
        assert!(report.column_drifts.iter().any(|d| {
            d.table == "events" && d.column == "tx_hash" && d.kind == ColumnDriftKind::Missing
        }));
        assert!(report.column_drifts.iter().any(|d| {
            d.table == "events" && d.column == "extra_col" && d.kind == ColumnDriftKind::Unexpected
        }));

        // Warehouse mapping drift should flag missing `tx_hash`.
        assert_eq!(report.warehouse_mapping_drifts.len(), 1);
        assert_eq!(report.warehouse_mapping_drifts[0].expected_db_column, "tx_hash");

        let md = report.to_markdown();
        assert!(md.contains("DRIFT DETECTED"));
        assert!(md.contains("Warehouse Event Mapping Drift"));
        assert!(report.to_json().is_ok());
    }

    #[test]
    fn alter_table_add_and_drop_column_updates_snapshot() {
        let sql = r#"
            CREATE TABLE events (
                id TEXT PRIMARY KEY,
                ledger BIGINT NOT NULL
            );
            ALTER TABLE events ADD COLUMN IF NOT EXISTS contract_id TEXT NOT NULL;
            ALTER TABLE events DROP COLUMN IF EXISTS ledger;
        "#;
        let snap = parse_sql_schema(sql);
        let events = snap.tables.get("events").expect("events table");
        assert!(events.columns.contains_key("contract_id"));
        assert!(!events.columns.contains_key("ledger"));
    }
}
