use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Write;

// ---------------------------------------------------------------------------
// Output stream routing
// ---------------------------------------------------------------------------

/// Route a diagnostic message (warning, progress, info) to the correct stream.
///
/// When JSON output is active, stdout must remain a pure JSON payload so that
/// consumers can parse it. Diagnostics therefore go to stderr in that case.
/// For non-JSON formats the message is written to stdout as before.
pub fn write_diagnostic(json_output: bool, message: &str) {
    if json_output {
        let _ = writeln!(std::io::stderr(), "{message}");
    } else {
        let _ = writeln!(std::io::stdout(), "{message}");
    }
}

/// Convenience wrapper for warnings.
pub fn write_warning(json_output: bool, message: &str) {
    write_diagnostic(json_output, &format!("warning: {message}"));
}

/// Convenience wrapper for progress updates.
pub fn write_progress(json_output: bool, message: &str) {
    write_diagnostic(json_output, &format!("progress: {message}"));
}

// ---------------------------------------------------------------------------
// API response shapes
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct SorobanEvent {
    pub contract_id:       String,
    pub event_type:        String,
    pub tx_hash:           String,
    pub ledger:            i64,
    pub ledger_closed_at:  String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_hash:       Option<String>,
    pub in_successful_call: bool,
    pub value:             Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic:             Option<Value>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct Contract {
    pub contract_id:   String,
    pub event_count:   Option<i64>,
    pub first_seen:    Option<String>,
    pub last_seen:     Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct EventStats {
    pub total_events:     i64,
    pub total_contracts:  i64,
    pub latest_ledger:    Option<i64>,
    pub events_last_24h:  Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct PaginatedEvents {
    pub events:  Vec<SorobanEvent>,
    pub page:    Option<u32>,
    pub limit:   Option<u32>,
    pub total:   Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum EventsResponse {
    Paginated(PaginatedEvents),
    List(Vec<SorobanEvent>),
}

impl EventsResponse {
    pub fn into_events(self) -> Vec<SorobanEvent> {
        match self {
            Self::Paginated(p) => p.events,
            Self::List(v)      => v,
        }
    }
}

// ---------------------------------------------------------------------------
// Query parameters
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
pub struct EventQuery {
    pub from_ledger:  Option<i64>,
    pub to_ledger:    Option<i64>,
    pub contract_id:  Option<String>,
    pub event_type:   Option<String>,
    pub tx_hash:      Option<String>,
    pub limit:        u32,
    pub page:         u32,
    pub sort:         String,
    pub sort_by:      String,
}

impl EventQuery {
    pub fn to_params(&self) -> Vec<(String, String)> {
        let mut p = vec![
            ("limit".into(),   self.limit.to_string()),
            ("page".into(),    self.page.to_string()),
            ("sort".into(),    self.sort.clone()),
            ("sort_by".into(), self.sort_by.clone()),
        ];
        if let Some(v) = self.from_ledger  { p.push(("from_ledger".into(), v.to_string())); }
        if let Some(v) = self.to_ledger    { p.push(("to_ledger".into(),   v.to_string())); }
        if let Some(v) = &self.contract_id { p.push(("contract_id".into(), v.clone())); }
        if let Some(v) = &self.event_type  { p.push(("event_type".into(),  v.clone())); }
        if let Some(v) = &self.tx_hash     { p.push(("tx_hash".into(),     v.clone())); }
        p
    }

    /// Build the API path — use the contract-specific endpoint when a
    /// contract_id filter is set, otherwise the general /v1/events path.
    pub fn path(&self) -> String {
        match &self.contract_id {
            Some(id) => format!("/v1/events/contract/{id}"),
            None     => "/v1/events".into(),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct ContractQuery {
    pub search: Option<String>,
    pub limit:  u32,
    pub page:   u32,
}

impl ContractQuery {
    pub fn path(&self) -> &'static str {
        "/v1/contracts"
    }

    pub fn to_params(&self) -> Vec<(String, String)> {
        let mut p = vec![
            ("limit".into(), self.limit.to_string()),
            ("page".into(),  self.page.to_string()),
        ];
        if let Some(s) = &self.search { p.push(("q".into(), s.clone())); }
        p
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_response_accepts_paginated_and_list() {
        let paginated: EventsResponse = serde_json::from_str(
            r#"{"events":[],"page":1,"limit":10,"total":0}"#,
        )
        .unwrap();
        assert!(paginated.into_events().is_empty());

        let list: EventsResponse = serde_json::from_str("[]").unwrap();
        assert!(list.into_events().is_empty());
    }

    #[test]
    fn event_query_params_and_path() {
        let q = EventQuery {
            contract_id: Some("CABC".into()),
            limit: 5,
            page: 2,
            sort: "desc".into(),
            sort_by: "ledger".into(),
            ..Default::default()
        };
        assert_eq!(q.path(), "/v1/events/contract/CABC");
        let params = q.to_params();
        assert!(params.contains(&("contract_id".into(), "CABC".into())));
        assert!(params.contains(&("limit".into(), "5".into())));
    }

    #[test]
    fn contract_query_params() {
        let q = ContractQuery { search: Some("foo".into()), limit: 1, page: 1 };
        assert_eq!(q.path(), "/v1/contracts");
        assert!(q.to_params().contains(&("q".into(), "foo".into())));
    }

    #[test]
    fn diagnostics_do_not_panic_for_json_and_non_json() {
        // JSON output routes diagnostics to stderr; non-JSON to stdout.
        // We only assert the routing decision is stable and never panics.
        write_warning(true, "json-mode warning");
        write_progress(true, "json-mode progress");
        write_warning(false, "text-mode warning");
        write_progress(false, "text-mode progress");
    }
}
