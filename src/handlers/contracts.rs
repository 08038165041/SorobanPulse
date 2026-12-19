//! Contract handlers: listing, search, summaries, ABI, metadata and schema registry (Issue #1241).

#[allow(unused_imports)]
use super::*;

pub(super) static CONTRACTS_CACHE: OnceLock<Mutex<Option<CacheEntry>>> = OnceLock::new();

pub(super) fn contracts_cache() -> &'static Mutex<Option<CacheEntry>> {
    CONTRACTS_CACHE.get_or_init(|| Mutex::new(None))
}

/// Maximum accepted `Retry-After` delay (in seconds) when honoring server
/// rate-limit reset metadata. Anything larger is treated as untrusted and
/// ignored so SDK retry consumers fall back to their own backoff schedule.
pub const MAX_RATE_LIMIT_RETRY_AFTER_SECS: u64 = 86_400;

/// Validated rate-limit reset metadata surfaced to SDK retry consumers.
///
/// Both fields are optional: when the server does not advertise reset
/// metadata (or advertises malformed/out-of-range values) they are omitted so
/// consumers fall back to their default retry policy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
pub struct RateLimitResetMetadata {
    /// Delay in seconds before the next request should be attempted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_after_seconds: Option<u64>,
    /// Absolute UTC timestamp at which the rate-limit window resets.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate_limit_reset_at: Option<DateTime<Utc>>,
}

impl RateLimitResetMetadata {
    /// Returns `true` when no usable reset metadata is available.
    pub fn is_empty(&self) -> bool {
        self.retry_after_seconds.is_none() && self.rate_limit_reset_at.is_none()
    }
}

/// Parse an untrusted `Retry-After` header value into a bounded delay in seconds.
///
/// Accepts either a non-negative integer number of seconds or an HTTP-date.
/// Values that are malformed, negative, or exceed [`MAX_RATE_LIMIT_RETRY_AFTER_SECS`]
/// are rejected (returning `None`) rather than propagated to SDK consumers.
pub fn parse_retry_after_seconds(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return (secs <= MAX_RATE_LIMIT_RETRY_AFTER_SECS).then_some(secs);
    }
    // HTTP-date form (RFC 7231 IMF-fixdate).
    let reset_at = DateTime::parse_from_rfc2822(trimmed)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))?;
    let delta = reset_at.signed_duration_since(Utc::now());
    if delta <= chrono::Duration::zero() {
        return Some(0);
    }
    let secs = delta.num_seconds();
    if secs < 0 || secs as u64 > MAX_RATE_LIMIT_RETRY_AFTER_SECS {
        return None;
    }
    Some(secs as u64)
}

/// Build validated rate-limit reset metadata from optional untrusted header values.
///
/// `retry_after` is parsed with [`parse_retry_after_seconds`]; `reset_at` is
/// parsed as an RFC 3339 timestamp and only retained when it is in the future
/// and within [`MAX_RATE_LIMIT_RETRY_AFTER_SECS`]. Malformed or out-of-range
/// inputs are dropped silently (never logged with raw values) so callers fall
/// back to default retry behavior.
pub fn build_rate_limit_reset_metadata(
    retry_after: Option<&str>,
    reset_at: Option<&str>,
) -> RateLimitResetMetadata {
    let retry_after_seconds = retry_after.and_then(parse_retry_after_seconds);

    let rate_limit_reset_at = reset_at.and_then(|raw| {
        let parsed = DateTime::parse_from_rfc3339(raw.trim())
            .ok()
            .map(|dt| dt.with_timezone(&Utc))?;
        let delta = parsed.signed_duration_since(Utc::now());
        if delta <= chrono::Duration::zero() {
            return None;
        }
        if delta.num_seconds() as u64 > MAX_RATE_LIMIT_RETRY_AFTER_SECS {
            return None;
        }
        Some(parsed)
    });

    RateLimitResetMetadata {
        retry_after_seconds,
        rate_limit_reset_at,
    }
}

/// Extract rate-limit reset metadata from request headers, if present.
pub fn rate_limit_reset_metadata_from_headers(headers: &HeaderMap) -> RateLimitResetMetadata {
    let retry_after = headers
        .get("retry-after")
        .and_then(|v| v.to_str().ok());
    let reset_at = headers
        .get("x-ratelimit-reset")
        .and_then(|v| v.to_str().ok());
    build_rate_limit_reset_metadata(retry_after, reset_at)
}

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractHistoryParams {
    pub bucket: Option<String>,
    pub days: Option<i64>,
    pub from: Option<String>,
    pub to: Option<String>,
}

#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/stats/history",
    tag = "events",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
        ("bucket" = Option<String>, Query, description = "Aggregation bucket. Currently only 1d is supported"),
        ("days" = Option<i64>, Query, description = "Number of daily buckets to return"),
        ("from" = Option<String>, Query, description = "Start date, YYYY-MM-DD"),
        ("to" = Option<String>, Query, description = "End date, YYYY-MM-DD"),
    ),
    responses(
        (status = 200, description = "Daily contract event and unique transaction history", body = serde_json::Value),
        (status = 400, description = "Invalid contract_id, bucket, or date range", body = ErrorResponse),
    )
)]
pub async fn get_contract_stats_history(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Query(params): Query<ContractHistoryParams>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let bucket = params.bucket.as_deref().unwrap_or("1d");
    if bucket != "1d" {
        return Err(AppError::Validation("unsupported bucket: only bucket=1d is supported".to_string()));
    }

    let today = Utc::now().date_naive();
    let (start_date, end_date) = if params.from.is_some() || params.to.is_some() {
        let from = params.from.as_deref().ok_or_else(|| AppError::Validation("from is required when to is provided".to_string()))?;
        let to = params.to.as_deref().ok_or_else(|| AppError::Validation("to is required when from is provided".to_string()))?;
        let start = chrono::NaiveDate::parse_from_str(from, "%Y-%m-%d")
            .map_err(|_| AppError::Validation("from must be YYYY-MM-DD".to_string()))?;
        let end = chrono::NaiveDate::parse_from_str(to, "%Y-%m-%d")
            .map_err(|_| AppError::Validation("to must be YYYY-MM-DD".to_string()))?;
        (start, end)
    } else {
        let days = params.days.unwrap_or(30);
        if !(1..=366).contains(&days) {
            return Err(AppError::Validation("days must be between 1 and 366".to_string()));
        }
        (today - chrono::Duration::days(days - 1), today)
    };
    if start_date > end_date {
        return Err(AppError::Validation("from must be <= to".to_string()));
    }
    if (end_date - start_date).num_days() + 1 > 366 {
        return Err(AppError::Validation("date range cannot exceed 366 daily buckets".to_string()));
    }

    let start = std::time::Instant::now();
    let rows = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contract_stats_history",
        sqlx::query(
            r#"
            SELECT d::date AS date,
                   COALESCE(s.event_count, 0)::bigint AS event_count,
                   COALESCE(s.unique_tx_count, 0)::bigint AS unique_tx_count
            FROM generate_series($2::date, $3::date, interval '1 day') AS d
            LEFT JOIN (
                SELECT timestamp::date AS event_date,
                       COUNT(*) AS event_count,
                       COUNT(DISTINCT tx_hash) AS unique_tx_count
                FROM events
                WHERE contract_id = $1
                  AND timestamp::date BETWEEN $2::date AND $3::date
                GROUP BY timestamp::date
            ) s ON s.event_date = d::date
            ORDER BY d::date ASC
            "#,
        )
        .bind(&contract_id)
        .bind(start_date)
        .bind(end_date),
    )
    .await?;
    crate::metrics::record_contract_history_query_duration(start.elapsed());

    let data = rows
        .into_iter()
        .map(|row| {
            let date: chrono::NaiveDate = row.try_get("date")?;
            let event_count: i64 = row.try_get("event_count")?;
            let unique_tx_count: i64 = row.try_get("unique_tx_count")?;
            Ok(json!({ "date": date, "event_count": event_count, "unique_tx_count": unique_tx_count }))
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;

    Ok(Json(json!({ "contract_id": contract_id, "bucket": bucket, "data": data })))
}

#[utoipa::path(
    post,
    path = "/v1/admin/contracts/{contract_id}/abi",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    request_body(content = Value, description = "ABI JSON array", content_type = "application/json"),
    responses(
        (status = 200, description = "ABI registered"),
        (status = 400, description = "Invalid contract_id or ABI", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn register_contract_abi(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Json(abi): Json<Value>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    // Issue #607: validate ABI structure before persisting.
    if let Err(e) = crate::abi::validate_abi(&abi) {
        crate::metrics::record_abi_validation_failure(&contract_id);
        return Err(AppError::Validation(e));
    }
    sqlx::query(
        "INSERT INTO contract_abis (contract_id, abi, updated_at)
         VALUES ($1, $2, NOW())
         ON CONFLICT (contract_id) DO UPDATE SET abi = EXCLUDED.abi, updated_at = NOW()",
    )
    .bind(&contract_id)
    .bind(&abi)
    .execute(&state.pool)
    .await?;

    // Issue #607: invalidate the in-process cache so the next read fetches fresh data.
    // Issue #1711: cache keys are chain-scoped so the same contract ID on a
    // different network never shares cached ABI/spec data.
    crate::abi::invalidate_abi_cache(&state.abi_cache, &contract_id).await;

    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    crate::contract_specs::invalidate_contract_specs(&contract_id).await;

    let pool = state.pool.clone();
    let backfill_contract_id = contract_id.clone();
    let backfill_abi = abi.clone();
    tokio::spawn(async move {
        crate::abi::decode_existing_events(pool, backfill_contract_id, backfill_abi).await;
    });

    Ok(Json(
        json!({ "contract_id": contract_id, "status": "registered" }),
    ))
}

#[utoipa::path(
    get,
    path = "/v1/admin/contracts/{contract_id}/abi",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Registered ABI", body = serde_json::Value),
        (status = 400, description = "Invalid contract_id", body = ErrorResponse),
        (status = 404, description = "ABI not found", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contract_abi(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let row = sqlx::query("SELECT abi, created_at, updated_at FROM contract_abis WHERE contract_id = $1")
        .bind(&contract_id)
        .fetch_optional(&state.read_pool)
        .await?
        .ok_or(AppError::NotFound)?;

    let abi: Value = row.try_get("abi")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(Json(json!({ "contract_id": contract_id, "abi": abi, "created_at": created_at, "updated_at": updated_at })))
}

/// Admin: create or update a contract's label/metadata (#1066).
#[utoipa::path(
    post,
    path = "/v1/admin/contracts/{contract_id}/metadata",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    request_body = crate::contract_metadata::UpsertContractMetadata,
    responses(
        (status = 200, description = "Metadata upserted", body = crate::contract_metadata::ContractMetadata),
        (status = 400, description = "Invalid contract_id", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn upsert_contract_metadata(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Json(input): Json<crate::contract_metadata::UpsertContractMetadata>,
) -> Result<Json<crate::contract_metadata::ContractMetadata>, AppError> {
    validate_contract_id(&contract_id)?;
    // Issue #1713: uniqueness is validated against the full network scope
    // (contract_id + network) so metadata cannot collide across networks.
    let metadata =
        crate::contract_metadata::upsert_contract_metadata(&state.pool, &contract_id, input)
            .await?;
    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    crate::contract_specs::invalidate_contract_specs(&contract_id).await;
    Ok(Json(metadata))
}

/// Admin: delete a contract's label/metadata (#1066).
pub async fn delete_contract_metadata(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let deleted =
        crate::contract_metadata::delete_contract_metadata(&state.pool, &contract_id).await?;
    if !deleted {
        return Err(AppError::NotFound);
    }
    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    crate::contract_specs::invalidate_contract_specs(&contract_id).await;
    Ok(Json(json!({ "contract_id": contract_id, "status": "deleted" })))
}

/// Public: read a contract's label/metadata (#1066).
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/metadata",
    tag = "contracts",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Contract metadata", body = crate::contract_metadata::ContractMetadata),
        (status = 400, description = "Invalid contract_id", body = ErrorResponse),
        (status = 404, description = "No metadata registered", body = ErrorResponse),
    )
)]
pub async fn get_contract_metadata(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<crate::contract_metadata::ContractMetadata>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let metadata =
        crate::contract_metadata::get_contract_metadata(&state.read_pool, &contract_id)
            .await?
            .ok_or(AppError::NotFound)?;
    Ok(Json(metadata))
}

/// Query parameters for bulk contract metadata registry imports (#1774, #1775).
#[derive(Debug, Default, serde::Deserialize, utoipa::ToSchema)]
pub struct BulkImportMetadataParams {
    /// When `true`, validate entries and return a dry-run diff preview without
    /// persisting changes or invalidating caches.
    #[serde(default)]
    pub preview: bool,
    /// Versioned JSON Schema to validate entries against (default: `"v1"`,
    /// supported: `"v1"`, `"v2"`).
    pub schema_version: Option<String>,
    /// Optional target network boundary (`mainnet`, `testnet`, `futurenet`,
    /// `standalone`). Entries declaring a different network are rejected.
    pub network: Option<String>,
}

/// Query parameters for retrieving the versioned contract metadata JSON Schema (#1774).
#[derive(Debug, Default, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractMetadataSchemaParams {
    /// Schema version to retrieve (default: `"v1"`, supported: `"v1"`, `"v2"`).
    pub version: Option<String>,
}

/// Admin: retrieve the versioned JSON Schema used for contract metadata imports (#1774).
#[utoipa::path(
    get,
    path = "/v1/admin/contracts/metadata/schema",
    tag = "admin",
    params(
        ("version" = Option<String>, Query, description = "Metadata schema version (default: v1; supported: v1, v2)"),
    ),
    responses(
        (status = 200, description = "Versioned JSON Schema for imported contract metadata", body = serde_json::Value),
        (status = 400, description = "Unsupported or invalid schema version", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contract_metadata_schema(
    Query(params): Query<ContractMetadataSchemaParams>,
) -> Result<Json<Value>, AppError> {
    let requested = params
        .version
        .as_deref()
        .unwrap_or(crate::contract_specs::DEFAULT_CONTRACT_METADATA_SCHEMA_VERSION);
    let canonical = crate::contract_specs::validate_schema_version(requested)?;
    let schema = crate::contract_specs::contract_metadata_schema(&canonical)?;
    Ok(Json(json!({
        "schema_version": canonical,
        "supported_versions": crate::contract_specs::supported_metadata_schema_versions(),
        "schema": schema,
    })))
}

/// Admin: bulk import contract labels from a JSON array of
/// `{contract_id, name, description, project_url, source_repo, tags, verified}` (#1066, #1774, #1775).
///
/// Every entry is validated against the requested versioned JSON Schema
/// (`schema_version=v1` by default, or `v2` with `network` and `spec_version`
/// boundary fields), and each `contract_id` is canonicalized before lookup or
/// write. When `preview=true`, no database writes or cache invalidations occur
/// and a deterministic dry-run diff report is returned instead.
#[utoipa::path(
    post,
    path = "/v1/admin/contracts/metadata/import",
    tag = "admin",
    params(
        ("preview" = Option<bool>, Query, description = "Dry-run preview mode: validate and diff without writing"),
        ("schema_version" = Option<String>, Query, description = "Metadata JSON schema version (default: v1; supported: v1, v2)"),
        ("network" = Option<String>, Query, description = "Optional network boundary (mainnet, testnet, futurenet, standalone)"),
    ),
    request_body(content = Vec<Value>, description = "Array of contract metadata entries", content_type = "application/json"),
    responses(
        (status = 200, description = "Import result or dry-run preview report", body = serde_json::Value),
        (status = 400, description = "Schema validation failure or unsupported schema version", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn bulk_import_contract_metadata(
    State(state): State<AppState>,
    Query(params): Query<BulkImportMetadataParams>,
    Json(entries): Json<Vec<Value>>,
) -> Result<Json<Value>, AppError> {
    if params.preview {
        // Collect candidate canonical contract IDs for a single read-only batch lookup.
        let mut candidate_ids = Vec::with_capacity(entries.len());
        let mut seen = std::collections::HashSet::with_capacity(entries.len());
        for entry in &entries {
            if let Some(raw_id) = entry.get("contract_id").and_then(Value::as_str) {
                if let Ok(canonical) = crate::contract_specs::canonical_contract_id(raw_id) {
                    if seen.insert(canonical.clone()) {
                        candidate_ids.push(canonical);
                    }
                }
            }
        }
        let existing_rows =
            crate::contract_metadata::get_contract_metadata_batch(&state.read_pool, &candidate_ids)
                .await?;
        let existing_map: std::collections::HashMap<_, _> = existing_rows
            .into_iter()
            .map(|row| (row.contract_id.clone(), row))
            .collect();

        let preview = crate::contract_specs::build_bulk_import_preview(
            &entries,
            &existing_map,
            params.schema_version.as_deref(),
            params.network.as_deref(),
        )?;
        return Ok(Json(serde_json::to_value(preview)?));
    }

    let (validated, report) = crate::contract_specs::validate_imported_metadata_batch(
        &entries,
        params.schema_version.as_deref(),
        params.network.as_deref(),
    )?;

    if !report.valid {
        let summary = report
            .errors
            .iter()
            .take(5)
            .map(|e| format!("entry[{}].{}: {}", e.index, e.field, e.message))
            .collect::<Vec<_>>()
            .join("; ");
        return Err(AppError::Validation(format!(
            "contract metadata schema ({}) validation failed for {} of {} entries: {}",
            report.schema_version, report.invalid_count, report.total_entries, summary
        )));
    }

    let parsed: Vec<(String, crate::contract_metadata::UpsertContractMetadata)> = validated
        .into_iter()
        .map(|item| (item.contract_id, item.metadata))
        .collect();
    let imported_ids: Vec<String> = parsed.iter().map(|(id, _)| id.clone()).collect();
    let count = crate::contract_metadata::bulk_import(&state.pool, parsed).await?;
    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    for contract_id in &imported_ids {
        crate::contract_specs::invalidate_contract_specs(contract_id).await;
    }
    Ok(Json(json!({
        "imported": count,
        "schema_version": report.schema_version,
        "preview": false,
    })))
}

#[utoipa::path(
    get,
    path = "/v1/contracts",
    tag = "events",
    params(
        ("page" = Option<i64>, Query, description = "Page number (default 1)"),
        ("limit" = Option<i64>, Query, description = "Items per page (1-100, default 20)"),
        ("sort" = Option<String>, Query, description = "Sort order: event_count_desc, event_count_asc, last_seen_desc (default), first_seen_asc"),
    ),
    responses(
        (status = 200, description = "Paginated list of indexed contract IDs with event counts, ledger info, deployer, WASM hash and label"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 429, description = "Too many requests", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    )
)]
pub async fn get_contracts(
    State(state): State<AppState>,
    Query(params): Query<PaginationParams>,
    headers: HeaderMap,
) -> Result<Json<Value>, AppError> {
    let limit = params.limit();
    let offset = params.offset();

    // Determine sort order
    let sort_clause = match params.sort {
        Some(SortOrder::Asc) => "ORDER BY event_count ASC",
        _ => "ORDER BY last_seen_ledger DESC",
    };

    // Issue #1255: join the deployment registry and the labels registry.
    let rows = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contracts_list",
        sqlx::query_as::<_, ContractSummary>(&format!(
            "SELECT s.*, c.deployer, c.wasm_hash, c.deployed_at, m.name AS label FROM ( \
                 SELECT contract_id, COUNT(*) AS event_count, MIN(ledger) AS first_seen_ledger, \
                 MAX(ledger) AS last_seen_ledger, MAX(timestamp) AS last_event_at \
                 FROM events GROUP BY contract_id {} \
                 LIMIT $1 OFFSET $2 \
             ) s \
             LEFT JOIN contracts c ON c.contract_id = s.contract_id \
             LEFT JOIN contract_metadata m ON m.contract_id = s.contract_id \
             {}",
            sort_clause, sort_clause
        ))
        .bind(limit)
        .bind(offset),
    )
    .await?;

    let total: i64 = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contracts_list_count",
        sqlx::query_scalar("SELECT COUNT(DISTINCT contract_id) FROM events"),
    )
    .await?;

    let mut result = json!({
        "data": rows,
        "total": total,
        "page": params.page.unwrap_or(1),
        "limit": limit,
    });

    // Issue #1740: surface validated rate-limit reset metadata so SDK retry
    // consumers can compute delays without parsing raw headers themselves.
    let reset_metadata = rate_limit_reset_metadata_from_headers(&headers);
    if !reset_metadata.is_empty() {
        result["rate_limit"] = serde_json::to_value(&reset_metadata)?;
    }

    Ok(Json(result))
}

/// In-process TTL cache for per-contract summary data.
pub(super) static CONTRACT_SUMMARY_CACHE: OnceLock<Mutex<std::collections::HashMap<String, (ContractDetailSummary, std::time::Instant)>>> = OnceLock::new();

pub(super) fn contract_summary_cache() -> &'static Mutex<std::collections::HashMap<String, (ContractDetailSummary, std::time::Instant)>> {
    CONTRACT_SUMMARY_CACHE.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// TTL for contract summary cache entries (configurable via env, default 60s).
pub(super) fn summary_cache_ttl() -> std::time::Duration {
    let secs: u64 = std::env::var("CONTRACT_SUMMARY_CACHE_TTL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    std::time::Duration::from_secs(secs)
}

/// GET /v1/contracts/:contract_id/summary
///
/// Returns a per-contract summary: total events, first/last event timestamp,
/// event type breakdown, unique tx count, and ledger range.
///
/// The `contract_id` path segment is canonicalized (trimmed, upper-cased) before
/// any cache or registry lookup, so case/whitespace variants resolve to the same
/// entry and malformed identifiers return a `400` validation error.
///
/// Uses the `mv_contract_summary` materialized view as the primary data source.
/// Falls back to a direct query if the view is stale or unavailable.
/// Results are cached in-process with a configurable TTL.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/summary",
    tag = "events",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (56-char, starts with C; normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Contract summary", body = crate::models::ContractDetailSummary),
        (status = 400, description = "Invalid contract_id format", body = ErrorResponse),
        (status = 404, description = "Contract not found", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contract_summary(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;

    let ttl = summary_cache_ttl();

    // Check in-process cache (Issue #1742: skip entries invalidated by dashboard mutations)
    {
        let cache = contract_summary_cache().lock().await;
        if let Some((summary, inserted_at)) = cache.get(&contract_id) {
            if inserted_at.elapsed() < ttl
                && !crate::contract_specs::is_contract_specs_stale(&contract_id)
            {
                return Ok(Json(serde_json::to_value(summary)?));
            }
        }
    }

    // Try the canonical materialized view first
    let mv_row = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contract_summary_mv",
        sqlx::query(
            "SELECT event_count, first_event_timestamp, latest_event_timestamp, min_ledger, \
             max_ledger, unique_tx_count, contract_events, diagnostic_events, system_events \
             FROM mv_contract_summary WHERE contract_id = $1",
        )
        .bind(&contract_id),
    )
    .await;

    let summary = match mv_row {
        Ok(Some(row)) => {
            ContractDetailSummary {
                contract_id: contract_id.clone(),
                total_events: row.try_get("event_count")?,
                first_event_at: row.try_get("first_event_timestamp")?,
                last_event_at: row.try_get("latest_event_timestamp")?,
                unique_tx_count: row.try_get("unique_tx_count")?,
                ledger_range: LedgerRange {
                    min: row.try_get("min_ledger")?,
                    max: row.try_get("max_ledger")?,
                },
                event_type_breakdown: EventTypeBreakdown {
                    contract: row.try_get("contract_events")?,
                    diagnostic: row.try_get("diagnostic_events")?,
                    system: row.try_get("system_events")?,
                },
                from_cache: true,
            }
        }
        // Materialized view missing or stale — fall back to direct query
        _ => {
            let row = crate::warehouse::execute_with_timeout(
                &state.read_pool,
                "contract_summary_direct",
                sqlx::query(
                    "SELECT \
                        COUNT(*)                                                        AS total_events, \
                        MIN(timestamp)                                                  AS first_event_at, \
                        MAX(timestamp)                                                  AS last_event_at, \
                        MIN(ledger)                                                     AS min_ledger, \
                        MAX(ledger)                                                     AS max_ledger, \
                        COUNT(DISTINCT tx_hash)                                         AS unique_tx_count, \
                        COUNT(*) FILTER (WHERE event_type = 'contract')                 AS contract_events, \
                        COUNT(*) FILTER (WHERE event_type = 'diagnostic')               AS diagnostic_events, \
                        COUNT(*) FILTER (WHERE event_type = 'system')                   AS system_events \
                     FROM events WHERE contract_id = $1",
                )
                .bind(&contract_id),
            )
            .await?;

            let total_events: i64 = row.try_get("total_events")?;
            if total_events == 0 {
                return Err(AppError::NotFound);
            }

            ContractDetailSummary {
                contract_id: contract_id.clone(),
                total_events,
                first_event_at: row.try_get("first_event_at")?,
                last_event_at: row.try_get("last_event_at")?,
                unique_tx_count: row.try_get("unique_tx_count")?,
                ledger_range: LedgerRange {
                    min: row.try_get("min_ledger")?,
                    max: row.try_get("max_ledger")?,
                },
                event_type_breakdown: EventTypeBreakdown {
                    contract: row.try_get("contract_events")?,
                    diagnostic: row.try_get("diagnostic_events")?,
                    system: row.try_get("system_events")?,
                },
                from_cache: false,
            }
        }
    };

    // Check for not-found after materialized view path
    if summary.total_events == 0 {
        return Err(AppError::NotFound);
    }

    // Store in cache
    {
        let mut cache = contract_summary_cache().lock().await;
        cache.insert(contract_id.clone(), (summary.clone(), std::time::Instant::now()));
    }
    // Issue #1742: the freshly computed summary supersedes any pending invalidation.
    crate::contract_specs::mark_contract_specs_fresh(&contract_id).await;

    Ok(Json(serde_json::to_value(&summary)?))
}

/// GET /v1/contracts/search?q=prefix
///
/// Returns contract IDs matching the given prefix (minimum 4 characters).
/// The prefix is canonicalized (trimmed, upper-cased) before the lookup so that
/// case variants match the same registry entries.
/// Uses a `LIKE 'prefix%'` query against the existing `contract_id` index.
#[utoipa::path(
    get,
    path = "/v1/contracts/search",
    tag = "events",
    params(
        ("q" = String, Query, description = "Contract ID prefix to search for (minimum 4 characters; normalized: trimmed and upper-cased)"),
        ("limit" = Option<i64>, Query, description = "Maximum results to return (1–100, default 20)"),
    ),
    responses(
        (status = 200, description = "Matching contract IDs with event counts", body = Vec<crate::models::ContractSearchResult>),
        (status = 400, description = "Prefix too short (< 4 chars) or missing", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contracts_search(
    State(state): State<AppState>,
    Query(params): Query<ContractSearchParams>,
) -> Result<Json<Value>, AppError> {
    let prefix = params.q.as_deref().unwrap_or("").trim().to_ascii_uppercase();

    if prefix.len() < 4 {
        return Err(AppError::Validation(
            "q must be at least 4 characters to prevent full-table scans".to_string(),
        ));
    }

    // Sanitize: only allow alphanumeric characters in the prefix to prevent injection
    if !prefix.chars().all(|c| c.is_ascii_alphanumeric()) {
        return Err(AppError::Validation(
            "q must contain only alphanumeric characters".to_string(),
        ));
    }

    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let like_pattern = format!("{}%", prefix);

    let rows = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contracts_search",
        sqlx::query_as::<_, ContractSearchResult>(
            "SELECT contract_id, COUNT(*) AS event_count, MAX(timestamp) AS last_event_at \
             FROM events WHERE contract_id LIKE $1 \
             GROUP BY contract_id ORDER BY event_count DESC LIMIT $2",
        )
        .bind(&like_pattern)
        .bind(limit),
    )
    .await?;

    Ok(Json(json!({
        "data": rows,
        "query": prefix,
        "limit": limit,
    })))
}

/// Query the min and max indexed ledger from the events table.
/// Returns `(None, None)` when no events have been indexed yet.
pub(super) async fn get_indexed_ledger_range(
    pool: &sqlx::PgPool,
) -> Result<(Option<i64>, Option<i64>), AppError> {
    let row = sqlx::query("SELECT MIN(ledger) AS min_ledger, MAX(ledger) AS max_ledger FROM events")
        .fetch_one(pool)
        .await?;
    let min: Option<i64> = row.try_get("min_ledger")?;
    let max: Option<i64> = row.try_get("max_ledger")?;
    Ok((min, max))
}

// ============================================================================
// Schema Management Endpoints
// ============================================================================

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct RegisterSchemaRequest {
    /// JSON Schema definition (Draft 7)
    pub schema: Value,
    /// Optional human-readable description of this schema (issue #617 versioning)
    pub description: Option<String>,
}

/// Register or update a JSON Schema for a contract.
///
/// The `contract_id` is canonicalized before validation and registration so that
/// case/whitespace variants resolve to the same schema registry entry.
#[utoipa::path(
    post,
    path = "/v1/admin/contracts/{contract_id}/schema",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Contract ID (normalized: trimmed and upper-cased before lookup)")
    ),
    request_body = RegisterSchemaRequest,
    responses(
        (status = 200, description = "Schema registered successfully"),
        (status = 400, description = "Invalid schema or contract ID"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(
        ("api_key" = [])
    )
)]
pub async fn register_contract_schema(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Json(payload): Json<RegisterSchemaRequest>,
) -> Result<impl IntoResponse, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;

    let validator = state
        .schema_validator
        .as_ref()
        .ok_or_else(|| AppError::Internal("Schema validator not initialized".to_string()))?;

    validator
        .register_schema_described(
            &contract_id,
            &payload.schema,
            payload.description.as_deref(),
        )
        .await
        .map_err(|e| AppError::Validation(format!("Invalid schema: {}", e)))?;

    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    crate::contract_specs::invalidate_contract_specs(&contract_id).await;

    // Return the current version after registration
    let info = validator.get_schema_info(&contract_id).await;
    Ok((
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "message": "Schema registered successfully",
            "contract_id": contract_id,
            "version": info.map(|i| i.version).unwrap_or(1),
        })),
    ))
}

/// List all registered JSON Schemas (metadata only, no schema body)
#[utoipa::path(
    get,
    path = "/v1/admin/schemas",
    tag = "admin",
    responses(
        (status = 200, description = "List of registered schemas"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(
        ("api_key" = [])
    )
)]
pub async fn list_contract_schemas(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, AppError> {
    let validator = state
        .schema_validator
        .as_ref()
        .ok_or_else(|| AppError::Internal("Schema validator not initialized".to_string()))?;

    let schemas = validator
        .list_schemas()
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    Ok((StatusCode::OK, Json(json!({ "schemas": schemas }))))
}

/// Get the JSON Schema for a contract.
///
/// The `contract_id` is canonicalized before the registry lookup.
#[utoipa::path(
    get,
    path = "/v1/admin/contracts/{contract_id}/schema",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Contract ID (normalized: trimmed and upper-cased before lookup)")
    ),
    responses(
        (status = 200, description = "Schema retrieved successfully"),
        (status = 404, description = "No schema registered for this contract"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(
        ("api_key" = [])
    )
)]
pub async fn get_contract_schema(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;

    let validator = state
        .schema_validator
        .as_ref()
        .ok_or_else(|| AppError::Internal("Schema validator not initialized".to_string()))?;

    let schema = validator
        .get_schema(&contract_id)
        .await
        .ok_or(AppError::NotFound)?;

    Ok((StatusCode::OK, Json(json!({ "schema": schema }))))
}

/// Delete the JSON Schema for a contract.
///
/// The `contract_id` is canonicalized before the registry lookup.
#[utoipa::path(
    delete,
    path = "/v1/admin/contracts/{contract_id}/schema",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Contract ID (normalized: trimmed and upper-cased before lookup)")
    ),
    responses(
        (status = 200, description = "Schema deleted successfully"),
        (status = 404, description = "No schema registered for this contract"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(
        ("api_key" = [])
    )
)]
pub async fn delete_contract_schema(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;

    let validator = state
        .schema_validator
        .as_ref()
        .ok_or_else(|| AppError::Internal("Schema validator not initialized".to_string()))?;

    let deleted = validator
        .delete_schema(&contract_id)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    if deleted {
        // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
        crate::contract_specs::invalidate_contract_specs(&contract_id).await;
        Ok((
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "message": "Schema deleted successfully"
            })),
        ))
    } else {
        Err(AppError::NotFound)
    }
}

// ── Issue #607: GET /v1/contracts/{contract_id}/abi (cached) ─────────────────

/// Return the cached ABI for a contract (cache-backed, with hit/miss metrics).
///
/// The `contract_id` is canonicalized before the cache/registry lookup so that
/// case/whitespace variants resolve to the same cached entry.
///
/// `GET /v1/contracts/{contract_id}/abi/cached`
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/abi/cached",
    tag = "events",
    params(
        ("contract_id" = String, Path, description = "Contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Contract ABI"),
        (status = 400, description = "Invalid contract_id"),
        (status = 404, description = "ABI not found"),
    )
)]
pub async fn get_contract_abi_cached(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    validate_contract_id(&contract_id)?;
    // Issue #1711: the ABI cache lookup is chain-scoped; the chain identity is
    // part of the cache key so cross-network ABIs are never returned.
    match crate::abi::fetch_contract_abi(&state.pool, &state.abi_cache, &contract_id).await {
        Some(abi) => Ok(Json(json!({ "contract_id": contract_id, "abi": abi }))),
        None => Err(AppError::NotFound),
    }
}

// ── Issues #1714/#1715/#1716: schema-version-aware topic decoding ────────────

/// Optional query parameters for version-aware ABI/topic decoding.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractAbiVersionParams {
    /// Declared contract schema version to decode indexed event topics with.
    /// When omitted, the contract's declared version is used if one exists.
    pub schema_version: Option<String>,
}

/// Decode indexed event topics for a contract using the declared contract
/// schema version (Issues #1714, #1715, #1716).
///
/// `GET /v1/contracts/{contract_id}/abi/decode?schema_version=...`
///
/// * Topics are decoded with the schema version declared for the contract
///   (or the explicitly requested `schema_version`), never an implicit
///   "current" version.
/// * Unknown/mismatched declared versions are rejected with `400`.
/// * Contracts without a declared version fall back to the existing
///   unversioned ABI decoding behavior.
/// * Stellar Asset Contracts (SAC) resolve to `"no_wasm_spec"` and never
///   schedule WASM spec fetches.
/// * The resolved upgrade boundary is surfaced in the response.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/abi/decode",
    tag = "events",
    params(
        ("contract_id" = String, Path, description = "Contract ID"),
        ("schema_version" = Option<String>, Query, description = "Declared contract schema version to decode with"),
    ),
    responses(
        (status = 200, description = "Decoded indexed event topics using the declared schema version"),
        (status = 400, description = "Invalid contract ID or unknown schema version", body = ErrorResponse),
        (status = 404, description = "ABI not found", body = ErrorResponse),
    )
)]
pub async fn decode_contract_event_topics(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Query(params): Query<ContractAbiVersionParams>,
) -> Result<Json<Value>, AppError> {
    validate_contract_id(&contract_id)?;

    // Validate untrusted version input before any lookup.
    let requested_version = match params.schema_version.as_deref() {
        Some(raw) => Some(
            crate::contract_specs::validate_schema_version(raw)
                .map_err(|e| AppError::Validation(e.to_string()))?,
        ),
        None => None,
    };

    // Stellar Asset Contracts have no WASM spec; never schedule a fetch.
    if crate::contract_specs::is_stellar_asset_contract(&contract_id) {
        return Ok(Json(json!({
            "contract_id": contract_id,
            "schema_version": Value::Null,
            "spec_status": "no_wasm_spec",
            "upgrade_boundary": Value::Null,
            "topics": [],
        })));
    }

    let resolved = crate::contract_specs::resolve_contract_spec_version(
        &state.read_pool,
        &contract_id,
        requested_version.as_deref(),
    )
    .await
    .map_err(|e| AppError::Validation(e.to_string()))?;

    let abi = match crate::abi::fetch_contract_abi(&state.pool, &state.abi_cache, &contract_id).await {
        Some(abi) => abi,
        None => return Err(AppError::NotFound),
    };

    let decoded = crate::contract_specs::decode_indexed_topics_with_version(
        &abi,
        &resolved.schema_version,
    )
    .map_err(|e| AppError::Validation(e.to_string()))?;

    Ok(Json(json!({
        "contract_id": contract_id,
        "schema_version": resolved.schema_version,
        "spec_status": resolved.spec_status,
        "upgrade_boundary": resolved.upgrade_boundary,
        "topics": decoded,
    })))
}

// ============================================================================
// Issue #627: Bloom filter based contract existence check
// ============================================================================

/// Check if a contract has any indexed events using the bloom filter.
///
/// `GET /v1/contracts/exists?id=CABC...`
///
/// The `id` query parameter is canonicalized (trimmed, upper-cased) before the
/// bloom-filter or database lookup, so case/whitespace variants resolve to the
/// same registry entry and malformed identifiers return a `400` validation error.
///
/// Returns whether the contract is likely to exist based on the bloom filter.
/// This is a fast check without a database query.
#[utoipa::path(
    get,
    path = "/v1/contracts/exists",
    tag = "contracts",
    params(
        ("id", description = "Contract ID to check (normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Contract existence check result", body = ContractExistsResponse),
        (status = 400, description = "Invalid contract ID"),
    )
)]
pub async fn check_contract_exists(
    State(state): State<AppState>,
    Query(params): Query<ContractExistsParams>,
) -> Result<impl IntoResponse, AppError> {
    use models::ContractId;

    let contract_id = canonical_contract_id(&params.id)?;

    // Validate contract ID format
    ContractId::validate(&contract_id)?;

    // Check if contract exists in bloom filter
    let exists_in_filter = if let Some(ref filter) = state.indexer_state.bloom_filter {
        filter.contains_contract(&contract_id)
    } else {
        // If bloom filter is not available, do a DB lookup
        let count: i64 = crate::warehouse::execute_with_timeout(
            &state.pool,
            "contract_exists",
            sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE contract_id = $1 LIMIT 1")
                .bind(contract_id),
        )
        .await?;
        count > 0
    };
    
    Ok(Json(models::ContractExistsResponse {
        contract_id: contract_id.to_string(),
        exists: exists_in_filter,
        method: if state.indexer_state.bloom_filter.is_some() {
            "bloom_filter".to_string()
        } else {
            "database_query".to_string()
        },
    }))
}

#[derive(serde::Deserialize)]
pub struct ContractExistsParams {
    pub id: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn invalidate_contract_specs_marks_summary_stale() {
        let contract_id = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM";
        crate::contract_specs::mark_contract_specs_fresh(contract_id).await;
        assert!(!crate::contract_specs::is_contract_specs_stale(contract_id));

        crate::contract_specs::invalidate_contract_specs(contract_id).await;
        assert!(crate::contract_specs::is_contract_specs_stale(contract_id));

        crate::contract_specs::mark_contract_specs_fresh(contract_id).await;
        assert!(!crate::contract_specs::is_contract_specs_stale(contract_id));
    }

    #[tokio::test]
    async fn invalidate_contract_specs_is_scoped_per_contract() {
        let mutated = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAD2KM";
        let untouched = "CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAFCT4";
        crate::contract_specs::mark_contract_specs_fresh(mutated).await;
        crate::contract_specs::mark_contract_specs_fresh(untouched).await;

        crate::contract_specs::invalidate_contract_specs(mutated).await;
        assert!(crate::contract_specs::is_contract_specs_stale(mutated));
        assert!(!crate::contract_specs::is_contract_specs_stale(untouched));
    }

    #[tokio::test]
    async fn invalidate_contract_specs_ignores_blank_ids() {
        crate::contract_specs::invalidate_contract_specs("   ").await;
        assert!(!crate::contract_specs::is_contract_specs_stale("   "));
    }

    #[tokio::test]
    async fn get_contract_metadata_schema_returns_v1_and_v2_and_rejects_unknown() {
        let v1 = get_contract_metadata_schema(Query(ContractMetadataSchemaParams {
            version: None,
        }))
        .await
        .unwrap()
        .0;
        assert_eq!(v1["schema_version"], "v1");
        assert_eq!(v1["schema"]["additionalProperties"], false);

        let v2 = get_contract_metadata_schema(Query(ContractMetadataSchemaParams {
            version: Some("v2".to_string()),
        }))
        .await
        .unwrap()
        .0;
        assert_eq!(v2["schema_version"], "v2");
        assert!(v2["schema"]["properties"]["network"].is_object());
        assert!(v2["schema"]["properties"]["spec_version"].is_object());

        let unknown = get_contract_metadata_schema(Query(ContractMetadataSchemaParams {
            version: Some("v99".to_string()),
        }))
        .await;
        assert!(unknown.is_err());
    }

    #[test]
    fn bulk_import_params_default_preserves_existing_write_behavior() {
        let params: BulkImportMetadataParams = serde_json::from_value(json!({})).unwrap();
        assert!(!params.preview);
        assert!(params.schema_version.is_none());
        assert!(params.network.is_none());

        let preview_params: BulkImportMetadataParams = serde_json::from_value(json!({
            "preview": true,
            "schema_version": "v2",
            "network": "mainnet"
        }))
        .unwrap();
        assert!(preview_params.preview);
        assert_eq!(preview_params.schema_version.as_deref(), Some("v2"));
        assert_eq!(preview_params.network.as_deref(), Some("mainnet"));
    }
}
