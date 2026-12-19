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
    let abi_hash = crate::contract_specs::compute_abi_hash(&abi);
    sqlx::query(
        "INSERT INTO contract_abis (contract_id, abi, abi_hash, is_valid, source, fetched_at, updated_at)
         VALUES ($1, $2, $3, true, 'manual', NOW(), NOW())
         ON CONFLICT (contract_id) DO UPDATE SET
             abi = EXCLUDED.abi,
             abi_hash = EXCLUDED.abi_hash,
             is_valid = true,
             source = 'manual',
             wasm_hash = NULL,
             fetched_at = NOW(),
             updated_at = NOW()",
    )
    .bind(&contract_id)
    .bind(&abi)
    .bind(&abi_hash)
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

    let network = crate::contract_specs::chain_identity(&state.config.stellar_rpc_url);
    let provenance = crate::contract_specs::build_abi_provenance(
        &abi,
        Some("manual"),
        Some(&abi_hash),
        Some(true),
        None,
        &network,
        Some(Utc::now()),
    );

    Ok(Json(json!({
        "contract_id": contract_id,
        "status": "registered",
        "source": provenance.source,
        "verification_status": provenance.verification_status,
        "provenance": provenance,
    })))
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
    let row = sqlx::query(
        "SELECT abi, created_at, updated_at, source, abi_hash, is_valid, wasm_hash, fetched_at \
         FROM contract_abis WHERE contract_id = $1",
    )
    .bind(&contract_id)
    .fetch_optional(&state.read_pool)
    .await?
    .ok_or(AppError::NotFound)?;

    let abi: Value = row.try_get("abi")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let source: Option<String> = row.try_get("source").ok();
    let abi_hash: Option<String> = row.try_get("abi_hash").ok().flatten();
    let is_valid: Option<bool> = row.try_get("is_valid").ok();
    let wasm_hash: Option<String> = row.try_get("wasm_hash").ok().flatten();
    let fetched_at: Option<DateTime<Utc>> = row.try_get("fetched_at").ok();

    let network = crate::contract_specs::chain_identity(&state.config.stellar_rpc_url);
    let provenance = crate::contract_specs::build_abi_provenance(
        &abi,
        source.as_deref(),
        abi_hash.as_deref(),
        is_valid,
        wasm_hash,
        &network,
        fetched_at,
    );

    Ok(Json(json!({
        "contract_id": contract_id,
        "abi": abi,
        "created_at": created_at,
        "updated_at": updated_at,
        "source": provenance.source,
        "verification_status": provenance.verification_status,
        "provenance": provenance,
    })))
}

/// Admin: create or update a contract's label/metadata (#1066, #1781, #1782).
///
/// Supports optimistic concurrency via `expected_revision` in the JSON body or
/// an `If-Match` HTTP header (e.g. `If-Match: "<contract_id>:3"`). When the
/// stored revision does not match, responds with `409 Conflict`.
#[utoipa::path(
    post,
    path = "/v1/admin/contracts/{contract_id}/metadata",
    tag = "admin",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    request_body = crate::contract_metadata::UpsertContractMetadata,
    responses(
        (status = 200, description = "Metadata upserted with incremented revision and ETag header", body = crate::contract_metadata::ContractMetadata),
        (status = 400, description = "Invalid contract_id, network, or revision header", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 409, description = "Optimistic concurrency revision conflict", body = ErrorResponse),
    )
)]
pub async fn upsert_contract_metadata(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<crate::contract_metadata::UpsertContractMetadata>,
) -> Result<impl IntoResponse, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let network = match input.network.as_deref() {
        Some(raw) => crate::contract_specs::normalize_network_id(raw)?,
        None => crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url)),
    };
    let if_match = headers
        .get(axum::http::header::IF_MATCH)
        .and_then(|v| v.to_str().ok());
    let expected_revision =
        crate::contract_metadata::resolve_expected_revision(input.expected_revision, if_match)
            .map_err(AppError::Validation)?;

    // Issue #1713 / #1781: uniqueness is validated against the full network scope
    // and revisions are checked with optimistic concurrency.
    let metadata = crate::contract_metadata::upsert_contract_metadata_checked(
        &state.pool,
        &contract_id,
        input,
        expected_revision,
        &network,
    )
    .await
    .map_err(AppError::from)?;

    // Issue #1742: refresh stale contract spec/summary data after dashboard mutations.
    crate::contract_specs::invalidate_contract_specs(&contract_id).await;

    let mut resp_headers = HeaderMap::new();
    if let Ok(etag_val) = axum::http::HeaderValue::from_str(&metadata.compute_etag()) {
        resp_headers.insert(axum::http::header::ETAG, etag_val);
    }
    Ok((resp_headers, Json(metadata)))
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

/// Public: read a contract's label/metadata (#1066, #1781, #1782).
///
/// Includes the current `revision` and strong `ETag` header for optimistic
/// concurrency updates via `If-Match`.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/metadata",
    tag = "contracts",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
    ),
    responses(
        (status = 200, description = "Contract metadata with revision and ETag", body = crate::contract_metadata::ContractMetadata),
        (status = 400, description = "Invalid contract_id", body = ErrorResponse),
        (status = 404, description = "No metadata registered", body = ErrorResponse),
    )
)]
pub async fn get_contract_metadata(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    let metadata =
        crate::contract_metadata::get_contract_metadata(&state.read_pool, &contract_id)
            .await?
            .ok_or(AppError::NotFound)?
            .with_revision_metadata(Some(network));
    let mut resp_headers = HeaderMap::new();
    if let Ok(etag_val) = axum::http::HeaderValue::from_str(&metadata.compute_etag()) {
        resp_headers.insert(axum::http::header::ETAG, etag_val);
    }
    Ok((resp_headers, Json(metadata)))
}

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct MetadataRevisionsParams {
    /// Maximum number of historical revisions to return (1-100, default 20).
    pub limit: Option<i64>,
}

/// Public: read historical metadata revisions for a contract (#1781, #1782).
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/metadata/revisions",
    tag = "contracts",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
        ("limit" = Option<i64>, Query, description = "Maximum revisions to return (1-100, default 20)"),
    ),
    responses(
        (status = 200, description = "Contract metadata revision history", body = serde_json::Value),
        (status = 400, description = "Invalid contract_id", body = ErrorResponse),
    )
)]
pub async fn get_contract_metadata_revisions(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Query(params): Query<MetadataRevisionsParams>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    let identity = crate::contract_specs::ContractIdentity::new(&contract_id, &network)?;
    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let revisions = crate::contract_metadata::get_contract_metadata_revisions(
        &state.read_pool,
        &contract_id,
        limit,
    )
    .await?;
    Ok(Json(json!({
        "contract_id": contract_id,
        "network": network,
        "contract_identity": identity,
        "revisions": revisions,
    })))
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
    let mut rows = crate::warehouse::execute_with_timeout(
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

    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    for row in &mut rows {
        row.network = Some(network.clone());
        row.contract_identity = crate::contract_specs::ContractIdentity::new(&row.contract_id, &network).ok();
    }

    let total: i64 = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contracts_list_count",
        sqlx::query_scalar("SELECT COUNT(DISTINCT contract_id) FROM events"),
    )
    .await?;

    let mut result = json!({
        "data": rows,
        "network": network,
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

/// Optional query parameters for `GET /v1/contracts/{contract_id}/summary`
/// (Issue #1780). When omitted, the endpoint preserves its exact existing
/// cached / materialized-view behavior.
#[derive(Debug, Default, Clone, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractSummaryQuery {
    /// Inclusive lower bound on ledger sequence number (positive integer).
    pub start_ledger: Option<i64>,
    /// Inclusive upper bound on ledger sequence number (positive integer, >= start_ledger).
    pub end_ledger: Option<i64>,
    /// Optional network identifier to preserve network-boundary validation.
    pub network: Option<String>,
    /// Optional declared contract schema version (e.g. `v1`).
    pub schema_version: Option<String>,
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
/// When `start_ledger` and/or `end_ledger` query parameters are supplied
/// (Issue #1780), the summary is computed directly over the bounded inclusive
/// ledger range without reading or polluting the unfiltered summary cache.
/// When no filters are supplied, uses the `mv_contract_summary` materialized
/// view as the primary data source and falls back to a direct query if stale
/// or unavailable.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/summary",
    tag = "events",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (56-char, starts with C; normalized: trimmed and upper-cased before lookup)"),
        ("start_ledger" = Option<i64>, Query, description = "Inclusive minimum ledger sequence number"),
        ("end_ledger" = Option<i64>, Query, description = "Inclusive maximum ledger sequence number"),
        ("network" = Option<String>, Query, description = "Optional network scope identifier"),
        ("schema_version" = Option<String>, Query, description = "Optional contract schema version (e.g. v1)"),
    ),
    responses(
        (status = 200, description = "Contract summary", body = crate::models::ContractDetailSummary),
        (status = 400, description = "Invalid contract_id or ledger range filter", body = ErrorResponse),
        (status = 404, description = "Contract not found", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contract_summary(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Query(params): Query<ContractSummaryQuery>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    let identity = crate::contract_specs::ContractIdentity::new(&contract_id, &network).ok();
    let cache_key = identity
        .as_ref()
        .map(|id| id.qualified_id.clone())
        .unwrap_or_else(|| format!("{network}:{contract_id}"));

    // Issue #1780: validate untrusted ledger-range, network, and schema-version filters.
    let ledger_filter = crate::contract_specs::validate_ledger_range_filter(
        params.start_ledger,
        params.end_ledger,
    )?;
    let validated_network = match params.network.as_deref() {
        Some(raw) => Some(crate::contract_specs::validate_network_id(raw)?),
        None => None,
    };
    let validated_schema_version = match params.schema_version.as_deref() {
        Some(raw) => Some(crate::contract_specs::validate_schema_version(raw)?),
        None => None,
    };

    // Bounded ledger-range query path: bypasses unfiltered cache and MV so
    // filtered responses are exact and never pollute the unfiltered cache.
    if !ledger_filter.is_unbounded() {
        let row = crate::warehouse::execute_with_timeout(
            &state.read_pool,
            "contract_summary_ledger_range",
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
                 FROM events \
                 WHERE contract_id = $1 \
                   AND ($2::bigint IS NULL OR ledger >= $2) \
                   AND ($3::bigint IS NULL OR ledger <= $3)",
            )
            .bind(&contract_id)
            .bind(ledger_filter.start_ledger)
            .bind(ledger_filter.end_ledger),
        )
        .await?;

        let summary = ContractDetailSummary {
            contract_id: contract_id.clone(),
            total_events: row.try_get("total_events")?,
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
        };

        let mut payload = serde_json::to_value(&summary)?;
        payload["applied_ledger_filter"] = ledger_filter.to_json();
        if let Some(net) = validated_network {
            payload["network"] = json!(net);
        }
        if let Some(ver) = validated_schema_version {
            payload["schema_version"] = json!(ver);
        }
        return Ok(Json(payload));
    }

    let ttl = summary_cache_ttl();

    // Check in-process cache (Issue #1742 / #1782: network-scoped key, skip invalidated entries)
    {
        let cache = contract_summary_cache().lock().await;
        if let Some((summary, inserted_at)) = cache.get(&cache_key) {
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
                network: Some(network.clone()),
                contract_identity: identity.clone(),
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
                network: Some(network.clone()),
                contract_identity: identity.clone(),
            }
        }
    };

    // Check for not-found after materialized view path
    if summary.total_events == 0 {
        return Err(AppError::NotFound);
    }

    // Store in cache (scoped by network-qualified identity)
    {
        let mut cache = contract_summary_cache().lock().await;
        cache.insert(cache_key, (summary.clone(), std::time::Instant::now()));
    }
    // Issue #1742: the freshly computed summary supersedes any pending invalidation.
    crate::contract_specs::mark_contract_specs_fresh(&contract_id).await;

    Ok(Json(serde_json::to_value(&summary)?))
}

/// GET /v1/contracts/search?q=prefix
///
/// Returns contract IDs matching the given prefix (minimum 4 characters) with
/// stable keyset cursor pagination ordered by `(event_count DESC, contract_id ASC)`
/// (Issue #1779).
///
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
        ("cursor" = Option<String>, Query, description = "Opaque keyset cursor returned by the previous page"),
    ),
    responses(
        (status = 200, description = "Matching contract IDs with event counts and stable cursor pagination", body = Vec<crate::models::ContractSearchResult>),
        (status = 400, description = "Prefix too short (< 4 chars), missing, or invalid cursor", body = ErrorResponse),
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
    let network = crate::contract_specs::chain_identity(&state.config.stellar_rpc_url);
    let decoded_cursor = match params.cursor.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(
            crate::contract_specs::decode_contract_search_cursor(raw, &prefix, &network)?,
        ),
        _ => None,
    };

    let like_pattern = format!("{}%", prefix);
    let fetch_limit = limit + 1;
    let cursor_count = decoded_cursor.as_ref().map(|c| c.event_count);
    let cursor_contract_id = decoded_cursor.as_ref().map(|c| c.contract_id.as_str());

    let mut rows = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contracts_search",
        sqlx::query_as::<_, ContractSearchResult>(
            "SELECT contract_id, event_count, last_event_at FROM ( \
                 SELECT contract_id, COUNT(*) AS event_count, MAX(timestamp) AS last_event_at \
                 FROM events WHERE contract_id LIKE $1 \
                 GROUP BY contract_id \
             ) s \
             WHERE ($2::bigint IS NULL OR (s.event_count < $2 OR (s.event_count = $2 AND s.contract_id > $3))) \
             ORDER BY s.event_count DESC, s.contract_id ASC \
             LIMIT $4",
        )
        .bind(&like_pattern)
        .bind(cursor_count)
        .bind(cursor_contract_id)
        .bind(fetch_limit),
    )
    .await?;

    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    for row in &mut rows {
        row.network = Some(network.clone());
        row.contract_identity = crate::contract_specs::ContractIdentity::new(&row.contract_id, &network).ok();
    }

    Ok(Json(json!({
        "data": rows,
        "network": network,
        "query": prefix,
        "limit": limit,
        "next_cursor": next_cursor,
        "has_more": has_more,
    })))
}

/// Query parameters for `GET /v1/contracts/{contract_id}/upgrades` (Issue #1768).
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractUpgradeHistoryParams {
    /// Inclusive lower ledger bound for upgrade history filtering.
    pub from_ledger: Option<i64>,
    /// Inclusive upper ledger bound for upgrade history filtering.
    pub to_ledger: Option<i64>,
    /// Maximum upgrade records to return (1–100, default 50).
    pub limit: Option<i64>,
}

/// `GET /v1/contracts/{contract_id}/upgrades`
///
/// Exposes chronological contract WASM upgrade history with ledger-bounded
/// spec diffs (Issue #1768). Preserves network boundaries when resolving cached
/// specs and handles Stellar Asset Contracts explicitly without RPC lookups.
#[utoipa::path(
    get,
    path = "/v1/contracts/{contract_id}/upgrades",
    tag = "contracts",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased before lookup)"),
        ("from_ledger" = Option<i64>, Query, description = "Inclusive lower ledger bound"),
        ("to_ledger" = Option<i64>, Query, description = "Inclusive upper ledger bound"),
        ("limit" = Option<i64>, Query, description = "Maximum upgrade records to return (1–100, default 50)"),
    ),
    responses(
        (status = 200, description = "Contract upgrade history with ledger-bounded spec diffs", body = serde_json::Value),
        (status = 400, description = "Invalid contract_id or ledger bounds", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_contract_upgrade_history(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Query(params): Query<ContractUpgradeHistoryParams>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let bounds = crate::contract_specs::validate_ledger_bounds(
        params.from_ledger,
        params.to_ledger,
    )?;
    let limit = params.limit.unwrap_or(50).clamp(1, 100) as usize;
    let network = crate::contract_specs::chain_identity(&state.config.stellar_rpc_url);

    if crate::contract_specs::is_sac_address(&contract_id) {
        return Ok(Json(json!({
            "contract_id": contract_id,
            "network": network,
            "spec_status": "no_wasm_spec",
            "from_ledger": bounds.from_ledger,
            "to_ledger": bounds.to_ledger,
            "total_upgrades": 0,
            "upgrades": [],
        })));
    }

    let version_rows = crate::warehouse::execute_with_timeout(
        &state.read_pool,
        "contract_upgrade_history",
        sqlx::query(
            "SELECT wasm_hash, first_seen_ledger, observed_at, is_upgrade \
             FROM contract_versions \
             WHERE contract_id = $1 \
             ORDER BY COALESCE(first_seen_ledger, 0) ASC, id ASC",
        )
        .bind(&contract_id),
    )
    .await?;

    let mut version_inputs = Vec::with_capacity(version_rows.len());
    for row in version_rows {
        let wasm_hash: String = row.try_get("wasm_hash")?;
        let first_seen_ledger: Option<i64> = row.try_get("first_seen_ledger")?;
        let observed_at: Option<DateTime<Utc>> = row.try_get("observed_at").ok();
        let is_upgrade: bool = row.try_get("is_upgrade")?;

        let cache_key = crate::contract_specs::spec_cache_key(&network, &wasm_hash);
        let spec: Option<Value> = sqlx::query_scalar(
            "SELECT spec FROM contract_spec_cache WHERE wasm_hash = $1",
        )
        .bind(&cache_key)
        .fetch_optional(&state.read_pool)
        .await
        .ok()
        .flatten();

        version_inputs.push(crate::contract_specs::UpgradeVersionInput {
            wasm_hash,
            first_seen_ledger,
            observed_at,
            is_upgrade,
            spec,
        });
    }

    let mut upgrades = crate::contract_specs::build_upgrade_history(&version_inputs, bounds);
    let total_upgrades = upgrades.len();
    if upgrades.len() > limit {
        upgrades.truncate(limit);
    }

    Ok(Json(json!({
        "contract_id": contract_id,
        "network": network,
        "from_ledger": bounds.from_ledger,
        "to_ledger": bounds.to_ledger,
        "total_upgrades": total_upgrades,
        "upgrades": upgrades,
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
    /// Compatibility mode enforced against any existing schema for this contract
    /// (`"backward"`, `"forward"`, `"full"`, or `"none"`). Defaults to `"backward"`.
    #[serde(default)]
    pub compatibility_mode: Option<String>,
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

    let mode = crate::contract_specs::parse_compatibility_mode(
        payload.compatibility_mode.as_deref(),
    )?;

    let validator = state
        .schema_validator
        .as_ref()
        .ok_or_else(|| AppError::Internal("Schema validator not initialized".to_string()))?;

    // Issue #1770: validate Draft-7 schema syntax and compatibility against any
    // active contract event schema before accepting the new revision.
    let existing = validator.get_schema(&contract_id).await;
    let compatibility = crate::contract_specs::validate_contract_event_schema_compatibility(
        existing.as_ref(),
        &payload.schema,
        mode,
    )?;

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
            "compatibility": compatibility,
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
    let contract_id = canonical_contract_id(&contract_id)?;
    // Issue #1711: the ABI cache lookup is chain-scoped; the chain identity is
    // part of the cache key so cross-network ABIs are never returned.
    match crate::abi::fetch_contract_abi(&state.pool, &state.abi_cache, &contract_id).await {
        Some(abi) => {
            let meta_row = sqlx::query(
                "SELECT source, abi_hash, is_valid, wasm_hash, fetched_at \
                 FROM contract_abis WHERE contract_id = $1",
            )
            .bind(&contract_id)
            .fetch_optional(&state.read_pool)
            .await
            .ok()
            .flatten();

            let (source, abi_hash, is_valid, wasm_hash, fetched_at) = match meta_row {
                Some(row) => (
                    row.try_get::<String, _>("source").ok(),
                    row.try_get::<Option<String>, _>("abi_hash").ok().flatten(),
                    row.try_get::<bool, _>("is_valid").ok(),
                    row.try_get::<Option<String>, _>("wasm_hash").ok().flatten(),
                    row.try_get::<DateTime<Utc>, _>("fetched_at").ok(),
                ),
                None => (None, None, None, None, None),
            };

            let network = crate::contract_specs::chain_identity(&state.config.stellar_rpc_url);
            let provenance = crate::contract_specs::build_abi_provenance(
                &abi,
                source.as_deref(),
                abi_hash.as_deref(),
                is_valid,
                wasm_hash,
                &network,
                fetched_at,
            );

            Ok(Json(json!({
                "contract_id": contract_id,
                "abi": abi,
                "verification_status": provenance.verification_status,
                "provenance": provenance,
            })))
        }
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
    
    let network = crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url));
    let identity = crate::contract_specs::ContractIdentity::new(&contract_id, &network).ok();
    Ok(Json(models::ContractExistsResponse {
        contract_id: contract_id.to_string(),
        exists: exists_in_filter,
        method: if state.indexer_state.bloom_filter.is_some() {
            "bloom_filter".to_string()
        } else {
            "database_query".to_string()
        },
        network: Some(network),
        contract_identity: identity,
    }))
}

// ============================================================================
// Issue #1772: Human-readable composite Soroban ScVal rendering endpoint
// ============================================================================

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct RenderScValRequest {
    /// Raw Soroban ScVal encoded as base64 XDR string or stellar-xdr serde JSON.
    pub value: Value,
    /// Optional declared schema version boundary (e.g. `"v1"`).
    pub schema_version: Option<String>,
    /// Optional network identifier; defaults to the server's active network.
    pub network: Option<String>,
    /// Optional maximum composite nesting depth (clamped to safe bounds).
    pub max_depth: Option<usize>,
    /// Optional maximum elements per composite container (clamped to safe bounds).
    pub max_elements: Option<usize>,
    /// Optional maximum inline bytes preview length (clamped to safe bounds).
    pub max_bytes_preview: Option<usize>,
}

/// Render an untrusted Soroban `ScVal` composite value into a predictable,
/// bounded human-readable JSON structure (#1772, #1782).
///
/// `POST /v1/contracts/{contract_id}/scval/render`
#[utoipa::path(
    post,
    path = "/v1/contracts/{contract_id}/scval/render",
    tag = "contracts",
    params(
        ("contract_id" = String, Path, description = "Stellar contract ID (normalized: trimmed and upper-cased)"),
    ),
    request_body = RenderScValRequest,
    responses(
        (status = 200, description = "Human-readable composite ScVal rendering", body = serde_json::Value),
        (status = 400, description = "Invalid contract_id, network, or schema_version", body = ErrorResponse),
    )
)]
pub async fn render_contract_scval(
    State(state): State<AppState>,
    Path(contract_id): Path<String>,
    Json(req): Json<RenderScValRequest>,
) -> Result<Json<Value>, AppError> {
    let contract_id = canonical_contract_id(&contract_id)?;
    let network = match req.network.as_deref() {
        Some(raw) => crate::contract_specs::normalize_network_id(raw)?,
        None => crate::contract_specs::current_network_id(Some(&state.config.stellar_rpc_url)),
    };
    let identity = crate::contract_specs::ContractIdentity::new(&contract_id, &network)?;
    let schema_version = match req.schema_version.as_deref() {
        Some(raw) => Some(
            crate::contract_specs::validate_schema_version(raw)
                .map_err(|e| AppError::Validation(e.to_string()))?,
        ),
        None => None,
    };

    let defaults = crate::scval_format::CompositeRenderLimits::default();
    let limits = crate::scval_format::CompositeRenderLimits {
        max_depth: req.max_depth.unwrap_or(defaults.max_depth),
        max_elements: req.max_elements.unwrap_or(defaults.max_elements),
        max_bytes_preview: req.max_bytes_preview.unwrap_or(defaults.max_bytes_preview),
    }
    .clamped();

    let rendered = crate::contract_specs::render_stored_composite_scval(
        &req.value,
        None,
        &[],
        &limits,
        &network,
        schema_version.as_deref(),
    );

    Ok(Json(json!({
        "contract_id": contract_id,
        "network": network,
        "contract_identity": identity,
        "result": rendered,
    })))
}

#[derive(serde::Deserialize)]
pub struct ContractExistsParams {
    pub id: String,
}

// ============================================================================
// Issue #1771: Reusable simulation fixtures for decoded Soroban event payloads
// ============================================================================

/// Query parameters for `GET /v1/contracts/simulation-fixtures`.
#[derive(Debug, Default, serde::Deserialize, utoipa::ToSchema)]
pub struct ContractSimulationFixturesParams {
    /// Network boundary (`testnet`, `mainnet`, `futurenet`, `standalone`). Defaults to `testnet`.
    pub network: Option<String>,
    /// Spec-version boundary (e.g. `v1`). Defaults to `v1`.
    pub spec_version: Option<String>,
    /// Optional specific fixture identifier (`sep41_transfer`, `sep41_mint`,
    /// `dex_swap`, `governance_vote`, `unknown_variant`).
    pub fixture_id: Option<String>,
}

/// Return deterministic, reusable simulation fixtures for decoded Soroban event
/// payloads scoped to the requested `(network, spec_version)` boundary.
///
/// `GET /v1/contracts/simulation-fixtures?network=testnet&spec_version=v1&fixture_id=...`
#[utoipa::path(
    get,
    path = "/v1/contracts/simulation-fixtures",
    tag = "contracts",
    params(
        ("network" = Option<String>, Query, description = "Network boundary (testnet, mainnet, futurenet, standalone)"),
        ("spec_version" = Option<String>, Query, description = "Spec version boundary (e.g. v1)"),
        ("fixture_id" = Option<String>, Query, description = "Optional single fixture ID to retrieve"),
    ),
    responses(
        (status = 200, description = "Deterministic decoded Soroban event simulation fixtures"),
        (status = 400, description = "Invalid network or spec_version"),
        (status = 404, description = "Requested fixture_id does not exist"),
    )
)]
pub async fn get_contract_simulation_fixtures(
    Query(params): Query<ContractSimulationFixturesParams>,
) -> Result<Json<Value>, AppError> {
    let network = params.network.as_deref().unwrap_or("testnet");
    let spec_version = params.spec_version.as_deref().unwrap_or("v1");

    if let Some(fixture_id) = params.fixture_id.as_deref().filter(|s| !s.trim().is_empty()) {
        let fixture = crate::contract_specs::simulation_fixture_by_id(
            fixture_id,
            network,
            spec_version,
        )?
        .ok_or(AppError::NotFound)?;
        return Ok(Json(json!({
            "network": fixture.network,
            "spec_version": fixture.spec_version,
            "fixture": fixture,
        })));
    }

    let fixtures = crate::contract_specs::all_simulation_fixtures(network, spec_version)?;
    let normalized_network = fixtures
        .first()
        .map(|f| f.network.clone())
        .unwrap_or_else(|| network.to_string());
    let normalized_version = fixtures
        .first()
        .map(|f| f.spec_version.clone())
        .unwrap_or_else(|| spec_version.to_string());

    Ok(Json(json!({
        "network": normalized_network,
        "spec_version": normalized_version,
        "count": fixtures.len(),
        "fixtures": fixtures,
    })))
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

    #[test]
    fn render_composite_scval_handles_nested_and_unknown_values() {
        let limits = crate::scval_format::CompositeRenderLimits::default();
        let nested_json = json!({
            "map": [
                {"key": {"symbol": "k"}, "val": {"vec": [{"u32": 1}, {"u32": 2}]}}
            ]
        });
        let ok_res = crate::contract_specs::render_stored_composite_scval(
            &nested_json,
            None,
            &[],
            &limits,
            "testnet",
            Some("v1"),
        );
        assert_eq!(ok_res.network, "testnet");
        assert_eq!(ok_res.schema_version.as_deref(), Some("v1"));
        assert_eq!(ok_res.display, "{k: [1, 2]}");
        assert!(!ok_res.truncated);

        let unknown_res = crate::contract_specs::render_stored_composite_scval(
            &json!({"unrecognized": "payload"}),
            None,
            &[],
            &limits,
            "mainnet",
            None,
        );
        assert_eq!(unknown_res.rendered["kind"], "unknown");
        assert_eq!(unknown_res.display, "<unknown scval>");
    }

    #[test]
    fn metadata_optimistic_concurrency_reconciles_if_match_and_body() {
        let id = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";
        let identity = crate::contract_specs::ContractIdentity::new(id, "mainnet").unwrap();

        let next = crate::contract_specs::validate_metadata_revision_update(
            &identity,
            Some(2),
            Some(2),
            Some(&format!("\"{id}:2\"")),
        )
        .unwrap();
        assert_eq!(next, 3);

        // Mismatched body vs If-Match is rejected as validation error
        let mismatch = crate::contract_specs::validate_metadata_revision_update(
            &identity,
            Some(2),
            Some(2),
            Some("\"3\""),
        )
        .unwrap_err();
        assert!(matches!(mismatch, AppError::Validation(_)));
    }
}
