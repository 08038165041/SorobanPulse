//! Admin handlers: indexer control, replay, re-encryption, anonymization, archive, config, feature flags and export jobs (Issue #1241).

#[allow(unused_imports)]
use super::*;

// --- Async Export Job and Import Endpoint Stubs ---
// Dummy job store for demonstration
pub(super) type JobId = String;
pub(super) type JobStatus = String;
pub(super) static EXPORT_JOBS: OnceLock<Arc<RwLock<HashMap<JobId, JobStatus>>>> = OnceLock::new();
pub(super) static IMPORT_JOBS: OnceLock<Arc<RwLock<HashMap<JobId, JobStatus>>>> = OnceLock::new();

pub(super) fn export_jobs() -> Arc<RwLock<HashMap<JobId, JobStatus>>> {
    EXPORT_JOBS.get_or_init(|| Arc::new(RwLock::new(HashMap::new()))).clone()
}
pub(super) fn import_jobs() -> Arc<RwLock<HashMap<JobId, JobStatus>>> {
    IMPORT_JOBS.get_or_init(|| Arc::new(RwLock::new(HashMap::new()))).clone()
}

/// Start an async export job (stub)
pub async fn start_export_job(State(_state): State<AppState>) -> impl IntoResponse {
    let job_id = Uuid::new_v4().to_string();
    export_jobs().write().await.insert(job_id.clone(), "pending".to_string());
    Json(json!({"job_id": job_id}))
}

/// Get export job status (stub)
pub async fn get_export_job_status(Path(job_id): Path<String>) -> impl IntoResponse {
    let status = export_jobs().read().await.get(&job_id).cloned().unwrap_or("not_found".to_string());
    Json(json!({"job_id": job_id, "status": status, "progress": 42}))
}

/// Download completed export (stub)
pub async fn download_export_job(Path(job_id): Path<String>) -> impl IntoResponse {
    // Just return a dummy file
    let data = b"exported data";
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_DISPOSITION, format!("attachment; filename=\"export_{job_id}.bin\""))
        .body(Body::from(data.as_slice()))
        .unwrap_or_else(|e| response_build_error(e))
}

/// Start an import job (stub)
pub async fn start_import_job(State(_state): State<AppState>) -> impl IntoResponse {
    let job_id = Uuid::new_v4().to_string();
    import_jobs().write().await.insert(job_id.clone(), "pending".to_string());
    Json(json!({"job_id": job_id}))
}

/// Get import job status (stub)
pub async fn get_import_job_status(Path(job_id): Path<String>) -> impl IntoResponse {
    let status = import_jobs().read().await.get(&job_id).cloned().unwrap_or("not_found".to_string());
    Json(json!({"job_id": job_id, "status": status, "progress": 42}))
}

/// Pause the indexer loop without stopping the HTTP server.
#[utoipa::path(
    post,
    path = "/v1/admin/indexer/pause",
    tag = "admin",
    responses(
        (status = 200, description = "Indexer paused"),
        (status = 403, description = "Not the active indexer", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn pause_indexer(
    State(state): State<AppState>,
) -> Result<Json<Value>, AppError> {
    if !state
        .indexer_state
        .is_active_indexer
        .load(Ordering::Relaxed)
    {
        return Err(AppError::Forbidden(
            "pause endpoint only available on active indexer".to_string(),
        ));
    }
    state.indexer_state.is_paused.store(true, Ordering::Relaxed);
    tracing::info!("Indexer paused via admin API");
    Ok(Json(json!({ "indexer_paused": true })))
}

/// Resume a previously paused indexer loop.
#[utoipa::path(
    post,
    path = "/v1/admin/indexer/resume",
    tag = "admin",
    responses(
        (status = 200, description = "Indexer resumed"),
        (status = 403, description = "Not the active indexer", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn resume_indexer(
    State(state): State<AppState>,
) -> Result<Json<Value>, AppError> {
    if !state
        .indexer_state
        .is_active_indexer
        .load(Ordering::Relaxed)
    {
        return Err(AppError::Forbidden(
            "resume endpoint only available on active indexer".to_string(),
        ));
    }
    state
        .indexer_state
        .is_paused
        .store(false, Ordering::Relaxed);
    tracing::info!("Indexer resumed via admin API");
    Ok(Json(json!({ "indexer_paused": false })))
}

/// Get pool configuration and generate tuning recommendations
#[utoipa::path(
    get,
    path = "/v1/admin/pool-config",
    tag = "admin",
    responses(
        (status = 200, description = "Pool configuration retrieved", body = PoolTuningGuide),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_pool_tuning_guide(
    State(state): State<AppState>,
) -> Result<Json<crate::models::PoolTuningGuide>, (StatusCode, Json<Value>)> {
    let pool_stats = crate::db_pool::management::get_pool_config(&state.db, state.pool_stats.clone(), state.config.db_max_connections)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))))?;

    let current_config = crate::models::PoolConfig {
        max_connections: state.config.db_max_connections,
        min_connections: state.config.db.min_connections.unwrap_or(1),
        connection_timeout_secs: 30,
        idle_timeout_secs: 600,
        exhaustion_threshold: 0.9,
        sample_interval_secs: 15,
    };

    let guide = crate::db_pool::management::generate_tuning_guide(&pool_stats, &current_config);
    Ok(Json(guide))
}

/// Get comprehensive statistics report for all tables
#[utoipa::path(
    get,
    path = "/v1/admin/statistics/report",
    tag = "admin",
    responses(
        (status = 200, description = "Statistics report for all tables", body = Vec<StatisticsReportItem>),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Failed to generate report", body = ErrorResponse),
    )
)]
pub async fn get_statistics_report(
    State(state): State<AppState>,
) -> Result<Json<Vec<crate::models::StatisticsReportItem>>, (StatusCode, Json<Value>)> {
    crate::statistics_management::get_statistics_report(&state.db)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))))
}

/// Detect which tables have stale statistics
#[utoipa::path(
    get,
    path = "/v1/admin/statistics/stale",
    tag = "admin",
    responses(
        (status = 200, description = "Stale statistics detection results", body = Vec<StalenessDetection>),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Failed to detect stale statistics", body = ErrorResponse),
    )
)]
pub async fn detect_stale_statistics(
    State(state): State<AppState>,
) -> Result<Json<Vec<crate::models::StalenessDetection>>, (StatusCode, Json<Value>)> {
    crate::statistics_management::detect_stale_statistics(&state.db)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))))
}

/// Refresh statistics for all tables or a specific table
#[utoipa::path(
    post,
    path = "/v1/admin/statistics/refresh",
    tag = "admin",
    params(
        ("table_name" = Option<String>, Query, description = "Optional table name to refresh only one table")
    ),
    responses(
        (status = 202, description = "Statistics refresh job started"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Failed to refresh statistics", body = ErrorResponse),
    )
)]
pub async fn refresh_statistics(
    State(state): State<AppState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    let table_name = params.get("table_name").map(|s| s.as_str());

    match crate::statistics_management::refresh_table_statistics(&state.db, table_name).await {
        Ok(results) => {
            let summary = if let Some(table) = table_name {
                format!("Refreshed statistics for table: {}", table)
            } else {
                format!("Refreshed statistics for {} tables", results.len())
            };

            Ok((
                StatusCode::ACCEPTED,
                Json(json!({
                    "message": summary,
                    "results_count": results.len(),
                    "timestamp": chrono::Utc::now()
                })),
            ))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        )),
    }
}

/// Get recent statistics analysis jobs
#[utoipa::path(
    get,
    path = "/v1/admin/statistics/jobs",
    tag = "admin",
    params(
        ("limit" = Option<i64>, Query, description = "Maximum number of jobs to return (default 50)")
    ),
    responses(
        (status = 200, description = "Recent analysis jobs", body = Vec<StatisticsAnalysisJobInfo>),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Failed to retrieve jobs", body = ErrorResponse),
    )
)]
pub async fn get_analysis_jobs(
    State(state): State<AppState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Vec<crate::models::StatisticsAnalysisJobInfo>>, (StatusCode, Json<Value>)> {
    let limit = params
        .get("limit")
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(50);

    crate::statistics_management::get_recent_analysis_jobs(&state.db, limit)
        .await
        .map(Json)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))))
}

/// #694: Query and return index fragmentation information.
///
/// `GET /v1/admin/indexes/fragmentation`
///
/// Returns a list of all user indexes in the public schema with their
/// estimated bloat ratio, dead/live tuple counts, size, and last vacuum
/// timestamps.  Results are sorted by index size descending.
#[utoipa::path(
    get,
    path = "/v1/admin/indexes/fragmentation",
    tag = "admin",
    responses(
        (status = 200, description = "Index fragmentation report"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "Internal server error", body = ErrorResponse),
    )
)]
pub async fn get_index_fragmentation(
    State(state): State<AppState>,
) -> Result<Json<Vec<crate::index_monitor::IndexFragmentationInfo>>, (StatusCode, Json<Value>)> {
    crate::index_monitor::query_index_fragmentation(&state.pool)
        .await
        .map(Json)
        .map_err(|e| {
            tracing::error!(error = %e, "Failed to query index fragmentation");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({
                    "error": format!("Failed to query index fragmentation: {e}"),
                    "code": "INTERNAL_ERROR"
                })),
            )
        })
}

/// #694: Trigger a single REINDEX INDEX CONCURRENTLY operation.
///
/// `POST /v1/admin/indexes/{index_name}/reindex`
///
/// Runs `REINDEX INDEX CONCURRENTLY` on the named index. Returns 202 on
/// success.  The index must be a valid user index in the public schema.
#[utoipa::path(
    post,
    path = "/v1/admin/indexes/{index_name}/reindex",
    tag = "admin",
    params(
        ("index_name" = String, Path, description = "Name of the index to rebuild"),
    ),
    responses(
        (status = 202, description = "REINDEX scheduled successfully"),
        (status = 400, description = "Invalid index name", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 500, description = "REINDEX failed", body = ErrorResponse),
    )
)]
pub async fn reindex_index(
    State(state): State<AppState>,
    Path(index_name): Path<String>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    // Basic validation: only allow alphanumeric + underscore index names
    if index_name.is_empty()
        || !index_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "invalid index name",
                "code": "VALIDATION_ERROR"
            })),
        ));
    }

    // Verify the index exists
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = $1 AND relkind = 'i')",
    )
    .bind(&index_name)
    .fetch_one(&state.pool)
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": format!("Failed to verify index existence: {e}"),
                "code": "INTERNAL_ERROR"
            })),
        )
    })?;

    if !exists {
        return Err((
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": format!("index '{index_name}' not found"),
                "code": "NOT_FOUND"
            })),
        ));
    }

    tracing::info!(index = %index_name, "Admin-triggered REINDEX INDEX CONCURRENTLY");

    let sql = format!("REINDEX INDEX CONCURRENTLY {index_name}");
    sqlx::query(&sql).execute(&state.pool).await.map_err(|e| {
        tracing::error!(index = %index_name, error = %e, "REINDEX failed");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": format!("REINDEX failed: {e}"),
                "code": "REINDEX_FAILED"
            })),
        )
    })?;

    tracing::info!(index = %index_name, "REINDEX INDEX CONCURRENTLY completed");

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "status": "completed",
            "index": index_name,
            "message": "REINDEX INDEX CONCURRENTLY completed successfully"
        })),
    ))
}

/// Request body for `POST /v1/admin/encryption/rotate` (Issue #1270).
#[derive(Debug, serde::Deserialize)]
pub struct RotateEncryptionKeyRequest {
    /// The new AES-GCM key (base64-encoded 32-byte key).
    pub new_key: String,
}

/// Rotate the AES-GCM credential-encryption key without downtime (Issue #1270).
///
/// `POST /v1/admin/encryption/rotate`
///
/// Accepts `{ "new_key": "<base64 32-byte key>" }`, then starts a batched
/// background job that decrypts every stored credential with the current key
/// and re-encrypts it with `new_key`. The job commits in batches of 100 rows
/// and can be resumed from where it stopped if interrupted.
///
/// This endpoint is gated behind `ADMIN_API_KEY` by the admin auth middleware.
#[utoipa::path(
    post,
    path = "/v1/admin/encryption/rotate",
    tag = "admin",
    request_body(content = Value, description = "{\"new_key\": \"<base64 32-byte key>\"}", content_type = "application/json"),
    responses(
        (status = 202, description = "Key rotation job started"),
        (status = 400, description = "Invalid or missing new_key", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
        (status = 409, description = "A rotation job is already running", body = ErrorResponse),
    )
)]
pub async fn rotate_encryption_key(
    State(state): State<AppState>,
    Json(body): Json<RotateEncryptionKeyRequest>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    // Validate the new key: must decode to exactly 32 bytes.
    let new_key_bytes = STANDARD
        .decode(body.new_key.trim())
        .map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "new_key must be valid base64" })),
            )
        })?;
    if new_key_bytes.len() != 32 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "new_key must decode to exactly 32 bytes" })),
        ));
    }
    let mut new_key = [0u8; 32];
    new_key.copy_from_slice(&new_key_bytes);

    // The current key is required to decrypt existing credentials.
    let old_key = state.encryption_key.ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "no current encryption key configured (ENCRYPTION_KEY)"
            })),
        )
    })?;

    // Start the batched rotation job (100 rows per transaction).
    let started = crate::reencrypt::start_rotation_job(
        state.pool.clone(),
        new_key,
        old_key,
        100,
        state.reencrypt_state.clone(),
    );

    if !started {
        return Err((
            StatusCode::CONFLICT,
            Json(json!({ "error": "a key rotation job is already running" })),
        ));
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "status": "started",
            "batch_size": 100,
            "message": "key rotation started; poll /v1/admin/encryption/rotate/status for progress"
        })),
    ))
}

/// Report progress of the credential key-rotation job (Issue #1270).
///
/// `GET /v1/admin/encryption/rotate/status`
#[utoipa::path(
    get,
    path = "/v1/admin/encryption/rotate/status",
    tag = "admin",
    responses(
        (status = 200, description = "Rotation job status"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_encryption_rotation_status(
    State(state): State<AppState>,
) -> Json<Value> {
    let (completed, total, running) = state.reencrypt_state.progress();
    Json(json!({
        "running": running,
        "completed": completed,
        "total": total,
        "progress": if total > 0 { completed as f64 / total as f64 } else { 0.0 },
    }))
}

/// Start background re-encryption jobs after a key rotation.
///
/// - Events: migrates `event_data` from `ENCRYPTION_KEY_OLD` to `ENCRYPTION_KEY`
///   (requires the `encryption` feature).
/// - Integration credentials (Issue #1162): re-encrypts every stored token,
///   webhook URL and routing key from `INTEGRATION_ENCRYPTION_KEY_OLD` to
///   `INTEGRATION_ENCRYPTION_KEY`, encrypting any remaining plaintext rows.
#[utoipa::path(
    post,
    path = "/v1/admin/reencrypt",
    tag = "admin",
    responses(
        (status = 202, description = "Re-encryption job(s) started"),
        (status = 400, description = "No old key configured for events or integration credentials", body = ErrorResponse),
        (status = 409, description = "Re-encryption job already running", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn start_reencrypt(
    State(state): State<AppState>,
) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
    let batch_size = 1000;
    let mut jobs: Vec<&str> = Vec::new();

    if crate::integration_secrets::rotation_configured() {
        if !crate::integration_secrets::start_reencrypt_job(state.pool.clone(), batch_size as i64) {
            return Err((
                StatusCode::CONFLICT,
                Json(json!({ "error": "integration credential re-encryption job already running" })),
            ));
        }
        jobs.push("integration_credentials");
    }

    #[cfg(feature = "encryption")]
    {
        if let (Some(new_key), Some(old_key)) = (state.encryption_key, state.encryption_key_old) {
            // Create or get the reencrypt state from app state
            // For now, we'll create a new one per request (in production, store in AppState)
            let reencrypt_state = crate::reencrypt::ReencryptState::new();

            if reencrypt_state.is_running() {
                return Err((
                    StatusCode::CONFLICT,
                    Json(json!({ "error": "re-encryption job already running" })),
                ));
            }

            crate::reencrypt::start_reencrypt_job(
                state.pool.clone(),
                new_key,
                old_key,
                batch_size,
                reencrypt_state,
            );
            jobs.push("events");
        }
    }

    if jobs.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "nothing to re-encrypt: configure ENCRYPTION_KEY and ENCRYPTION_KEY_OLD \
                          (events, requires the encryption feature) and/or INTEGRATION_ENCRYPTION_KEY \
                          and INTEGRATION_ENCRYPTION_KEY_OLD (integration credentials)"
            })),
        ));
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "message": "re-encryption job started",
            "jobs": jobs,
            "batch_size": batch_size
        })),
    ))
}

/// Replay events for a specific ledger range.
///
/// The requested range is validated against the indexed window:
/// - **400** if the range is entirely outside the indexed window (no overlap).
/// - **202** with a `warning` field if the range is only partially indexed.
#[utoipa::path(
    post,
    path = "/v1/admin/replay",
    tag = "admin",
    request_body(content = ReplayRequest, description = "Ledger range to replay", content_type = "application/json"),
    responses(
        (status = 202, description = "Replay job accepted and queued. A `warning` field is included when the requested range is only partially covered by the indexed window."),
        (status = 400, description = "Invalid request parameters, or the requested range is entirely outside the indexed window"),
        (status = 401, description = "Unauthorized - API key required"),
        (status = 403, description = "Forbidden - not the active indexer"),
    )
)]
/// Preview how a Lua transformation script would affect a set of events
/// without writing any changes to the database.
///
/// Applies the same CPU instruction limit, memory limit, and timeout as the
/// production transformer so operator can verify safety before deploying.
#[utoipa::path(
    post,
    path = "/v1/admin/lua/preview",
    tag = "admin",
    request_body = models::LuaPreviewRequest,
    params(
        ("X-Admin-API-Key" = String, Header, description = "Admin API key"),
    ),
    responses(
        (status = 200, description = "Preview results — original and transformed event data side-by-side",
            body = models::LuaPreviewResponse),
        (status = 400, description = "Invalid request — too many event_ids or empty script"),
        (status = 401, description = "Unauthorized"),
        (status = 404, description = "One or more event_ids not found"),
    )
)]
pub async fn lua_preview(
    State(state): State<AppState>,
    Json(req): Json<models::LuaPreviewRequest>,
) -> Result<Json<models::LuaPreviewResponse>, AppError> {
    const MAX_PREVIEW_EVENTS: usize = 20;

    if req.script.trim().is_empty() {
        return Err(AppError::Validation("script must not be empty".into()));
    }
    if req.event_ids.is_empty() {
        return Err(AppError::Validation("event_ids must not be empty".into()));
    }
    if req.event_ids.len() > MAX_PREVIEW_EVENTS {
        return Err(AppError::Validation(format!(
            "event_ids must contain at most {MAX_PREVIEW_EVENTS} entries"
        )));
    }

    // Fetch the requested events from the DB (read-only)
    let ids: Vec<uuid::Uuid> = req.event_ids.clone();
    let rows = sqlx::query_as::<_, crate::models::Event>(
        "SELECT * FROM events WHERE id = ANY($1) LIMIT 20",
    )
    .bind(&ids)
    .fetch_all(&state.read_pool)
    .await?;

    if rows.is_empty() {
        return Err(AppError::NotFound);
    }

    // Map Event → SorobanEvent for the transformer
    let events: Vec<crate::models::SorobanEvent> = rows
        .into_iter()
        .map(|r| crate::models::SorobanEvent {
            contract_id: r.contract_id,
            event_type: format!("{:?}", r.event_type).to_lowercase(),
            tx_hash: r.tx_hash,
            ledger: r.ledger as u64,
            ledger_closed_at: r.timestamp.to_rfc3339(),
            ledger_hash: r.ledger_hash,
            in_successful_call: r.in_successful_call,
            value: r.event_data.clone(),
            topic: r.event_data
                .get("topic")
                .and_then(|t| t.as_array())
                .cloned(),
        })
        .collect();

    let timeout_ms = state.config.event_transform_timeout_ms;

    let mut results =
        crate::lua_transform::LuaTransformer::preview_events(req.script, events, timeout_ms).await;

    // Re-attach the caller-supplied UUIDs so the response matches the request
    for (item, id) in results.iter_mut().zip(req.event_ids.iter()) {
        item.event_id = *id;
    }

    Ok(Json(models::LuaPreviewResponse { results }))
}

/// Replay already-indexed events through a Lua transformation script (Issue #700).
///
/// Fetches events matching the ledger and/or timestamp window (and optional
/// `contract_id` filter), runs each one through `transformation_script`, and
/// reports per-event results. In `dry_run` mode nothing is redelivered — the
/// endpoint only reports what the script *would* do. Otherwise, transformed
/// events (script returned a table, not `nil`) are broadcast on the same
/// channel newly-indexed events use, so they flow through the normal
/// downstream pipeline (webhooks, SSE, email, etc.) exactly like a live event.
#[utoipa::path(
    post,
    path = "/v1/replay/with-transform",
    tag = "admin",
    request_body = models::ReplayWithTransformRequest,
    responses(
        (status = 200, description = "Replay completed or previewed", body = models::ReplayWithTransformResponse),
        (status = 400, description = "Invalid request or transformation script"),
    )
)]
pub async fn replay_with_transform(
    State(state): State<AppState>,
    Json(request): Json<models::ReplayWithTransformRequest>,
) -> Result<Json<models::ReplayWithTransformResponse>, AppError> {
    if request.transformation_script.trim().is_empty() {
        return Err(AppError::Validation(
            "transformation_script must not be empty".to_string(),
        ));
    }
    if request.from_ledger.is_none() && request.from_timestamp.is_none() {
        return Err(AppError::Validation(
            "either from_ledger or from_timestamp is required".to_string(),
        ));
    }
    if let (Some(from), Some(to)) = (request.from_ledger, request.to_ledger) {
        if from > to {
            return Err(AppError::Validation(
                "from_ledger must be <= to_ledger".to_string(),
            ));
        }
    }
    if let (Some(from), Some(to)) = (request.from_timestamp, request.to_timestamp) {
        if from > to {
            return Err(AppError::Validation(
                "from_timestamp must be <= to_timestamp".to_string(),
            ));
        }
    }

    let wrapped_script =
        crate::lua_transform::LuaTransformer::wrap_script_body(&request.transformation_script);
    crate::lua_transform::LuaTransformer::validate_syntax(&wrapped_script)
        .map_err(|e| AppError::Validation(format!("invalid transformation script: {e}")))?;

    let limit = request.limit.unwrap_or(100).clamp(1, 1000);

    let mut query = QueryBuilder::<sqlx::Postgres>::new(
        "SELECT id, contract_id, event_type, tx_hash, ledger, timestamp, event_data \
         FROM events WHERE ",
    );
    let mut needs_and = false;
    if let Some(from_ledger) = request.from_ledger {
        query.push("ledger >= ");
        query.push_bind(from_ledger);
        needs_and = true;
    }
    if let Some(to_ledger) = request.to_ledger {
        if needs_and {
            query.push(" AND ");
        }
        query.push("ledger <= ");
        query.push_bind(to_ledger);
        needs_and = true;
    }
    if let Some(from_timestamp) = request.from_timestamp {
        if needs_and {
            query.push(" AND ");
        }
        query.push("timestamp >= ");
        query.push_bind(from_timestamp);
        needs_and = true;
    }
    if let Some(to_timestamp) = request.to_timestamp {
        if needs_and {
            query.push(" AND ");
        }
        query.push("timestamp <= ");
        query.push_bind(to_timestamp);
        needs_and = true;
    }
    if let Some(ref contract_id) = request.contract_id {
        if needs_and {
            query.push(" AND ");
        }
        query.push("contract_id = ");
        query.push_bind(contract_id);
    }
    query.push(" ORDER BY ledger ASC LIMIT ");
    query.push_bind(limit);

    let rows = query.build().fetch_all(&state.pool).await?;

    let ids: Vec<uuid::Uuid> = rows
        .iter()
        .map(|r| r.try_get::<uuid::Uuid, _>("id"))
        .collect::<Result<_, _>>()?;
    let events: Vec<crate::models::SorobanEvent> = rows
        .iter()
        .map(|r| -> Result<_, sqlx::Error> {
            let timestamp: DateTime<Utc> = r.try_get("timestamp")?;
            Ok(crate::models::SorobanEvent {
                id: None,
                contract_id: r.try_get("contract_id")?,
                event_type: r.try_get("event_type")?,
                tx_hash: r.try_get("tx_hash")?,
                ledger: r.try_get::<i64, _>("ledger")? as u64,
                ledger_closed_at: timestamp.to_rfc3339(),
                ledger_hash: None,
                in_successful_call: true,
                value: r.try_get("event_data")?,
                topic: None,
                tenant_id: None,
            })
        })
        .collect::<Result<_, _>>()?;

    let total_events = events.len() as i64;
    let timeout_ms = state.config.event_transform_timeout_ms;
    let mut preview =
        crate::lua_transform::LuaTransformer::preview_events(wrapped_script, events, timeout_ms)
            .await;
    for (item, id) in preview.iter_mut().zip(ids.iter()) {
        item.event_id = *id;
    }

    let transformed_events = preview.iter().filter(|i| i.transformed.is_some()).count() as i64;
    let error_events = preview.iter().filter(|i| i.error.is_some()).count() as i64;
    let skipped_events = total_events - transformed_events - error_events;

    if !request.dry_run {
        for item in preview.iter() {
            if let Some(ref transformed) = item.transformed {
                if let Ok(event) =
                    serde_json::from_value::<crate::models::SorobanEvent>(transformed.clone())
                {
                    let _ = state.event_tx.send(event);
                }
            }
        }
    }

    Ok(Json(models::ReplayWithTransformResponse {
        replay_id: uuid::Uuid::new_v4(),
        status: if request.dry_run {
            "dry_run".to_string()
        } else {
            "completed".to_string()
        },
        dry_run: request.dry_run,
        total_events,
        transformed_events,
        skipped_events,
        error_events,
        preview,
    }))
}

/// Execute the replay job using the same fetch_and_store_events logic
pub(super) async fn execute_replay_job(
    pool: sqlx::PgPool,
    rpc_url: &str,
    from_ledger: u64,
    to_ledger: u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing::info!(
        from_ledger = from_ledger,
        to_ledger = to_ledger,
        "Starting replay job"
    );

    // Create RPC client
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .timeout(Duration::from_secs(60))
        .build()?;

    let mut current_ledger = from_ledger;

    while current_ledger <= to_ledger {
        // Fetch events for current ledger range
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getEvents",
            "params": {
                "filters": [],
                "pagination": {"limit": 100},
                "startLedger": current_ledger
            }
        });

        let response = client.post(rpc_url).json(&body).send().await?;

        if !response.status().is_success() {
            return Err(format!("RPC request failed: {}", response.status()).into());
        }

        let rpc_response: crate::models::RpcResponse<crate::models::GetEventsResult> =
            response.json().await?;

        let result = match rpc_response.result {
            Some(r) => r,
            None => {
                if let Some(err) = rpc_response.error {
                    return Err(format!("RPC error: {}", err.message).into());
                } else {
                    return Err("RPC returned no result".into());
                }
            }
        };

        // Store events with ON CONFLICT DO NOTHING for idempotency
        for event in result.events {
            if let Err(e) = store_event_with_idempotency(&pool, &event).await {
                tracing::warn!(error = %e, "Failed to store event during replay");
            }
        }

        // Move to next ledger or break if we've reached the end
        if result.latest_ledger >= current_ledger {
            current_ledger = result.latest_ledger + 1;
        } else {
            break;
        }

        // Add small delay to avoid overwhelming the RPC
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tracing::info!(
        from_ledger = from_ledger,
        to_ledger = to_ledger,
        "Replay job completed"
    );
    Ok(())
}

// ── Archive ──────────────────────────────────────────────────────────────────

/// `GET /v1/events/archive` — list available archive files in S3.
///
/// Only available when the `archive` feature is enabled and `ARCHIVE_S3_BUCKET`
/// is configured. Returns 501 otherwise.
#[utoipa::path(
    get,
    path = "/v1/events/archive",
    tag = "events",
    responses(
        (status = 200, description = "List of archive files"),
        (status = 501, description = "Archive feature not enabled"),
    )
)]
pub async fn list_archive(State(state): State<AppState>) -> Result<Json<Value>, AppError> {
    #[cfg(feature = "archive")]
    {
        let (bucket, prefix) = match (
            &state.config.archive_s3_bucket,
            &state.config.archive_s3_prefix,
        ) {
            (Some(b), p) => (b.clone(), p.clone()),
            (None, _) => {
                return Err(AppError::Validation(
                    "ARCHIVE_S3_BUCKET is not configured".to_string(),
                ))
            }
        };
        let aws_cfg = aws_config::load_from_env().await;
        let s3 = aws_sdk_s3::Client::new(&aws_cfg);
        let files = crate::archiver::list_archive_files(&s3, &bucket, &prefix)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?;
        return Ok(Json(json!({ "data": files, "total": files.len() })));
    }
    #[cfg(not(feature = "archive"))]
    {
        let _ = state; // suppress unused warning
        Err(AppError::Internal(
            "archive feature not enabled".to_string(),
        ))
    }
}


/// Get status of a masking job
#[utoipa::path(
    get,
    path = "/v1/admin/mask-events/{job_id}",
    tag = "admin",
    params(
        ("job_id" = String, Path, description = "Job ID")
    ),
    responses(
        (status = 200, description = "Job status", body = models::MaskJobStatus),
        (status = 404, description = "Job not found"),
        (status = 401, description = "Unauthorized"),
    ),
    security(
        ("api_key" = [])
    )
)]
pub async fn get_mask_job_status(
    Path(job_id): Path<String>,
) -> Result<Json<models::MaskJobStatus>, AppError> {
    // For now, return a simple response. In production, this would query a job tracking table.
    Ok(Json(models::MaskJobStatus {
        job_id,
        status: "completed".to_string(),
        processed: 0,
        total: 0,
        error: None,
    }))
}

/// List all feature flags and their current state.
#[utoipa::path(
    get,
    path = "/v1/admin/feature-flags",
    tag = "admin",
    responses(
        (status = 200, description = "Feature flags list"),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn list_feature_flags(State(state): State<AppState>) -> Result<Json<Value>, AppError> {
    let rows: Vec<(uuid::Uuid, String, bool, bool, f64, Option<String>)> = sqlx::query_as(
        "SELECT id, name, enabled, auto_rollback, rollback_threshold, description
         FROM feature_flags ORDER BY name",
    )
    .fetch_all(&state.pool)
    .await?;

    let flags: Vec<Value> = rows
        .into_iter()
        .map(|(id, name, enabled, auto_rollback, threshold, description)| {
            json!({
                "id": id,
                "name": name,
                "enabled": enabled,
                "auto_rollback": auto_rollback,
                "rollback_threshold": threshold,
                "description": description,
            })
        })
        .collect();

    let count = flags.len();
    Ok(Json(json!({ "flags": flags, "count": count })))
}

/// Query parameters for the feature-flag audit trail endpoint (Issue #1760).
#[derive(Debug, Default, serde::Deserialize)]
pub struct FeatureFlagAuditQueryParams {
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub to: Option<String>,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Return the feature flag audit trail with bounded retention and keyset pagination.
#[utoipa::path(
    get,
    path = "/v1/admin/feature-flags/audit",
    tag = "admin",
    params(
        ("from"   = Option<String>, Query, description = "ISO-8601 start datetime (bounded by retention window)"),
        ("to"     = Option<String>, Query, description = "ISO-8601 end datetime (inclusive)"),
        ("limit"  = Option<i64>,    Query, description = "Max entries to return (default 100)"),
        ("cursor" = Option<String>, Query, description = "Opaque keyset cursor from next_cursor"),
    ),
    responses(
        (status = 200, description = "Audit trail"),
        (status = 400, description = "Invalid query parameters", body = ErrorResponse),
        (status = 401, description = "Unauthorized", body = ErrorResponse),
    )
)]
pub async fn get_feature_flag_audit(
    State(state): State<AppState>,
    Query(params): Query<FeatureFlagAuditQueryParams>,
) -> Result<Json<Value>, AppError> {
    let cursor_key: Option<(DateTime<Utc>, Uuid)> = params
        .cursor
        .as_deref()
        .map(decode_created_at_cursor)
        .transpose()?;

    let from_dt: Option<DateTime<Utc>> = params
        .from
        .as_deref()
        .map(|s| {
            s.parse::<DateTime<Utc>>()
                .map_err(|_| AppError::Validation(format!("invalid 'from' datetime: {s}")))
        })
        .transpose()?;

    let to_dt: Option<DateTime<Utc>> = params
        .to
        .as_deref()
        .map(|s| {
            s.parse::<DateTime<Utc>>()
                .map_err(|_| AppError::Validation(format!("invalid 'to' datetime: {s}")))
        })
        .transpose()?;

    let bounds_cfg = crate::audit_logging::AuditQueryBoundsConfig::from_config(&state.config);
    let bounds = crate::audit_logging::resolve_audit_query_bounds(
        Utc::now(),
        from_dt,
        to_dt,
        params.limit,
        None,
        cursor_key.is_some(),
        &bounds_cfg,
    )?;

    let mut conditions: Vec<String> = vec!["a.created_at >= $1".to_string()];
    let mut idx: i32 = 2;
    if bounds.to.is_some() {
        conditions.push(format!("a.created_at <= ${idx}"));
        idx += 1;
    }
    if cursor_key.is_some() {
        conditions.push(format!("(a.created_at, a.id) < (${idx}, ${})", idx + 1));
        idx += 2;
    }

    let sql = format!(
        "SELECT a.id, f.name, a.action, a.reason, a.triggered_by, a.created_at \
         FROM feature_flag_audit a \
         JOIN feature_flags f ON f.id = a.flag_id \
         WHERE {} \
         ORDER BY a.created_at DESC, a.id DESC \
         LIMIT ${idx}",
        conditions.join(" AND ")
    );

    let mut q = sqlx::query_as::<
        _,
        (
            uuid::Uuid,
            String,
            String,
            Option<String>,
            String,
            chrono::DateTime<chrono::Utc>,
        ),
    >(&sql)
    .bind(bounds.effective_from);
    if let Some(t) = bounds.to {
        q = q.bind(t);
    }
    if let Some((created_at, id)) = cursor_key {
        q = q.bind(created_at).bind(id);
    }
    q = q.bind(bounds.limit + 1);

    let mut rows = q.fetch_all(&state.pool).await?;
    let has_more = rows.len() as i64 > bounds.limit;
    if has_more {
        rows.truncate(bounds.limit as usize);
    }

    let next_cursor = if has_more {
        rows.last()
            .map(|(id, _, _, _, _, created_at)| encode_created_at_cursor(*created_at, *id))
    } else {
        None
    };

    let entries: Vec<Value> = rows
        .into_iter()
        .map(|(id, flag_name, action, reason, triggered_by, created_at)| {
            json!({
                "id": id,
                "flag_name": flag_name,
                "action": action,
                "reason": reason,
                "triggered_by": triggered_by,
                "created_at": created_at,
            })
        })
        .collect();

    let count = entries.len();
    Ok(Json(json!({
        "entries":           entries,
        "count":             count,
        "limit":             bounds.limit,
        "has_more":          has_more,
        "next_cursor":       next_cursor,
        "retention_days":    bounds.retention_days,
        "retention_cutoff":  bounds.retention_cutoff,
        "retention_clamped": bounds.retention_clamped,
    })))
}

/// Trigger a background migration that gzip-compresses all uncompressed events.
///
/// `POST /v1/admin/compression-migrate`
#[utoipa::path(
    post,
    path = "/v1/admin/compression-migrate",
    tag = "admin",
    responses(
        (status = 202, description = "Migration started"),
        (status = 400, description = "Compression is disabled"),
    )
)]
pub async fn start_compression_migration(
    State(state): State<AppState>,
) -> impl IntoResponse {
    if !state.config.event_compression_enabled {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "EVENT_COMPRESSION_ENABLED is false" })),
        );
    }
    let pool = state.pool.clone();
    let batch = state.config.event_compression_migration_batch_size;
    tokio::spawn(async move {
        match crate::event_compression::migrate_existing_events(&pool, batch).await {
            Ok(n) => tracing::info!(migrated = n, "compression migration complete"),
            Err(e) => tracing::error!(error = %e, "compression migration failed"),
        }
    });
    (StatusCode::ACCEPTED, Json(json!({ "status": "started" })))
}

// ============================================================================
// Issue #623: Archive query and restore
// ============================================================================

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ArchiveQueryParams {
    /// Start date (YYYY-MM-DD).
    pub from_date: Option<String>,
    /// End date (YYYY-MM-DD).
    pub to_date: Option<String>,
    /// Filter by contract_id.
    pub contract_id: Option<String>,
    /// Maximum number of archive files to return (default 100, max 1000).
    pub limit: Option<usize>,
}

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct RestoreFromArchiveRequest {
    /// S3 key of the archive file to restore.
    pub key: String,
    /// When true, restored events replace existing rows with the same id (upsert).
    #[serde(default)]
    pub upsert: bool,
    /// Optional caller-supplied idempotency key. When omitted, a deterministic
    /// key is derived from `(tenant_id, key, upsert)` so duplicate restore
    /// calls are safely idempotent (issue #1757).
    #[serde(default)]
    pub idempotency_key: Option<String>,
    /// When true, parses and validates the archive without writing to the database.
    #[serde(default)]
    pub dry_run: bool,
    /// Optional tenant scope for tenant-isolated restore reporting.
    #[serde(default)]
    pub tenant_id: Option<String>,
}

/// Lifecycle status of an archive restore operation (issue #1757).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveRestoreStatus {
    InProgress,
    Completed,
    CompletedWithErrors,
    DryRun,
    Failed,
}

impl ArchiveRestoreStatus {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::Completed => "completed",
            Self::CompletedWithErrors => "completed_with_errors",
            Self::DryRun => "dry_run",
            Self::Failed => "failed",
        }
    }
}

/// Structured, reportable summary of an archive restore operation (issue #1757).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
pub struct ArchiveRestoreReport {
    /// Unique identifier for this restore execution.
    pub restore_id: String,
    /// Idempotency key associated with this restore.
    pub idempotency_key: String,
    /// S3 key restored.
    pub key: String,
    /// Whether upsert mode was requested.
    pub upsert: bool,
    /// Whether the operation ran in dry-run mode.
    pub dry_run: bool,
    /// True when this response was served from an idempotent replay of a prior run.
    pub idempotent_replay: bool,
    /// Final or current lifecycle status.
    pub status: ArchiveRestoreStatus,
    /// Backwards-compatible total of events written (`inserted + updated`).
    pub restored: usize,
    /// Number of new rows inserted.
    pub inserted: usize,
    /// Number of existing rows updated (when `upsert = true`).
    pub updated: usize,
    /// Number of existing rows skipped due to `ON CONFLICT DO NOTHING`.
    pub skipped: usize,
    /// Number of malformed lines or DB write errors encountered.
    pub errors: usize,
    /// Total non-empty lines inspected in the archive.
    pub total_lines: usize,
    /// Hex-encoded SHA-256 checksum of the archive payload (when downloaded).
    pub archive_sha256: String,
    /// Timestamp when the restore began.
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// Timestamp when the restore completed.
    pub completed_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Elapsed wall-clock duration in milliseconds.
    pub duration_ms: u64,
    /// Optional tenant scope that owns this report.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    /// Sanitized failure message if the operation failed before completion.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

/// Outcome of attempting to start an idempotent archive restore.
#[derive(Debug)]
pub enum RestoreBeginOutcome {
    /// No prior completed/in-progress run exists; caller should execute with this `restore_id`.
    Proceed(String),
    /// A prior completed run matches this idempotency key; caller should return this report.
    Replay(ArchiveRestoreReport),
    /// A matching restore is currently in progress.
    InProgress(String),
}

/// Bounded, thread-safe in-memory tracker for idempotent and reportable archive
/// restore operations (issue #1757).
pub struct ArchiveRestoreTracker {
    max_history: usize,
    inner: std::sync::Mutex<ArchiveRestoreTrackerState>,
}

#[derive(Default)]
struct ArchiveRestoreTrackerState {
    /// Insertion-ordered restore IDs for bounded FIFO eviction.
    order: std::collections::VecDeque<String>,
    /// Map from `restore_id` -> report.
    by_id: std::collections::HashMap<String, ArchiveRestoreReport>,
    /// Map from `(tenant_id, idempotency_key)` -> `restore_id`.
    by_idempotency: std::collections::HashMap<(Option<String>, String), String>,
}

impl ArchiveRestoreTracker {
    /// Create a new tracker retaining at most `max_history` restore reports.
    #[must_use]
    pub fn new(max_history: usize) -> Self {
        Self {
            max_history: max_history.clamp(1, 10_000),
            inner: std::sync::Mutex::new(ArchiveRestoreTrackerState::default()),
        }
    }

    /// Begin a restore operation or replay an existing completed one for the
    /// same `(tenant_id, idempotency_key)`.
    pub fn begin_or_replay(
        &self,
        idempotency_key: &str,
        key: &str,
        upsert: bool,
        dry_run: bool,
        tenant_id: Option<String>,
    ) -> RestoreBeginOutcome {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lookup_key = (tenant_id.clone(), idempotency_key.to_string());

        if let Some(existing_id) = state.by_idempotency.get(&lookup_key).cloned() {
            if let Some(existing) = state.by_id.get(&existing_id) {
                match existing.status {
                    ArchiveRestoreStatus::InProgress => {
                        return RestoreBeginOutcome::InProgress(existing_id);
                    }
                    ArchiveRestoreStatus::Completed
                    | ArchiveRestoreStatus::CompletedWithErrors
                    | ArchiveRestoreStatus::DryRun => {
                        let mut replayed = existing.clone();
                        replayed.idempotent_replay = true;
                        return RestoreBeginOutcome::Replay(replayed);
                    }
                    ArchiveRestoreStatus::Failed => {
                        // Allow retrying a previously failed restore with the same key.
                    }
                }
            }
        }

        let restore_id = uuid::Uuid::new_v4().to_string();
        let report = ArchiveRestoreReport {
            restore_id: restore_id.clone(),
            idempotency_key: idempotency_key.to_string(),
            key: key.to_string(),
            upsert,
            dry_run,
            idempotent_replay: false,
            status: ArchiveRestoreStatus::InProgress,
            restored: 0,
            inserted: 0,
            updated: 0,
            skipped: 0,
            errors: 0,
            total_lines: 0,
            archive_sha256: String::new(),
            started_at: chrono::Utc::now(),
            completed_at: None,
            duration_ms: 0,
            tenant_id: tenant_id.clone(),
            failure_reason: None,
        };

        state.order.push_back(restore_id.clone());
        state.by_id.insert(restore_id.clone(), report);
        state.by_idempotency.insert(lookup_key, restore_id.clone());
        self.evict_if_needed(&mut state);

        RestoreBeginOutcome::Proceed(restore_id)
    }

    /// Record the final report for an in-progress restore operation.
    pub fn complete(&self, report: ArchiveRestoreReport) {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lookup_key = (report.tenant_id.clone(), report.idempotency_key.clone());
        let id = report.restore_id.clone();
        if !state.by_id.contains_key(&id) {
            state.order.push_back(id.clone());
        }
        state.by_id.insert(id.clone(), report);
        state.by_idempotency.insert(lookup_key, id);
        self.evict_if_needed(&mut state);
    }

    /// Fetch a single restore report by `restore_id`, enforcing tenant isolation.
    #[must_use]
    pub fn get_report(
        &self,
        restore_id: &str,
        tenant_id: Option<&str>,
    ) -> Option<ArchiveRestoreReport> {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let report = state.by_id.get(restore_id)?;
        if let Some(req_tenant) = tenant_id {
            if report.tenant_id.as_deref() != Some(req_tenant) {
                return None;
            }
        }
        Some(report.clone())
    }

    /// List recent restore reports (newest first), optionally scoped to `tenant_id`.
    #[must_use]
    pub fn list_reports(
        &self,
        limit: usize,
        tenant_id: Option<&str>,
    ) -> Vec<ArchiveRestoreReport> {
        let state = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let bounded = limit.clamp(1, 500);
        state
            .order
            .iter()
            .rev()
            .filter_map(|id| state.by_id.get(id))
            .filter(|r| match tenant_id {
                Some(t) => r.tenant_id.as_deref() == Some(t),
                None => true,
            })
            .take(bounded)
            .cloned()
            .collect()
    }

    fn evict_if_needed(&self, state: &mut ArchiveRestoreTrackerState) {
        while state.order.len() > self.max_history {
            if let Some(oldest_id) = state.order.pop_front() {
                if let Some(removed) = state.by_id.remove(&oldest_id) {
                    let k = (removed.tenant_id, removed.idempotency_key);
                    if state.by_idempotency.get(&k).map(String::as_str) == Some(oldest_id.as_str())
                    {
                        state.by_idempotency.remove(&k);
                    }
                }
            }
        }
    }
}

static ARCHIVE_RESTORE_TRACKER: std::sync::OnceLock<ArchiveRestoreTracker> =
    std::sync::OnceLock::new();

/// Process-wide archive restore tracker.
pub fn global_archive_restore_tracker() -> &'static ArchiveRestoreTracker {
    ARCHIVE_RESTORE_TRACKER.get_or_init(|| ArchiveRestoreTracker::new(500))
}

/// Validate an untrusted S3 archive key against path traversal, control
/// characters, excessive length, and configured archive prefix (issue #1757).
pub fn validate_archive_key(key: &str, allowed_prefix: &str) -> Result<(), AppError> {
    let trimmed = key.trim();
    if trimmed.is_empty() {
        return Err(AppError::Validation("key must not be empty".to_string()));
    }
    if trimmed.len() > 1024 {
        return Err(AppError::Validation(
            "key exceeds maximum length of 1024 characters".to_string(),
        ));
    }
    if trimmed.starts_with('/')
        || trimmed.contains("..")
        || trimmed.contains('\\')
        || trimmed.chars().any(|c| c.is_control())
    {
        return Err(AppError::Validation(
            "key contains invalid path characters or traversal sequence".to_string(),
        ));
    }
    let normalized_prefix = allowed_prefix.trim().trim_matches('/');
    if !normalized_prefix.is_empty()
        && !(trimmed == normalized_prefix || trimmed.starts_with(&format!("{normalized_prefix}/")))
    {
        return Err(AppError::Validation(
            "key is outside the configured archive prefix".to_string(),
        ));
    }
    Ok(())
}

/// Validate or deterministically derive an idempotency key for an archive restore.
pub fn resolve_archive_idempotency_key(
    provided: Option<&str>,
    tenant_id: Option<&str>,
    key: &str,
    upsert: bool,
    dry_run: bool,
) -> Result<String, AppError> {
    if let Some(raw) = provided {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.len() > 128 {
            return Err(AppError::Validation(
                "idempotency_key must be between 1 and 128 characters".to_string(),
            ));
        }
        if !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':' | '.'))
        {
            return Err(AppError::Validation(
                "idempotency_key contains disallowed characters".to_string(),
            ));
        }
        return Ok(trimmed.to_string());
    }
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(tenant_id.unwrap_or("default").as_bytes());
    hasher.update(b"|");
    hasher.update(key.as_bytes());
    hasher.update(b"|");
    hasher.update(if upsert { b"upsert" } else { b"insert" });
    hasher.update(b"|");
    hasher.update(if dry_run { b"dry" } else { b"live" });
    Ok(format!("auto-{:x}", hasher.finalize()))
}

#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ListArchiveRestoresParams {
    /// Maximum number of reports to return (default 50, max 500).
    pub limit: Option<usize>,
    /// Optional tenant scope filter.
    pub tenant_id: Option<String>,
}

/// `GET /v1/archive/restores` — list recent archive restore reports (issue #1757).
#[utoipa::path(
    get,
    path = "/v1/archive/restores",
    tag = "archive",
    params(
        ("limit" = Option<usize>, Query, description = "Max reports to return (default 50, max 500)"),
        ("tenant_id" = Option<String>, Query, description = "Filter reports by tenant_id"),
    ),
    responses(
        (status = 200, description = "Recent archive restore reports"),
    )
)]
pub async fn list_archive_restores(
    Query(params): Query<ListArchiveRestoresParams>,
) -> Result<Json<Value>, AppError> {
    let limit = params.limit.unwrap_or(50).clamp(1, 500);
    let reports = global_archive_restore_tracker().list_reports(limit, params.tenant_id.as_deref());
    Ok(Json(json!({
        "data": reports,
        "returned": reports.len(),
    })))
}

/// `GET /v1/archive/restores/{restore_id}` — fetch a single archive restore report (issue #1757).
#[utoipa::path(
    get,
    path = "/v1/archive/restores/{restore_id}",
    tag = "archive",
    params(
        ("restore_id" = String, Path, description = "Archive restore execution ID"),
        ("tenant_id" = Option<String>, Query, description = "Optional tenant scope for isolation"),
    ),
    responses(
        (status = 200, description = "Archive restore report", body = ArchiveRestoreReport),
        (status = 404, description = "Restore report not found"),
    )
)]
pub async fn get_archive_restore_report(
    axum::extract::Path(restore_id): axum::extract::Path<String>,
    Query(params): Query<ListArchiveRestoresParams>,
) -> Result<Json<ArchiveRestoreReport>, AppError> {
    let report = global_archive_restore_tracker()
        .get_report(&restore_id, params.tenant_id.as_deref())
        .ok_or_else(|| AppError::NotFound(format!("archive restore report '{restore_id}' not found")))?;
    Ok(Json(report))
}

/// `GET /v1/archive/query` — query archived event files in cold storage.
///
/// Lists archive files filtered by date range and contract. Supports
/// pagination via `limit`. Returns file keys that can be used with the
/// restore endpoint.
#[utoipa::path(
    get,
    path = "/v1/archive/query",
    tag = "archive",
    params(
        ("from_date" = Option<String>, Query, description = "Start date YYYY-MM-DD"),
        ("to_date" = Option<String>, Query, description = "End date YYYY-MM-DD"),
        ("contract_id" = Option<String>, Query, description = "Filter by contract ID"),
        ("limit" = Option<usize>, Query, description = "Max results (default 100, max 1000)"),
    ),
    responses(
        (status = 200, description = "Archive files matching the query"),
        (status = 501, description = "Archive feature not enabled"),
    )
)]
pub async fn query_archive(
    State(state): State<AppState>,
    Query(params): Query<ArchiveQueryParams>,
) -> Result<Json<Value>, AppError> {
    #[cfg(feature = "archive")]
    {
        let (bucket, prefix) = match &state.config.archive_s3_bucket {
            Some(b) => (b.clone(), state.config.archive_s3_prefix.clone()),
            None => {
                return Err(AppError::Validation(
                    "ARCHIVE_S3_BUCKET is not configured".to_string(),
                ))
            }
        };

        let aws_cfg = aws_config::load_from_env().await;
        let s3 = aws_sdk_s3::Client::new(&aws_cfg);

        let mut files = crate::archiver::list_archive_files(&s3, &bucket, &prefix)
            .await
            .map_err(|e| AppError::Internal(e.to_string()))?;

        // Filter by date range
        if let Some(ref from_date) = params.from_date {
            files.retain(|f| f.date.as_str() >= from_date.as_str());
        }
        if let Some(ref to_date) = params.to_date {
            files.retain(|f| f.date.as_str() <= to_date.as_str());
        }

        // Filter by contract_id encoded in the key path when possible
        if let Some(ref contract_id) = params.contract_id {
            files.retain(|f| f.key.contains(contract_id.as_str()));
        }

        let limit = params.limit.unwrap_or(100).min(1000);
        let total = files.len();
        files.truncate(limit);

        crate::metrics::record_archive_query();
        Ok(Json(json!({
            "data": files,
            "total": total,
            "returned": files.len(),
        })))
    }
    #[cfg(not(feature = "archive"))]
    {
        let _ = (state, params);
        Err(AppError::Internal("archive feature not enabled".to_string()))
    }
}

/// `POST /v1/archive/restore` — restore events from an S3 archive file.
///
/// Downloads the specified archive file from S3, decompresses it, and
/// re-inserts the events into the database. Supports upsert mode to
/// overwrite existing rows.
#[utoipa::path(
    post,
    path = "/v1/archive/restore",
    tag = "archive",
    request_body = RestoreFromArchiveRequest,
    responses(
        (status = 200, description = "Events restored successfully"),
        (status = 400, description = "Invalid request"),
        (status = 501, description = "Archive feature not enabled"),
    )
)]
pub async fn restore_from_archive(
    State(state): State<AppState>,
    Json(body): Json<RestoreFromArchiveRequest>,
) -> Result<Json<Value>, AppError> {
    // Always validate untrusted input and idempotency key before touching S3 or DB.
    validate_archive_key(&body.key, &state.config.archive_s3_prefix)?;
    let idempotency_key = resolve_archive_idempotency_key(
        body.idempotency_key.as_deref(),
        body.tenant_id.as_deref(),
        &body.key,
        body.upsert,
        body.dry_run,
    )?;

    #[cfg(feature = "archive")]
    {
        use flate2::read::GzDecoder;
        use sha2::{Digest, Sha256};
        use std::io::{BufRead, BufReader};

        let bucket = match &state.config.archive_s3_bucket {
            Some(b) => b.clone(),
            None => {
                return Err(AppError::Validation(
                    "ARCHIVE_S3_BUCKET is not configured".to_string(),
                ))
            }
        };

        let tracker = global_archive_restore_tracker();
        let restore_id = match tracker.begin_or_replay(
            &idempotency_key,
            &body.key,
            body.upsert,
            body.dry_run,
            body.tenant_id.clone(),
        ) {
            RestoreBeginOutcome::Replay(report) => {
                metrics::counter!(
                    "soroban_pulse_archive_restore_runs_total",
                    1,
                    "status" => "idempotent_replay"
                );
                return Ok(Json(serde_json::to_value(report).unwrap_or_else(|_| {
                    json!({
                        "key": body.key,
                        "idempotent_replay": true,
                    })
                })));
            }
            RestoreBeginOutcome::InProgress(active_id) => {
                return Err(AppError::Validation(format!(
                    "archive restore already in progress (restore_id={active_id})"
                )));
            }
            RestoreBeginOutcome::Proceed(id) => id,
        };

        let started_at = chrono::Utc::now();
        let started_instant = std::time::Instant::now();

        let aws_cfg = aws_config::load_from_env().await;
        let s3 = aws_sdk_s3::Client::new(&aws_cfg);

        let resp = match s3
            .get_object()
            .bucket(&bucket)
            .key(&body.key)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let reason = "S3 get_object failed".to_string();
                tracing::warn!(restore_id = %restore_id, key = %body.key, error = %e, "Archive download failed");
                tracker.complete(ArchiveRestoreReport {
                    restore_id: restore_id.clone(),
                    idempotency_key: idempotency_key.clone(),
                    key: body.key.clone(),
                    upsert: body.upsert,
                    dry_run: body.dry_run,
                    idempotent_replay: false,
                    status: ArchiveRestoreStatus::Failed,
                    restored: 0,
                    inserted: 0,
                    updated: 0,
                    skipped: 0,
                    errors: 1,
                    total_lines: 0,
                    archive_sha256: String::new(),
                    started_at,
                    completed_at: Some(chrono::Utc::now()),
                    duration_ms: started_instant.elapsed().as_millis() as u64,
                    tenant_id: body.tenant_id.clone(),
                    failure_reason: Some(reason.clone()),
                });
                metrics::counter!("soroban_pulse_archive_restore_runs_total", 1, "status" => "failed");
                return Err(AppError::Internal(reason));
            }
        };

        let bytes = match resp.body.collect().await {
            Ok(agg) => agg.into_bytes(),
            Err(e) => {
                let reason = "Failed to read archive payload".to_string();
                tracing::warn!(restore_id = %restore_id, key = %body.key, error = %e, "Archive read failed");
                tracker.complete(ArchiveRestoreReport {
                    restore_id: restore_id.clone(),
                    idempotency_key: idempotency_key.clone(),
                    key: body.key.clone(),
                    upsert: body.upsert,
                    dry_run: body.dry_run,
                    idempotent_replay: false,
                    status: ArchiveRestoreStatus::Failed,
                    restored: 0,
                    inserted: 0,
                    updated: 0,
                    skipped: 0,
                    errors: 1,
                    total_lines: 0,
                    archive_sha256: String::new(),
                    started_at,
                    completed_at: Some(chrono::Utc::now()),
                    duration_ms: started_instant.elapsed().as_millis() as u64,
                    tenant_id: body.tenant_id.clone(),
                    failure_reason: Some(reason.clone()),
                });
                metrics::counter!("soroban_pulse_archive_restore_runs_total", 1, "status" => "failed");
                return Err(AppError::Internal(reason));
            }
        };

        let mut hasher = Sha256::new();
        hasher.update(bytes.as_ref());
        let archive_sha256 = format!("{:x}", hasher.finalize());

        let decoder = GzDecoder::new(bytes.as_ref());
        let reader = BufReader::new(decoder);

        let mut inserted = 0usize;
        let mut updated = 0usize;
        let mut skipped = 0usize;
        let mut errors = 0usize;
        let mut total_lines = 0usize;

        for line in reader.lines() {
            let line = match line {
                Ok(l) if l.trim().is_empty() => continue,
                Ok(l) => l,
                Err(e) => {
                    tracing::warn!(restore_id = %restore_id, error = %e, "Failed to read line from archive");
                    errors += 1;
                    continue;
                }
            };
            total_lines += 1;

            let event: serde_json::Value = match serde_json::from_str(&line) {
                Ok(v) => v,
                Err(e) => {
                    tracing::warn!(restore_id = %restore_id, error = %e, "Failed to parse event JSON from archive");
                    errors += 1;
                    continue;
                }
            };

            let id = event["id"].as_str().unwrap_or_default();
            let contract_id = event["contract_id"].as_str().unwrap_or_default();
            let event_type = event["event_type"].as_str().unwrap_or("contract");
            let tx_hash = event["tx_hash"].as_str().unwrap_or_default();
            let ledger = event["ledger"].as_i64().unwrap_or(0);
            let timestamp = event["timestamp"].as_str().unwrap_or_default();
            let event_data = &event["event_data"];

            if uuid::Uuid::parse_str(id).is_err() || contract_id.is_empty() || timestamp.is_empty()
            {
                errors += 1;
                continue;
            }

            if body.dry_run {
                inserted += 1;
                continue;
            }

            let result = if body.upsert {
                sqlx::query(
                    "INSERT INTO events (id, contract_id, event_type, tx_hash, ledger, timestamp, event_data)
                     VALUES ($1::uuid, $2, $3, $4, $5, $6::timestamptz, $7)
                     ON CONFLICT (id) DO UPDATE SET
                       contract_id = EXCLUDED.contract_id,
                       event_type = EXCLUDED.event_type,
                       tx_hash = EXCLUDED.tx_hash,
                       ledger = EXCLUDED.ledger,
                       timestamp = EXCLUDED.timestamp,
                       event_data = EXCLUDED.event_data",
                )
            } else {
                sqlx::query(
                    "INSERT INTO events (id, contract_id, event_type, tx_hash, ledger, timestamp, event_data)
                     VALUES ($1::uuid, $2, $3, $4, $5, $6::timestamptz, $7)
                     ON CONFLICT (id) DO NOTHING",
                )
            }
            .bind(id)
            .bind(contract_id)
            .bind(event_type)
            .bind(tx_hash)
            .bind(ledger)
            .bind(timestamp)
            .bind(event_data)
            .execute(&state.pool)
            .await;

            match result {
                Ok(done) => {
                    if done.rows_affected() == 0 {
                        skipped += 1;
                    } else if body.upsert {
                        updated += 1;
                    } else {
                        inserted += 1;
                    }
                }
                Err(e) => {
                    tracing::warn!(restore_id = %restore_id, error = %e, "Failed to restore event from archive");
                    errors += 1;
                }
            }
        }

        let restored = inserted + updated;
        let status = if body.dry_run {
            ArchiveRestoreStatus::DryRun
        } else if errors > 0 {
            ArchiveRestoreStatus::CompletedWithErrors
        } else {
            ArchiveRestoreStatus::Completed
        };

        let report = ArchiveRestoreReport {
            restore_id: restore_id.clone(),
            idempotency_key,
            key: body.key.clone(),
            upsert: body.upsert,
            dry_run: body.dry_run,
            idempotent_replay: false,
            status,
            restored,
            inserted,
            updated,
            skipped,
            errors,
            total_lines,
            archive_sha256,
            started_at,
            completed_at: Some(chrono::Utc::now()),
            duration_ms: started_instant.elapsed().as_millis() as u64,
            tenant_id: body.tenant_id,
            failure_reason: None,
        };

        tracker.complete(report.clone());
        metrics::counter!(
            "soroban_pulse_archive_restore_runs_total",
            1,
            "status" => status.as_str()
        );
        metrics::counter!(
            "soroban_pulse_archive_restore_events_total",
            restored as u64,
            "outcome" => "restored"
        );
        metrics::counter!(
            "soroban_pulse_archive_restore_events_total",
            skipped as u64,
            "outcome" => "skipped"
        );
        metrics::counter!(
            "soroban_pulse_archive_restore_events_total",
            errors as u64,
            "outcome" => "error"
        );

        Ok(Json(serde_json::to_value(report).unwrap_or_else(|_| {
            json!({
                "restore_id": restore_id,
                "restored": restored,
                "inserted": inserted,
                "updated": updated,
                "skipped": skipped,
                "errors": errors,
                "key": body.key,
            })
        })))
    }
    #[cfg(not(feature = "archive"))]
    {
        let _ = (state, body, idempotency_key);
        Err(AppError::Internal("archive feature not enabled".to_string()))
    }
}


// ============================================================================
// Issue #631: Dynamic config reloading via API
// ============================================================================

/// Get current configuration (non-secret values).
///
/// `GET /v1/config`
///
/// Returns the current configuration state for the service, excluding secret values.
#[utoipa::path(
    get,
    path = "/v1/config",
    tag = "system",
    responses(
        (status = 200, description = "Current configuration", body = ConfigResponse),
    )
)]
pub async fn get_config(
    State(state): State<AppState>,
) -> impl IntoResponse {
    let snap = state.config_reload.snapshot();
    Json(models::ConfigResponse {
        config_version: snap.version,
        last_reloaded_at: snap.last_reloaded_at,
        log_level: snap.log_level,
        rate_limit_per_minute: snap.rate_limit_per_minute,
        sse_keepalive_secs: snap.sse_keepalive_secs,
        health_check_timeout_ms: state.health_check_timeout_ms,
        db_max_connections: state.config.db_max_connections,
        indexer_lag_warn_threshold: state.config.indexer_lag_warn_threshold,
        slow_query_threshold_ms: snap
            .slow_query_threshold_ms
            .unwrap_or(state.config.slow_query_threshold_ms),
        features: state.config.features.clone(),
    })
}

/// Reload configuration without restarting.
///
/// `POST /v1/admin/config/reload`
///
/// Validates all requested updates atomically against the current operational
/// configuration version before applying any changes. Rejected updates leave
/// the active configuration and version untouched and are returned in
/// `rejected_updates`. Secret values are never logged or echoed.
///
/// Requires ADMIN_API_KEY.
#[utoipa::path(
    post,
    path = "/v1/admin/config/reload",
    tag = "admin",
    request_body = ConfigReloadRequest,
    responses(
        (status = 200, description = "Configuration reloaded successfully", body = ConfigReloadResponse),
        (status = 400, description = "Configuration reload rejected with rejected_updates", body = ConfigReloadResponse),
        (status = 401, description = "Unauthorized"),
        (status = 409, description = "Configuration version conflict"),
    )
)]
pub async fn reload_config(
    State(state): State<AppState>,
    Json(req): Json<models::ConfigReloadRequest>,
) -> Result<(StatusCode, Json<models::ConfigReloadResponse>), AppError> {
    use tracing::{info, warn};

    let patch = crate::config::OperationalConfigPatch {
        expected_version: req.expected_version,
        log_level: req.log_level.clone(),
        rate_limit_per_minute: req.rate_limit_per_minute,
        rate_limit_key_per_minute: req.rate_limit_key_per_minute,
        rate_limit_key_per_hour: req.rate_limit_key_per_hour,
        rate_limit_key_per_day: req.rate_limit_key_per_day,
        sse_keepalive_secs: req.sse_keepalive_secs,
        slow_query_threshold_ms: req.slow_query_threshold_ms,
        unknown_fields: req.extra.keys().cloned().collect(),
    };

    let outcome = state.config_reload.apply(&patch).map_err(|err| match err {
        crate::config::ConfigReloadError::VersionConflict { expected, current } => {
            AppError::conflict(format!(
                "configuration version conflict: expected {expected}, current {current}"
            ))
        }
    })?;

    if !outcome.applied {
        let rejected_names: Vec<&str> = outcome
            .rejected_updates
            .iter()
            .map(|r| r.field.as_str())
            .collect();
        crate::audit_logging::log_event(
            &state.pool,
            "CONFIG_RELOAD_REJECTED",
            Some(&format!(
                "Version {}: rejected fields [{}]",
                outcome.config_version,
                rejected_names.join(", ")
            )),
        )
        .await
        .ok();

        warn!(
            config_version = outcome.config_version,
            rejected_fields = ?rejected_names,
            "operational configuration reload rejected"
        );

        return Ok((
            StatusCode::BAD_REQUEST,
            Json(models::ConfigReloadResponse {
                success: false,
                config_version: outcome.config_version,
                previous_version: outcome.previous_version,
                reloaded_at: outcome.reloaded_at,
                message: format!(
                    "Configuration reload rejected ({} invalid or unsupported update(s)).",
                    outcome.rejected_updates.len()
                ),
                updated_fields: Vec::new(),
                rejected_updates: outcome.rejected_updates,
            }),
        ));
    }

    if let Some(v) = req.rate_limit_key_per_minute {
        if v == 0 {
            std::env::remove_var("RATE_LIMIT_KEY_PER_MINUTE");
        } else {
            std::env::set_var("RATE_LIMIT_KEY_PER_MINUTE", v.to_string());
        }
    }
    if let Some(v) = req.rate_limit_key_per_hour {
        if v == 0 {
            std::env::remove_var("RATE_LIMIT_KEY_PER_HOUR");
        } else {
            std::env::set_var("RATE_LIMIT_KEY_PER_HOUR", v.to_string());
        }
    }
    if let Some(v) = req.rate_limit_key_per_day {
        if v == 0 {
            std::env::remove_var("RATE_LIMIT_KEY_PER_DAY");
        } else {
            std::env::set_var("RATE_LIMIT_KEY_PER_DAY", v.to_string());
        }
    }
    if let Some(ref log_level) = req.log_level {
        std::env::set_var("RUST_LOG", log_level.trim().to_ascii_lowercase());
    }

    if !outcome.updated_fields.is_empty() {
        crate::audit_logging::log_event(
            &state.pool,
            "CONFIG_RELOAD",
            Some(&format!(
                "Version {} -> {}: Updated {}",
                outcome.previous_version,
                outcome.config_version,
                outcome.updated_fields.join(", ")
            )),
        )
        .await
        .ok();

        info!(
            previous_version = outcome.previous_version,
            config_version = outcome.config_version,
            updated_fields = ?outcome.updated_fields,
            "configuration reloaded dynamically"
        );
    }

    Ok((
        StatusCode::OK,
        Json(models::ConfigReloadResponse {
            success: true,
            config_version: outcome.config_version,
            previous_version: outcome.previous_version,
            reloaded_at: outcome.reloaded_at,
            message: format!(
                "Configuration reloaded to version {}. Updated {} settings.",
                outcome.config_version,
                outcome.updated_fields.len()
            ),
            updated_fields: outcome.updated_fields,
            rejected_updates: Vec::new(),
        }),
    ))
}

pub use crate::models::ConfigReloadRequest;

// ── Issue #618: Anonymization pipeline API handlers ──────────────────────────

/// List all configured anonymization rules
#[utoipa::path(
    get,
    path = "/v1/config/anonymization",
    tag = "config",
    responses(
        (status = 200, description = "List of anonymization rules"),
        (status = 500, description = "Internal server error")
    ),
    security(("api_key" = []))
)]
pub async fn get_anonymization_config(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, AppError> {
    match state.anonymization_config.as_ref() {
        Some(cfg) => {
            let rules = cfg.get_rules().await;
            Ok(Json(json!({ "rules": rules })))
        }
        None => {
            let defaults = crate::anonymization::default_rules();
            Ok(Json(json!({ "rules": defaults, "source": "built_in_defaults" })))
        }
    }
}

/// Create or update an anonymization rule
#[utoipa::path(
    post,
    path = "/v1/config/anonymization/rules",
    tag = "config",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Rule created or updated"),
        (status = 400, description = "Invalid rule"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(("api_key" = []))
)]
pub async fn upsert_anonymization_rule(
    State(state): State<AppState>,
    Json(payload): Json<AnonymizationRuleRequest>,
) -> Result<impl IntoResponse, AppError> {
    let cfg = state
        .anonymization_config
        .as_ref()
        .ok_or_else(|| AppError::Internal("Anonymization config not initialized".to_string()))?;

    let rule = cfg
        .upsert_rule(&payload)
        .await
        .map_err(|e| AppError::Validation(e.to_string()))?;

    Ok((StatusCode::OK, Json(json!({ "status": "ok", "rule": rule }))))
}

/// Delete an anonymization rule by name
#[utoipa::path(
    delete,
    path = "/v1/config/anonymization/rules/{name}",
    tag = "config",
    params(
        ("name" = String, Path, description = "Rule name")
    ),
    responses(
        (status = 200, description = "Rule deleted"),
        (status = 404, description = "Rule not found"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error")
    ),
    security(("api_key" = []))
)]
pub async fn delete_anonymization_rule(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let cfg = state
        .anonymization_config
        .as_ref()
        .ok_or_else(|| AppError::Internal("Anonymization config not initialized".to_string()))?;

    let deleted = cfg
        .delete_rule(&name)
        .await
        .map_err(|e| AppError::Internal(e.to_string()))?;

    if deleted {
        Ok((StatusCode::OK, Json(json!({ "status": "ok", "deleted": name }))))
    } else {
        Err(AppError::NotFound)
    }
}

// ── Issue #670: GET /v1/admin/audit-logs ─────────────────────────────────────

/// Query audit logs for sensitive operations.
///
/// `GET /v1/admin/audit-logs`
///
/// Requires admin API key. Supports filtering by event_type, resource_type,
/// user_email, severity, success, and date range. Defaults to the last 100
/// entries ordered by most-recent first.
#[utoipa::path(
    get,
    path = "/v1/admin/audit-logs",
    tag = "admin",
    params(
        ("event_type"    = Option<String>, Query, description = "Filter by event type (DELETE, CONFIG_CHANGE, ADMIN_API_CALL, …)"),
        ("resource_type" = Option<String>, Query, description = "Filter by resource type"),
        ("user_email"    = Option<String>, Query, description = "Filter by user email"),
        ("severity"      = Option<String>, Query, description = "Filter by severity (LOW, INFO, WARNING, CRITICAL)"),
        ("success"       = Option<bool>,   Query, description = "Filter by success flag"),
        ("from"          = Option<String>, Query, description = "ISO-8601 start datetime (inclusive)"),
        ("to"            = Option<String>, Query, description = "ISO-8601 end datetime (inclusive)"),
        ("limit"         = Option<i64>,    Query, description = "Max results to return (default 100, max 1000)"),
        ("offset"        = Option<i64>,    Query, description = "Pagination offset"),
    ),
    responses(
        (status = 200, description = "Audit log entries"),
        (status = 400, description = "Invalid query parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 403, description = "Forbidden – admin key required"),
        (status = 500, description = "Internal server error"),
    ),
    security(("admin_key" = []))
)]
pub async fn get_audit_logs(
    State(state): State<AppState>,
    Query(params): Query<AuditLogQueryParams>,
) -> Result<Json<Value>, AppError> {
    let include_total = params.include_total.unwrap_or(false);
    let cursor_key: Option<(DateTime<Utc>, Uuid)> = params
        .cursor
        .as_deref()
        .map(decode_created_at_cursor)
        .transpose()?;

    let from_dt: Option<DateTime<Utc>> = params
        .from
        .as_deref()
        .map(|s| {
            s.parse::<DateTime<Utc>>()
                .map_err(|_| AppError::Validation(format!("invalid 'from' datetime: {s}")))
        })
        .transpose()?;

    let to_dt: Option<DateTime<Utc>> = params
        .to
        .as_deref()
        .map(|s| {
            s.parse::<DateTime<Utc>>()
                .map_err(|_| AppError::Validation(format!("invalid 'to' datetime: {s}")))
        })
        .transpose()?;

    let bounds_cfg = crate::audit_logging::AuditQueryBoundsConfig::from_config(&state.config);
    let bounds = crate::audit_logging::resolve_audit_query_bounds(
        Utc::now(),
        from_dt,
        to_dt,
        params.limit,
        params.offset,
        cursor_key.is_some(),
        &bounds_cfg,
    )?;

    let mut conditions: Vec<String> = vec![
        "(expires_at IS NULL OR expires_at > NOW())".to_string(),
        "created_at >= $1".to_string(),
    ];
    let mut idx: i32 = 2;

    if params.event_type.is_some() {
        conditions.push(format!("event_type = ${idx}"));
        idx += 1;
    }
    if params.resource_type.is_some() {
        conditions.push(format!("resource_type = ${idx}"));
        idx += 1;
    }
    if params.user_email.is_some() {
        conditions.push(format!("user_email = ${idx}"));
        idx += 1;
    }
    if params.severity.is_some() {
        conditions.push(format!("severity = ${idx}"));
        idx += 1;
    }
    if params.success.is_some() {
        conditions.push(format!("success = ${idx}"));
        idx += 1;
    }
    if bounds.to.is_some() {
        conditions.push(format!("created_at <= ${idx}"));
        idx += 1;
    }

    let where_clause = format!("WHERE {}", conditions.join(" AND "));

    let total: Option<i64> = if include_total {
        let count_sql = format!("SELECT COUNT(*) FROM audit_logs {where_clause}");
        let mut count_q = sqlx::query_scalar::<_, i64>(&count_sql).bind(bounds.effective_from);
        if let Some(ref v) = params.event_type    { count_q = count_q.bind(v); }
        if let Some(ref v) = params.resource_type { count_q = count_q.bind(v); }
        if let Some(ref v) = params.user_email    { count_q = count_q.bind(v); }
        if let Some(ref v) = params.severity      { count_q = count_q.bind(v); }
        if let Some(v)     = params.success       { count_q = count_q.bind(v); }
        if let Some(v)     = bounds.to            { count_q = count_q.bind(v); }
        Some(count_q.fetch_one(&state.pool).await?)
    } else {
        None
    };

    let mut data_conditions: Vec<String> = conditions;
    let mut data_idx: i32 = idx;
    if cursor_key.is_some() {
        data_conditions.push(format!("(created_at, id) < (${data_idx}, ${})", data_idx + 1));
        data_idx += 2;
    }
    let data_where = format!("WHERE {}", data_conditions.join(" AND "));

    let data_sql = format!(
        "SELECT id, event_type, action, resource_type, resource_id, \
         resource_description, request_path, request_method, \
         api_key_hash, user_email, user_id, ip_address::text, user_agent, \
         changes, old_value, new_value, \
         status_code, success, error_message, \
         created_by, severity, created_at, expires_at \
         FROM audit_logs {data_where} \
         ORDER BY created_at DESC, id DESC \
         LIMIT ${data_idx} OFFSET ${}",
        data_idx + 1
    );

    let mut data_q = sqlx::query(&data_sql).bind(bounds.effective_from);
    if let Some(ref v) = params.event_type    { data_q = data_q.bind(v); }
    if let Some(ref v) = params.resource_type { data_q = data_q.bind(v); }
    if let Some(ref v) = params.user_email    { data_q = data_q.bind(v); }
    if let Some(ref v) = params.severity      { data_q = data_q.bind(v); }
    if let Some(v)     = params.success       { data_q = data_q.bind(v); }
    if let Some(v)     = bounds.to            { data_q = data_q.bind(v); }
    if let Some((created_at, id)) = cursor_key { data_q = data_q.bind(created_at).bind(id); }
    data_q = data_q.bind(bounds.limit + 1).bind(bounds.offset);

    let mut rows = data_q.fetch_all(&state.pool).await?;
    let has_more = rows.len() as i64 > bounds.limit;
    if has_more {
        rows.truncate(bounds.limit as usize);
    }

    let next_cursor: Option<String> = if has_more {
        rows.last().and_then(|row| {
            let created_at = row.try_get::<DateTime<Utc>, _>("created_at").ok()?;
            let id = row.try_get::<Uuid, _>("id").ok()?;
            Some(encode_created_at_cursor(created_at, id))
        })
    } else {
        None
    };

    let entries: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "id":                   row.try_get::<uuid::Uuid, _>("id").ok(),
                "event_type":           row.try_get::<String, _>("event_type").ok(),
                "action":               row.try_get::<String, _>("action").ok(),
                "resource_type":        row.try_get::<String, _>("resource_type").ok(),
                "resource_id":          row.try_get::<Option<String>, _>("resource_id").ok().flatten(),
                "resource_description": row.try_get::<Option<String>, _>("resource_description").ok().flatten(),
                "request_path":         row.try_get::<Option<String>, _>("request_path").ok().flatten(),
                "request_method":       row.try_get::<Option<String>, _>("request_method").ok().flatten(),
                "api_key_hash":         row.try_get::<Option<String>, _>("api_key_hash").ok().flatten(),
                "user_email":           row.try_get::<Option<String>, _>("user_email").ok().flatten(),
                "user_id":              row.try_get::<Option<String>, _>("user_id").ok().flatten(),
                "ip_address":           row.try_get::<Option<String>, _>("ip_address").ok().flatten(),
                "user_agent":           row.try_get::<Option<String>, _>("user_agent").ok().flatten(),
                "changes":              row.try_get::<Option<Value>, _>("changes").ok().flatten(),
                "old_value":            row.try_get::<Option<Value>, _>("old_value").ok().flatten(),
                "new_value":            row.try_get::<Option<Value>, _>("new_value").ok().flatten(),
                "status_code":          row.try_get::<Option<i32>, _>("status_code").ok().flatten(),
                "success":              row.try_get::<bool, _>("success").ok(),
                "error_message":        row.try_get::<Option<String>, _>("error_message").ok().flatten(),
                "created_by":           row.try_get::<Option<String>, _>("created_by").ok().flatten(),
                "severity":             row.try_get::<String, _>("severity").ok(),
                "created_at":           row.try_get::<DateTime<Utc>, _>("created_at").ok(),
                "expires_at":           row.try_get::<Option<DateTime<Utc>>, _>("expires_at").ok().flatten(),
            })
        })
        .collect();

    Ok(Json(json!({
        "data":              entries,
        "total":             total,
        "limit":             bounds.limit,
        "offset":            bounds.offset,
        "has_more":          has_more,
        "next_cursor":       next_cursor,
        "retention_days":    bounds.retention_days,
        "retention_cutoff":  bounds.retention_cutoff,
        "retention_clamped": bounds.retention_clamped,
    })))
}

/// Query parameters for the audit log endpoint.
#[derive(Debug, serde::Deserialize)]
pub struct AuditLogQueryParams {
    pub event_type:    Option<String>,
    pub resource_type: Option<String>,
    pub user_email:    Option<String>,
    pub severity:      Option<String>,
    pub success:       Option<bool>,
    pub from:          Option<String>,
    pub to:            Option<String>,
    pub limit:         Option<i64>,
    pub offset:        Option<i64>,
    pub cursor:        Option<String>,
    pub include_total: Option<bool>,
}

// ── Issue #673: Dedicated /v1/export/* endpoints ─────────────────────────────

// ── Issue #673: Export scheduling & history ───────────────────────────────────

/// Schedule an async export job.
///
/// `POST /v1/export/schedule`
///
/// Creates a background export job and returns a job ID that can be polled
/// via `GET /v1/export/jobs/{job_id}`.
#[utoipa::path(
    post,
    path = "/v1/export/schedule",
    tag = "export",
    request_body(content = ScheduleExportRequest, description = "Export job parameters"),
    responses(
        (status = 202, description = "Export job created"),
        (status = 400, description = "Invalid parameters"),
        (status = 401, description = "Unauthorized"),
        (status = 500, description = "Internal server error"),
    ),
    security(("api_key" = []))
)]
pub async fn schedule_export_job(
    State(state): State<AppState>,
    Json(req): Json<ScheduleExportRequest>,
) -> Result<impl IntoResponse, AppError> {
    // Validate format
    let fmt = req.format.as_deref().unwrap_or("csv");
    if !matches!(fmt, "csv" | "json" | "jsonl" | "parquet") {
        return Err(AppError::Validation(format!(
            "unsupported format '{fmt}': use csv, json, or parquet"
        )));
    }

    let job_id = Uuid::new_v4();
    let filter_count = [
        &req.contract_id,
        &req.event_type,
    ]
    .iter()
    .filter(|v| v.is_some())
    .count() as i32;

    sqlx::query(
        "INSERT INTO batch_download_jobs (id, status, format, filter_count)
         VALUES ($1, 'pending', $2, $3)",
    )
    .bind(job_id)
    .bind(fmt)
    .bind(filter_count)
    .execute(&state.pool)
    .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "job_id":    job_id,
            "status":    "pending",
            "format":    fmt,
            "message":   "Export job created. Poll GET /v1/export/jobs/{job_id} for status.",
        })),
    ))
}

/// Request body for scheduling an export job.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
pub struct ScheduleExportRequest {
    /// Output format: csv, json, or parquet
    pub format:      Option<String>,
    /// Optional contract filter
    pub contract_id: Option<String>,
    /// Optional event type filter
    pub event_type:  Option<String>,
    /// Optional ledger range start
    pub from_ledger: Option<i64>,
    /// Optional ledger range end
    pub to_ledger:   Option<i64>,
}

/// Get status of a scheduled export job.
///
/// `GET /v1/export/jobs/{job_id}`
#[utoipa::path(
    get,
    path = "/v1/export/jobs/{job_id}",
    tag = "export",
    params(
        ("job_id" = String, Path, description = "Export job ID"),
    ),
    responses(
        (status = 200, description = "Job status"),
        (status = 404, description = "Job not found"),
        (status = 500, description = "Internal server error"),
    ),
    security(("api_key" = []))
)]
pub async fn get_export_job_status_db(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Result<Json<Value>, AppError> {
    let id = job_id
        .parse::<uuid::Uuid>()
        .map_err(|_| AppError::Validation("invalid job ID".to_string()))?;

    let row = sqlx::query(
        "SELECT id, status, format, filter_count, event_count, \
                created_at, completed_at, error \
         FROM batch_download_jobs WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(&state.pool)
    .await?;

    match row {
        None => Err(AppError::NotFound(format!("export job {job_id} not found"))),
        Some(row) => Ok(Json(json!({
            "job_id":       row.try_get::<uuid::Uuid, _>("id").ok(),
            "status":       row.try_get::<String, _>("status").ok(),
            "format":       row.try_get::<String, _>("format").ok(),
            "filter_count": row.try_get::<i32, _>("filter_count").ok(),
            "event_count":  row.try_get::<i64, _>("event_count").ok(),
            "created_at":   row.try_get::<DateTime<Utc>, _>("created_at").ok(),
            "completed_at": row.try_get::<Option<DateTime<Utc>>, _>("completed_at").ok().flatten(),
            "error":        row.try_get::<Option<String>, _>("error").ok().flatten(),
        }))),
    }
}

/// List export job history.
///
/// `GET /v1/export/history`
///
/// Returns the most recent export jobs (max 100), most-recent first.
#[utoipa::path(
    get,
    path = "/v1/export/history",
    tag = "export",
    params(
        ("limit"  = Option<i64>, Query, description = "Max rows to return (default 20, max 100)"),
        ("offset" = Option<i64>, Query, description = "Pagination offset"),
        ("status" = Option<String>, Query, description = "Filter by status: pending, completed, failed"),
    ),
    responses(
        (status = 200, description = "Export job history"),
        (status = 500, description = "Internal server error"),
    ),
    security(("api_key" = []))
)]
pub async fn get_export_history(
    State(state): State<AppState>,
    Query(params): Query<ExportHistoryParams>,
) -> Result<Json<Value>, AppError> {
    let limit  = params.limit.unwrap_or(20).clamp(1, 100);
    let offset = params.offset.unwrap_or(0).max(0);

    let (where_clause, status_bind) = if let Some(ref s) = params.status {
        ("WHERE status = $1".to_string(), Some(s.clone()))
    } else {
        (String::new(), None)
    };

    let (lim_idx, off_idx) = if status_bind.is_some() { (2i32, 3i32) } else { (1i32, 2i32) };

    let sql = format!(
        "SELECT id, status, format, filter_count, event_count, created_at, completed_at, error \
         FROM batch_download_jobs {where_clause} \
         ORDER BY created_at DESC LIMIT ${lim_idx} OFFSET ${off_idx}"
    );

    let mut q = sqlx::query(&sql);
    if let Some(ref s) = status_bind { q = q.bind(s); }
    q = q.bind(limit).bind(offset);

    let rows = q.fetch_all(&state.pool).await?;

    let total_sql = format!("SELECT COUNT(*) FROM batch_download_jobs {where_clause}");
    let mut tq = sqlx::query_scalar::<_, i64>(&total_sql);
    if let Some(ref s) = status_bind { tq = tq.bind(s); }
    let total: i64 = tq.fetch_one(&state.pool).await?;

    let jobs: Vec<Value> = rows
        .iter()
        .map(|row| json!({
            "job_id":       row.try_get::<uuid::Uuid, _>("id").ok(),
            "status":       row.try_get::<String, _>("status").ok(),
            "format":       row.try_get::<String, _>("format").ok(),
            "filter_count": row.try_get::<i32, _>("filter_count").ok(),
            "event_count":  row.try_get::<i64, _>("event_count").ok(),
            "created_at":   row.try_get::<DateTime<Utc>, _>("created_at").ok(),
            "completed_at": row.try_get::<Option<DateTime<Utc>>, _>("completed_at").ok().flatten(),
            "error":        row.try_get::<Option<String>, _>("error").ok().flatten(),
        }))
        .collect();

    Ok(Json(json!({
        "jobs":   jobs,
        "total":  total,
        "limit":  limit,
        "offset": offset,
    })))
}

/// Query parameters for export history.
#[derive(Debug, serde::Deserialize)]
pub struct ExportHistoryParams {
    pub limit:  Option<i64>,
    pub offset: Option<i64>,
    pub status: Option<String>,
}

// ── Issue #817: Adaptive pool tuning handlers ─────────────────────────────

/// GET /v1/admin/pool-config/adaptive
///
/// Returns the latest adaptive tuner snapshot, current runtime config,
/// and advanced pool counters (timeouts, health failures, stale cleaned).
pub async fn get_adaptive_pool_status(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let status = crate::db_pool::adaptive::AdaptivePoolStatus::from_state(&state.adaptive_pool);
    Ok(Json(serde_json::to_value(&status).unwrap_or_else(|_| json!({"error": "serialization failed"}))))
}

/// PUT /v1/admin/pool-config/adaptive/config
///
/// Hot-reload the adaptive pool configuration at runtime without a restart.
/// Saves the current config to a rollback history (up to 5 versions).
///
/// Body: JSON matching `AdaptivePoolConfig`.
pub async fn update_adaptive_pool_config(
    State(state): State<AppState>,
    Json(new_config): Json<crate::db_pool::adaptive::AdaptivePoolConfig>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if let Err(e) = new_config.validate() {
        return Err((StatusCode::BAD_REQUEST, Json(json!({ "error": e }))));
    }
    state.adaptive_pool.apply_config(new_config).map_err(|e| {
        (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e })))
    })?;
    let current = state.adaptive_pool.current_config();
    Ok(Json(json!({
        "status": "applied",
        "config_version": current.config_version,
        "config_variant": current.config_variant,
    })))
}

/// POST /v1/admin/pool-config/adaptive/rollback
///
/// Roll back to the previous adaptive pool configuration version.
pub async fn rollback_adaptive_pool_config(
    State(state): State<AppState>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    let rolled_back = state.adaptive_pool.rollback().map_err(|e| {
        (StatusCode::BAD_REQUEST, Json(json!({ "error": e })))
    })?;
    Ok(Json(json!({
        "status": "rolled_back",
        "config_version": rolled_back.config_version,
        "config_variant": rolled_back.config_variant,
    })))
}

// ── Issue #1263: Incident Correlation Admin Endpoint ───────────────────────

/// GET /v1/admin/incidents
///
/// Paginated listing of correlated incidents. Supports `page`/`limit` (or
/// `offset`/`limit`) and an optional `status` filter.
pub async fn list_incidents(
    State(state): State<AppState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Value>, AppError> {
    let limit = params
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(50)
        .clamp(1, 500);
    let offset = match params.get("offset").and_then(|v| v.parse::<i64>().ok()) {
        Some(o) => o.max(0),
        None => {
            let page = params
                .get("page")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(1)
                .max(1);
            (page - 1) * limit
        }
    };
    let status = params.get("status").cloned();

    let mut qb: QueryBuilder<sqlx::Postgres> = QueryBuilder::new(
        "SELECT id, title, status, severity, correlation_key, event_count, \
                first_seen_at, last_seen_at, created_at, updated_at \
         FROM incidents",
    );
    if status.is_some() {
        qb.push(" WHERE status = ");
        qb.push_bind(status.clone());
    }
    qb.push(" ORDER BY last_seen_at DESC, id DESC LIMIT ");
    qb.push_bind(limit);
    qb.push(" OFFSET ");
    qb.push_bind(offset);

    let rows = qb.build().fetch_all(&state.read_pool).await?;

    let mut items = Vec::with_capacity(rows.len());
    for row in &rows {
        let id: Uuid = row.try_get("id")?;
        let title: String = row.try_get("title")?;
        let status: String = row.try_get("status")?;
        let severity: String = row.try_get("severity")?;
        let correlation_key: Option<String> = row.try_get("correlation_key")?;
        let event_count: i32 = row.try_get("event_count")?;
        let first_seen_at: DateTime<Utc> = row.try_get("first_seen_at")?;
        let last_seen_at: DateTime<Utc> = row.try_get("last_seen_at")?;
        let created_at: DateTime<Utc> = row.try_get("created_at")?;
        let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
        items.push(json!({
            "id": id,
            "title": title,
            "status": status,
            "severity": severity,
            "correlation_key": correlation_key,
            "event_count": event_count,
            "first_seen_at": first_seen_at,
            "last_seen_at": last_seen_at,
            "created_at": created_at,
            "updated_at": updated_at,
        }));
    }

    let total: i64 = match &status {
        Some(s) => {
            sqlx::query_scalar("SELECT COUNT(*) FROM incidents WHERE status = $1")
                .bind(s)
                .fetch_one(&state.read_pool)
                .await?
        }
        None => {
            sqlx::query_scalar("SELECT COUNT(*) FROM incidents")
                .fetch_one(&state.read_pool)
                .await?
        }
    };

    Ok(Json(json!({
        "items": items,
        "total": total,
        "limit": limit,
        "offset": offset,
    })))
}

// ── Issue #881: Bulk Event Export Endpoints ────────────────────────────────

/// GET /v1/admin/events/export/{job_id}
/// Get status of an export job
pub async fn get_export_job_status(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Result<Json<crate::bulk_export::ExportJob>, AppError> {
    let job = state.bulk_export_manager.get_job_status(&job_id).await
        .map_err(|e| AppError::NotFound(e))?;

    Ok(Json(job))
}

/// GET /v1/admin/events/export
/// List all export jobs
pub async fn list_export_jobs(
    State(state): State<AppState>,
) -> Json<Vec<crate::bulk_export::ExportJob>> {
    let jobs = state.bulk_export_manager.get_all_jobs().await;
    Json(jobs)
}

/// GET /v1/admin/events/export/{job_id}/download
/// Download the exported file (with streaming)
pub async fn download_export_file(
    State(state): State<AppState>,
    Path(job_id): Path<String>,
) -> Result<impl axum::response::IntoResponse, AppError> {
    let job = state.bulk_export_manager.get_job_status(&job_id).await
        .map_err(|e| AppError::NotFound(e))?;

    if job.status != crate::bulk_export::ExportStatus::Completed {
        return Err(AppError::BadRequest(
            format!("Export job {} is not completed", job_id)
        ));
    }

    let file_path = job.file_path.ok_or_else(|| {
        AppError::Internal("Export file path not found".to_string())
    })?;

    if !file_path.exists() {
        return Err(AppError::NotFound("Export file not found".to_string()));
    }

    let file = tokio::fs::File::open(file_path).await
        .map_err(|e| AppError::Internal(format!("Failed to open export file: {}", e)))?;

    let stream = tokio::io::BufReader::new(file);
    let body = axum::body::Body::from_stream(
        tokio_util::io::ReaderStream::new(stream)
    );

    Ok((
        axum::http::StatusCode::OK,
        axum::response::AppendHeaders([(
            axum::http::header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"export-{}.dat\"", job_id)
        )]),
        body,
    ))
}

/// POST /v1/admin/events/export/cleanup
/// Clean up expired export files
pub async fn cleanup_export_files(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, AppError> {
    let removed = state.bulk_export_manager.cleanup_expired().await
        .map_err(|e| AppError::Internal(e))?;

    Ok(Json(json!({
        "status": "cleaned",
        "removed_jobs": removed,
    })))
}
#[utoipa::path(
    get,
    path = "/v1/features",
    tag = "system",
    params(
        ("flag_name" = String, Query, description = "Feature flag name (required)"),
        ("contract_id" = String, Query, description = "Contract ID for targeting (optional)"),
        ("user_id" = String, Query, description = "User ID for targeting (optional)"),
        ("ip_address" = String, Query, description = "IP address for targeting (optional)"),
        ("region" = String, Query, description = "Region for targeting (optional)"),
    ),
    responses(
        (status = 200, description = "Feature flag status"),
        (status = 400, description = "Missing required parameters"),
        (status = 500, description = "Internal server error"),
    )
)]
pub async fn get_feature_flag_status(
    State(state): State<AppState>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Value>, AppError> {
    let flag_name = params
        .get("flag_name")
        .ok_or_else(|| AppError::BadRequest("Missing required parameter: flag_name".to_string()))?
        .clone();

    let context = crate::feature_flags::FeatureFlagContext {
        contract_id: params.get("contract_id").cloned(),
        user_id: params.get("user_id").cloned(),
        ip_address: params.get("ip_address").cloned(),
        region: params.get("region").cloned(),
    };

    let enabled = crate::feature_flags::is_feature_enabled(&state.pool, &flag_name, &context)
        .await
        .map_err(|e| AppError::Internal(format!("Database error: {}", e)))?;

    Ok(Json(json!({
        "flag_name": flag_name,
        "enabled": enabled,
        "context": {
            "contract_id": context.contract_id,
            "user_id": context.user_id,
            "ip_address": context.ip_address,
            "region": context.region,
        }
    })))
}

#[cfg(test)]
mod archive_restore_tests {
    use super::*;

    #[test]
    fn validate_archive_key_rejects_traversal_and_prefix_escape() {
        assert!(validate_archive_key("", "archives").is_err());
        assert!(validate_archive_key("../secret.ndjson.gz", "archives").is_err());
        assert!(validate_archive_key("archives/../other/file.gz", "archives").is_err());
        assert!(validate_archive_key("/archives/2026/01/01/events.ndjson.gz", "archives").is_err());
        assert!(validate_archive_key("other/2026/01/01/events.ndjson.gz", "archives").is_err());
        assert!(validate_archive_key("archives/2026/01/01/events.ndjson.gz", "archives").is_ok());
        assert!(validate_archive_key("2026/01/01/events.ndjson.gz", "").is_ok());
    }

    #[test]
    fn resolve_idempotency_key_validates_and_derives_deterministically() {
        assert!(resolve_archive_idempotency_key(Some(""), None, "k", false, false).is_err());
        assert!(
            resolve_archive_idempotency_key(Some("bad key/!"), None, "k", false, false).is_err()
        );
        let explicit =
            resolve_archive_idempotency_key(Some("req-123_abc:1"), None, "k", false, false)
                .unwrap();
        assert_eq!(explicit, "req-123_abc:1");

        let auto1 = resolve_archive_idempotency_key(None, Some("t1"), "a/b.gz", false, false)
            .unwrap();
        let auto2 = resolve_archive_idempotency_key(None, Some("t1"), "a/b.gz", false, false)
            .unwrap();
        let auto_upsert =
            resolve_archive_idempotency_key(None, Some("t1"), "a/b.gz", true, false).unwrap();
        let auto_other_tenant =
            resolve_archive_idempotency_key(None, Some("t2"), "a/b.gz", false, false).unwrap();
        assert_eq!(auto1, auto2);
        assert_ne!(auto1, auto_upsert);
        assert_ne!(auto1, auto_other_tenant);
    }

    #[test]
    fn tracker_enforces_idempotency_concurrency_and_tenant_isolation() {
        let tracker = ArchiveRestoreTracker::new(3);

        // First call proceeds.
        let id = match tracker.begin_or_replay(
            "idem-1",
            "archives/2026/01/01/events.ndjson.gz",
            false,
            false,
            Some("tenant-a".to_string()),
        ) {
            RestoreBeginOutcome::Proceed(id) => id,
            other => panic!("expected Proceed, got {other:?}"),
        };

        // Concurrent duplicate while in progress is rejected.
        match tracker.begin_or_replay(
            "idem-1",
            "archives/2026/01/01/events.ndjson.gz",
            false,
            false,
            Some("tenant-a".to_string()),
        ) {
            RestoreBeginOutcome::InProgress(active) => assert_eq!(active, id),
            other => panic!("expected InProgress, got {other:?}"),
        }

        // Complete the restore.
        tracker.complete(ArchiveRestoreReport {
            restore_id: id.clone(),
            idempotency_key: "idem-1".to_string(),
            key: "archives/2026/01/01/events.ndjson.gz".to_string(),
            upsert: false,
            dry_run: false,
            idempotent_replay: false,
            status: ArchiveRestoreStatus::Completed,
            restored: 42,
            inserted: 42,
            updated: 0,
            skipped: 3,
            errors: 0,
            total_lines: 45,
            archive_sha256: "deadbeef".to_string(),
            started_at: chrono::Utc::now(),
            completed_at: Some(chrono::Utc::now()),
            duration_ms: 15,
            tenant_id: Some("tenant-a".to_string()),
            failure_reason: None,
        });

        // Subsequent call replays the completed report without re-running.
        match tracker.begin_or_replay(
            "idem-1",
            "archives/2026/01/01/events.ndjson.gz",
            false,
            false,
            Some("tenant-a".to_string()),
        ) {
            RestoreBeginOutcome::Replay(report) => {
                assert!(report.idempotent_replay);
                assert_eq!(report.restored, 42);
                assert_eq!(report.skipped, 3);
                assert_eq!(report.restore_id, id);
            }
            other => panic!("expected Replay, got {other:?}"),
        }

        // Tenant isolation: tenant-b cannot view tenant-a's report.
        assert!(tracker.get_report(&id, Some("tenant-b")).is_none());
        assert!(tracker.get_report(&id, Some("tenant-a")).is_some());
        assert!(tracker.list_reports(10, Some("tenant-b")).is_empty());
        assert_eq!(tracker.list_reports(10, Some("tenant-a")).len(), 1);
    }

    #[test]
    fn tracker_evicts_oldest_when_bounded_history_exceeded() {
        let tracker = ArchiveRestoreTracker::new(2);
        let mut ids = Vec::new();
        for i in 0..3 {
            let RestoreBeginOutcome::Proceed(id) = tracker.begin_or_replay(
                &format!("k-{i}"),
                &format!("archives/file-{i}.gz"),
                false,
                false,
                None,
            ) else {
                panic!("expected Proceed");
            };
            ids.push(id);
        }
        assert!(tracker.get_report(&ids[0], None).is_none());
        assert!(tracker.get_report(&ids[1], None).is_some());
        assert!(tracker.get_report(&ids[2], None).is_some());
    }
}
