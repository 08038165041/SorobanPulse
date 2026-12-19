//! HTTP router assembly.
//!
//! Route registrations live in per-domain modules (Issue #1242):
//!
//! | Module          | Routes                                                         |
//! |-----------------|----------------------------------------------------------------|
//! | `events`        | Events, contracts, tokens/accounts, ledgers, analytics, export |
//! | `subscriptions` | Subscriptions, their integrations and anomaly alerting         |
//! | `webhooks`      | Notification channels, email tracking/bounces, suppression     |
//! | `admin`         | `/admin/*` and runtime configuration                           |
//! | `deprecated`    | Unversioned aliases of `/v1` routes                            |
//! | `openapi`       | The OpenAPI document (`ApiDoc`)                                |
//!
//! This module owns application state and applies all cross-cutting
//! middleware (auth, rate limiting, tracing, CORS, compression) in one place.

use axum::extract::MatchedPath;
use axum::http::{HeaderValue, Method, Request};
use axum::{body::Body, routing::{get, post}, Router};
use dashmap::DashMap;
use metrics_exporter_prometheus::PrometheusHandle;
use sqlx::PgPool;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::broadcast;
use tower_governor::{
    errors::GovernorError,
    governor::GovernorConfigBuilder,
    key_extractor::{KeyExtractor, PeerIpKeyExtractor, SmartIpKeyExtractor},
    GovernorLayer,
};

/// Rate-limit key extractor for multi-tenant mode.
/// Uses the raw API key from Authorization or X-Api-Key as the bucket key so
/// each tenant gets an independent quota regardless of IP address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ApiKeyExtractor;

impl KeyExtractor for ApiKeyExtractor {
    type Key = String;

    fn extract<T>(&self, req: &axum::http::Request<T>) -> Result<String, GovernorError> {
        let bearer = req
            .headers()
            .get("Authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .map(|s| s.to_string());
        let x_api_key = req
            .headers()
            .get("X-Api-Key")
            .and_then(|h| h.to_str().ok())
            .map(|s| s.to_string());
        bearer.or(x_api_key).ok_or(GovernorError::UnableToExtractKey)
    }
}

use tower_http::{
    cors::CorsLayer,
    limit::RequestBodyLimitLayer,
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    trace::TraceLayer,
};
use utoipa::OpenApi;
use uuid::Uuid;

use crate::{
    aggregation, config::{Config, HealthState, IndexerState},
    handlers, metrics, middleware,
    models::SorobanEvent,
    saved_queries,
};

type ContractCountCache = moka::future::Cache<String, i64>;

#[derive(Clone, Default)]
struct UuidMakeRequestId;

impl MakeRequestId for UuidMakeRequestId {
    fn make_request_id<B>(&mut self, _request: &Request<B>) -> Option<RequestId> {
        let id = Uuid::new_v4().to_string().parse().ok()?;
        Some(RequestId::new(id))
    }
}

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    /// Read pool: points to replica when DATABASE_REPLICA_URL is set, otherwise same as pool.
    pub read_pool: PgPool,
    pub health_state: Arc<HealthState>,
    pub indexer_state: Arc<IndexerState>,
    pub prometheus_handle: PrometheusHandle,
    pub event_tx: broadcast::Sender<SorobanEvent>,
    pub sse_keepalive_interval_ms: u64,
    pub sse_connections: Arc<AtomicUsize>,
    pub sse_max_connections: usize,
    pub health_check_timeout_ms: u64,
    pub encryption_key: Option<[u8; 32]>,
    pub encryption_key_old: Option<[u8; 32]>,
    pub contract_count_cache: ContractCountCache,
    pub config: crate::config::Config,
    pub schema_validator: Option<Arc<crate::schema_validator::SchemaValidator>>,
    /// key_hash → tenant_id; populated only when multi_tenant is enabled.
    pub tenant_map: Arc<std::collections::HashMap<String, String>>,
    /// Cache for stats results (Issue #404)
    pub stats_cache: moka::future::Cache<String, serde_json::Value>,
    /// Shutdown signal for SSE streams (Issue #405)
    pub shutdown_rx: tokio::sync::watch::Receiver<bool>,
    /// Per-IP SSE connection counts (Issue #453)
    pub sse_connections_per_ip: Arc<DashMap<String, usize>>,
    /// SHA-256 hex of SUPER_ADMIN_API_KEY, grants unrestricted channel access (#508).
    pub super_admin_key_hash: Option<String>,
    /// Issue #607: In-process ABI cache (LRU-bounded, 24 h TTL by default).
    pub abi_cache: crate::abi::AbiCache,
    /// In-memory SSE event replay ring buffer (10 k events, FIFO eviction).
    pub sse_ring_buffer: std::sync::Arc<crate::sse_ring_buffer::SseRingBuffer>,
    /// TTL-bounded query result cache for materialized-view backed queries.
    pub query_result_cache: std::sync::Arc<moka::future::Cache<String, serde_json::Value>>,
    /// Issue #618: Anonymization rules configuration.
    pub anonymization_config: Option<Arc<crate::anonymization::AnonymizationConfig>>,
    /// Issue #817: Connection pool stats tracker (shared with pool monitor).
    pub pool_stats: Arc<crate::db_pool::PoolStats>,
    /// Issue #817: Adaptive pool tuner — hot-reloadable config, snapshots, counters.
    pub adaptive_pool: Arc<crate::db_pool::AdaptiveTunerState>,
    /// Issue #817: Alias so handlers can use `state.db` (same as `state.pool`).
    pub db: sqlx::PgPool,
    /// Issue #879: Circuit breaker manager for webhook endpoints.
    pub circuit_breaker_manager: crate::webhook_circuit_breaker::CircuitBreakerManager,
    /// Issue #881: Bulk export manager for event export jobs.
    pub bulk_export_manager: crate::bulk_export::BulkExportManager,
    /// Deployment role for this instance — used by the readiness handler to
    /// apply role-specific readiness semantics.
    pub role: crate::config::Role,
    /// Issue #959: Serialization cache for hot events (5-second TTL, versioned invalidation).
    pub serialization_cache: std::sync::Arc<crate::serialization_cache::SerializedEventCache>,
    /// Issue #1753: Versioned runtime operational configuration reload manager.
    pub config_reload: Arc<crate::config::ConfigReloadManager>,
}

mod admin;
mod deprecated;
mod events;
mod openapi;
mod subscriptions;
mod webhooks;

pub use events::get_events_with_params;
pub use openapi::ApiDoc;

pub fn create_router(
    pool: PgPool,
    api_keys: Vec<String>,
    allowed_origins: &[String],
    rate_limit_per_minute: u32,
    health_state: Arc<HealthState>,
    indexer_state: Arc<IndexerState>,
    prometheus_handle: PrometheusHandle,
    health_check_timeout_ms: u64,
    config: crate::config::Config,
) -> Router {
    create_router_with_tx(
        pool.clone(),
        pool,
        api_keys,
        allowed_origins,
        rate_limit_per_minute,
        false,
        health_state,
        indexer_state,
        prometheus_handle,
        broadcast::channel(256).0,
        15000,
        1000,
        health_check_timeout_ms,
        None,
        None,
        config,
        None,
    )
}

/// Load the key_hash → tenant_id mapping from the `api_key_tenants` table.
/// Called once at startup when `MULTI_TENANT=true`.
pub async fn load_tenant_map(
    pool: &sqlx::PgPool,
) -> Result<std::collections::HashMap<String, String>, sqlx::Error> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT key_hash, tenant_id FROM api_key_tenants")
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().collect())
}

pub fn create_router_with_tx(
    pool: PgPool,
    read_pool: PgPool,
    api_keys: Vec<String>,
    allowed_origins: &[String],
    rate_limit_per_minute: u32,
    behind_proxy: bool,
    health_state: Arc<HealthState>,
    indexer_state: Arc<IndexerState>,
    prometheus_handle: PrometheusHandle,
    event_tx: broadcast::Sender<SorobanEvent>,
    sse_keepalive_interval_ms: u64,
    sse_max_connections: usize,
    health_check_timeout_ms: u64,
    encryption_key: Option<[u8; 32]>,
    encryption_key_old: Option<[u8; 32]>,
    config: crate::config::Config,
    schema_validator: Option<Arc<crate::schema_validator::SchemaValidator>>,
) -> Router {
    let (_, shutdown_rx) = tokio::sync::watch::channel(false);
    create_router_with_tx_and_tenant_map(
        pool,
        read_pool,
        api_keys,
        allowed_origins,
        rate_limit_per_minute,
        behind_proxy,
        health_state,
        indexer_state,
        prometheus_handle,
        event_tx,
        sse_keepalive_interval_ms,
        sse_max_connections,
        health_check_timeout_ms,
        encryption_key,
        encryption_key_old,
        config.clone(),
        schema_validator,
        Arc::new(std::collections::HashMap::new()),
        shutdown_rx,
        crate::sse_ring_buffer::SseRingBuffer::new(config.sse_ring_buffer_capacity),
    )
}

/// Full router constructor that accepts a pre-loaded tenant map.
/// Use this in `main` when `MULTI_TENANT=true` after calling `load_tenant_map`.
pub fn create_router_with_tx_and_tenant_map(
    pool: PgPool,
    read_pool: PgPool,
    api_keys: Vec<String>,
    allowed_origins: &[String],
    rate_limit_per_minute: u32,
    behind_proxy: bool,
    health_state: Arc<HealthState>,
    indexer_state: Arc<IndexerState>,
    prometheus_handle: PrometheusHandle,
    event_tx: broadcast::Sender<SorobanEvent>,
    sse_keepalive_interval_ms: u64,
    sse_max_connections: usize,
    health_check_timeout_ms: u64,
    encryption_key: Option<[u8; 32]>,
    encryption_key_old: Option<[u8; 32]>,
    config: crate::config::Config,
    schema_validator: Option<Arc<crate::schema_validator::SchemaValidator>>,
    tenant_map: Arc<std::collections::HashMap<String, String>>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    sse_ring_buffer: std::sync::Arc<crate::sse_ring_buffer::SseRingBuffer>,
) -> Router {
    let cors = build_cors(allowed_origins);

    // Admin keys are independent of the regular API keys (issue #409).
    let admin_api_keys: Vec<String> = {
        use secrecy::ExposeSecret;
        config
            .admin_api_keys
            .iter()
            .map(|k| k.expose_secret().to_string())
            .collect()
    };

    let auth_state = Arc::new(middleware::AuthState {
        api_keys,
        admin_api_keys: admin_api_keys.clone(),
        tenant_map: Arc::clone(&tenant_map),
        multi_tenant: config.multi_tenant,
        // Issue #1258: scoped keys are looked up on the primary so a
        // revocation is never hidden by replica lag.
        pool: Some(pool.clone()),
        require_auth: std::env::var("REQUIRE_API_KEY")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false),
    });
    let admin_auth_state = Arc::new(middleware::AdminAuthState { admin_api_keys });
    // Push-preload feature flag state — built early so it can be passed to
    // the route_layer middleware before AppState is assembled.
    let push_preload_state = crate::push_preload::PushPreloadState::new(config.enable_push_preload);
    let contract_count_cache = moka::future::Cache::builder()
        .max_capacity(config.contract_count_cache_size)
        .time_to_live(std::time::Duration::from_secs(
            config.contract_count_cache_ttl_secs,
        ))
        .build();
    let stats_cache = moka::future::Cache::builder()
        .max_capacity(1)
        .time_to_live(std::time::Duration::from_secs(config.stats_cache_ttl_secs))
        .build();
    let super_admin_key_hash = std::env::var("SUPER_ADMIN_API_KEY")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|k| crate::middleware::hash_api_key(&k));

    // Issue #607: build the ABI cache from config.
    let abi_cache = moka::future::Cache::builder()
        .max_capacity(config.abi_cache_max_entries)
        .time_to_live(std::time::Duration::from_secs(config.abi_cache_ttl_secs))
        .build();

    // Query result cache for materialized-view backed queries.
    let query_result_cache = crate::query_cache::build(
        config.query_cache_ttl_secs,
        config.query_cache_max_capacity,
    );

    // Issue #817 / #1244: monitors are started once by `db_pool::DbPool::init`;
    // the router only shares their handles.
    let crate::db_pool::PoolMonitors {
        stats: pool_stats,
        adaptive: adaptive_pool,
    } = crate::db_pool::monitors();

    let circuit_breaker_manager = crate::webhook_circuit_breaker::CircuitBreakerManager::new(
        crate::webhook_circuit_breaker::CircuitBreakerConfig::default()
    );

    let bulk_export_manager = crate::bulk_export::BulkExportManager::new(
        std::path::PathBuf::from("/tmp/soroban-pulse-exports"),
        24, // 24 hour retention
    );

    // Initialize serialization cache with 5-second TTL (Issue #959)
    let serialization_cache = std::sync::Arc::new(
        crate::serialization_cache::SerializedEventCache::new(
            crate::serialization_cache::DEFAULT_MAX_CAPACITY,
            5, // 5 second TTL for hot events
        )
    );

    let config_reload = Arc::new(crate::config::ConfigReloadManager::new(
        std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        config.rate_limit_per_minute,
        (sse_keepalive_interval_ms / 1000).max(1),
    ));

    let app_state = AppState {
        db: pool.clone(),
        pool,
        read_pool,
        health_state,
        indexer_state,
        prometheus_handle,
        event_tx,
        sse_keepalive_interval_ms,
        sse_connections: Arc::new(AtomicUsize::new(0)),
        sse_max_connections,
        health_check_timeout_ms,
        encryption_key,
        encryption_key_old,
        contract_count_cache,
        config,
        schema_validator,
        tenant_map,
        stats_cache,
        shutdown_rx,
        sse_connections_per_ip: Arc::new(DashMap::new()),
        super_admin_key_hash,
        abi_cache,
        sse_ring_buffer,
        query_result_cache,
        anonymization_config: None,
        pool_stats,
        adaptive_pool,
        circuit_breaker_manager,
        bulk_export_manager,
        role: config.role.clone(),
        serialization_cache: serialization_cache.clone(),
        config_reload,
    };

    // Spawn cache invalidation task: subscribe to the broadcast channel and
    // evict the contract_count_cache entry whenever a new event is indexed.
    // Also invalidate serialization cache entries for the affected contract.
    {
        let mut rx = app_state.event_tx.subscribe();
        let count_cache = app_state.contract_count_cache.clone();
        let ser_cache = serialization_cache.clone();
        tokio::spawn(async move {
            while let Ok(event) = rx.recv().await {
                count_cache.invalidate(&event.contract_id).await;
                // Invalidate serialization cache for this contract's events
                // Using entity type version bump for all cached results of this contract
                ser_cache.invalidate_entity_type(&format!("event:{}", event.contract_id)).await;
                crate::metrics::record_contract_count_cache_invalidation();
            }
        });
    }

    // Build governor config: burst = rate_limit_per_minute, replenish 1 token per (60/rate) seconds.
    // per_second(n) means n tokens replenished per second; we want rate_limit_per_minute / 60.
    // Use per_millisecond to avoid integer truncation: replenish 1 token every (60_000 / rate) ms.
    // Clamp to >= 1 ms: a zero period makes `GovernorConfigBuilder::finish`
    // return `None` (limits above 60 000/min would otherwise round to 0).
    let replenish_ms = (60_000u64 / u64::from(rate_limit_per_minute.max(1))).max(1);
    let burst = rate_limit_per_minute.max(1);

    // Admin routes (issue #409, #1440): gated by a dedicated admin auth layer
    // in addition to the global auth layer. The admin layer is fail-closed:
    // it requires an ADMIN_API_KEY or a DB-backed key with `admin` scope even
    // when no regular API_KEY is configured. With no admin credential
    // configured, every /v1/admin/* request is rejected with 403 (unless
    // unauthenticated admin access was explicitly enabled for local dev).
    let admin_routes = Router::new()
        .route("/admin/lua/preview", axum::routing::post(handlers::lua_preview))
        .route("/admin/replay", axum::routing::post(handlers::replay_events))
        .route("/admin/reencrypt", axum::routing::post(handlers::start_reencrypt))
        .route("/admin/token-transfers/backfill", axum::routing::post(crate::token_events::backfill_token_transfers))
        .route("/admin/event-addresses/backfill", axum::routing::post(crate::account_events::backfill_event_addresses))
        .route("/admin/sep41/backfill", axum::routing::post(crate::sep41::backfill_sep41))
        .route("/admin/contracts/{contract_id}/abi", axum::routing::post(handlers::register_contract_abi).get(handlers::get_contract_abi))
        .route("/admin/contracts/{contract_id}/upgrades", axum::routing::post(handlers::index_contract_upgrade))
        .route("/admin/contracts/{contract_id}/metadata", axum::routing::post(handlers::upsert_contract_metadata).delete(handlers::delete_contract_metadata))
        .route("/admin/contracts/metadata/import", axum::routing::post(handlers::bulk_import_contract_metadata))
        .route("/admin/contracts/metadata/schema", axum::routing::get(handlers::get_contract_metadata_schema))
        .route("/admin/events/{id}/anonymize", axum::routing::post(handlers::anonymize_event))
        .route("/admin/indexer/pause", axum::routing::post(handlers::pause_indexer))
        .route("/admin/indexer/resume", axum::routing::post(handlers::resume_indexer))
        .route("/admin/contracts/{contract_id}/schema", axum::routing::post(handlers::register_contract_schema).get(handlers::get_contract_schema).delete(handlers::delete_contract_schema))
        .route("/admin/contracts/{contract_id}/validate", axum::routing::post(handlers::validate_event_data_against_schema))
        .route("/admin/schemas", axum::routing::get(handlers::list_contract_schemas))
        .route("/admin/pool-config", axum::routing::get(handlers::get_pool_tuning_guide))
        .route("/admin/pool-config/statistics", axum::routing::get(handlers::get_pool_statistics))
        .route("/admin/pool-config/health", axum::routing::get(handlers::get_pool_health))
        // Issue #1345: pg_stat_statements slow-query digest
        .route("/admin/slow-queries", axum::routing::get(handlers::get_slow_queries))
        .route("/contracts/{id}/resources", axum::routing::get(handlers::get_contract_resources))
        .route("/admin/indexer/gaps", axum::routing::get(handlers::get_indexer_gaps))
        .route("/admin/pool-config/adaptive", axum::routing::get(handlers::get_adaptive_pool_status))
        .route("/admin/pool-config/adaptive/config", axum::routing::put(handlers::update_adaptive_pool_config))
        .route("/admin/pool-config/adaptive/rollback", axum::routing::post(handlers::rollback_adaptive_pool_config))
        .route("/admin/statistics/report", axum::routing::get(handlers::get_statistics_report))
        .route("/admin/statistics/stale", axum::routing::get(handlers::detect_stale_statistics))
        .route("/admin/statistics/health", axum::routing::get(handlers::get_statistics_health))
        .route("/admin/statistics/refresh", axum::routing::post(handlers::refresh_statistics))
        .route("/admin/statistics/jobs", axum::routing::get(handlers::get_analysis_jobs))
        // #696: SLI / SLO dashboard reporting endpoints (admin-gated)
        .route("/admin/slo/report", axum::routing::get(handlers::get_slo_report))
        .route("/admin/jobs", axum::routing::get(crate::job_scheduler::list_jobs))
        .route("/admin/slo/sample", axum::routing::post(handlers::record_slo_sample))
        // #894: Backup verification
        .route("/admin/backup/verification/report", axum::routing::get(handlers::get_backup_verification_report))
        .route("/admin/backup/verification/trigger", axum::routing::post(handlers::trigger_backup_verification))
        // #897: Alert silence management
        .route(
            "/admin/alerts/silences",
            axum::routing::post(handlers::create_alert_silence)
                .get(handlers::get_alert_silences),
        )
        .route("/admin/alerts/silences/{silence_id}", axum::routing::delete(handlers::delete_alert_silence))
        // #839: Push notification delivery analytics
        .route("/admin/push/analytics", axum::routing::get(crate::push_notification::get_push_analytics))
        // #879: Webhook circuit breaker admin endpoints
        .route("/admin/webhook/circuit-breaker", axum::routing::get(handlers::get_circuit_breaker_stats))
        .route("/admin/webhook/circuit-breaker/{endpoint}", axum::routing::get(handlers::get_endpoint_circuit_breaker_stats))
        .route("/admin/webhook/circuit-breaker/{endpoint}/reset", axum::routing::post(handlers::reset_circuit_breaker))
        // #881: Bulk event export endpoints
        .route("/admin/events/export", axum::routing::post(handlers::start_event_export).get(handlers::list_export_jobs))
        .route("/admin/events/export/{job_id}", axum::routing::get(handlers::get_export_job_status))
        .route("/admin/events/export/{job_id}/download", axum::routing::get(handlers::download_export_file))
        .route("/admin/events/export/cleanup", axum::routing::post(handlers::cleanup_export_files))
        .route_layer(axum::middleware::from_fn_with_state(
            Arc::clone(&admin_auth_state),
            middleware::admin_auth_middleware,
        ));

    // Versioned v1 routes, one router per domain.
    let v1 = Router::new()
        .merge(events::routes())
        .merge(subscriptions::routes())
        .merge(webhooks::routes())
        .merge(admin::routes())
        .route("/events", get(handlers::get_events))
        .route("/events/feed.rss", get(handlers::get_events_feed))
        .route("/events/stats", get(handlers::get_event_stats))
        .route("/contracts/{contract_id}/stats/history", get(handlers::get_contract_stats_history))
        // Issue #1257: per-contract resource and fee statistics.
        .route("/contracts/{contract_id}/stats", get(crate::contract_resource_stats::get_contract_resource_stats))
        .route("/events/diff", get(handlers::get_events_diff))
        .route("/events/export", get(handlers::export_events))
        .route("/events/timeseries", get(handlers::get_timeseries))
        .route("/events/temporal", get(handlers::get_temporal_events))
        .route("/events/recent", get(handlers::get_recent_events))
        .route("/events/stream", get(handlers::stream_events))
        .route("/events/stream/multi", get(handlers::stream_events_multi))
        .route("/events/ws", get(handlers::ws_stream_events))
        .route(
            "/events/contract/{contract_id}",
            get(handlers::get_events_by_contract),
        )
        .route(
            "/events/contract/{contract_id}/stream",
            get(handlers::stream_events_by_contract),
        )
        .route(
            "/events/tx/batch",
            axum::routing::post(handlers::get_events_by_tx_batch),
        )
        .route(
            "/admin/events/bulk",
            axum::routing::post(handlers::bulk_insert_events),
        )
        .route("/events/tx/{tx_hash}/related", get(handlers::get_related_events_by_tx))
        .route("/events/tx/{tx_hash}", get(handlers::get_events_by_tx))
        .route(
            "/events/ledger-hash/{hash}",
            get(handlers::get_events_by_ledger_hash),
        )
        .route("/contracts", get(handlers::get_contracts))
        .route("/contracts/search", get(handlers::get_contracts_search))
        .route("/contracts/exists", get(handlers::check_contract_exists))
        .route(
            "/contracts/simulation-fixtures",
            get(handlers::get_contract_simulation_fixtures),
        )
        .route("/config", get(handlers::get_config))
        .route("/rate-limit/status", get(handlers::get_rate_limit_status))
        .route("/admin/config/reload", axum::routing::post(handlers::reload_config))
        .route("/config/anonymization", axum::routing::get(handlers::get_anonymization_config))
        .route("/config/anonymization/rules", axum::routing::post(handlers::upsert_anonymization_rule))
        .route("/config/anonymization/rules/{name}", axum::routing::delete(handlers::delete_anonymization_rule))
        .route("/config/anonymization/scan", axum::routing::post(handlers::scan_event_for_pii))
        .route("/cross-chain/trace/{tx_hash}", get(handlers::get_cross_chain_trace))
        .route("/cross-chain/causality", get(handlers::analyze_causality))
        .route("/contracts/{contract_id}/metadata", get(handlers::get_contract_metadata))
        .route("/contracts/{contract_id}/metadata/revisions", get(handlers::get_contract_metadata_revisions))
        .route("/contracts/{contract_id}/scval/render", post(handlers::render_contract_scval))
        .route("/contracts/{contract_id}/summary", get(handlers::get_contract_summary))
        .route("/contracts/{contract_id}/event-counts", get(handlers::get_contract_event_counts))
        .route("/admin/replay", axum::routing::post(handlers::replay_events))
        .route("/replay/with-transform", axum::routing::post(handlers::replay_with_transform))
        .route("/admin/reencrypt", axum::routing::post(handlers::start_reencrypt))
        .route("/admin/mask-events", axum::routing::post(handlers::start_mask_events))
        .route("/admin/mask-events/{job_id}", get(handlers::get_mask_job_status))
        .route("/admin/notifications/channels", axum::routing::post(handlers::create_notification_channel))
        .route("/admin/contracts/{contract_id}/abi", axum::routing::post(handlers::register_contract_abi).get(handlers::get_contract_abi))
        .route("/admin/contracts/{contract_id}/upgrades", axum::routing::post(handlers::index_contract_upgrade))
        .route("/admin/contracts/{contract_id}/metadata", axum::routing::post(handlers::upsert_contract_metadata).delete(handlers::delete_contract_metadata))
        .route("/admin/contracts/metadata/import", axum::routing::post(handlers::bulk_import_contract_metadata))
        .route("/admin/contracts/metadata/schema", axum::routing::get(handlers::get_contract_metadata_schema))
        .route("/admin/events/{id}/anonymize", axum::routing::post(handlers::anonymize_event))
        .route("/admin/events/contract/{contract_id}", axum::routing::delete(handlers::delete_contract_events))
        .route("/admin/indexer/pause", axum::routing::post(handlers::pause_indexer))
        .route("/admin/indexer/resume", axum::routing::post(handlers::resume_indexer))
        .route("/admin/contracts/{contract_id}/schema", axum::routing::post(handlers::register_contract_schema).get(handlers::get_contract_schema).delete(handlers::delete_contract_schema))
        .route("/admin/contracts/{contract_id}/validate", axum::routing::post(handlers::validate_event_data_against_schema))
        .route("/admin/schemas", axum::routing::get(handlers::list_contract_schemas))
        .route("/notifications/email/bounce", axum::routing::post(handlers::email_bounce_webhook))
        .route("/subscriptions", axum::routing::post(subscriptions::create_subscription))
        .route("/subscriptions/{id}", get(subscriptions::get_subscription).delete(subscriptions::cancel_subscription))
        .route("/subscriptions/{id}/ack", axum::routing::post(subscriptions::ack_subscription))
        // Issue #619: Email notification config for subscriptions
        .route("/subscriptions/{id}/email", get(subscriptions::get_subscription_email).put(subscriptions::update_subscription_email))
        // Issue #620: Push notification config for subscriptions
        .route("/subscriptions/{id}/push", get(crate::push_notification::get_subscription_push).put(crate::push_notification::update_subscription_push))
        // Issue #839: Push notification preferences
        .route("/subscriptions/{id}/push/preferences", get(crate::push_notification::get_notification_preferences).put(crate::push_notification::update_notification_preferences))
        // Issue #628: Batch subscription config and delivery
        .route("/subscriptions/{id}/batch", get(subscriptions::get_subscription_batch_config).put(subscriptions::update_subscription_batch_config).post(subscriptions::deliver_batch))
        // Issue #884: Subscription pause/resume
        .route("/subscriptions/{id}/pause", axum::routing::post(subscriptions::pause_subscription))
        .route("/subscriptions/{id}/resume", axum::routing::post(subscriptions::resume_subscription))
        .route("/subscriptions/{id}/pause-status", get(subscriptions::get_pause_resume_status))
        // Issue #882: Anomaly detection alerting
        .route("/admin/subscriptions/{subscription_id}/anomaly-config", axum::routing::post(handlers::create_anomaly_config))
        .route("/admin/subscriptions/{subscription_id}/anomaly-alerts", get(handlers::get_anomaly_alerts))
        .route("/admin/subscriptions/{subscription_id}/anomaly-alerts/{alert_id}/acknowledge", axum::routing::post(handlers::acknowledge_anomaly_alert))
        // Issue #674: GitHub integration
        .route("/subscriptions/{id}/integrations/github", axum::routing::post(crate::integration_handlers::setup_github_integration).get(crate::integration_handlers::get_github_integration).delete(crate::integration_handlers::delete_github_integration))
        // Issue #675: Discord integration
        .route("/subscriptions/{id}/integrations/discord", axum::routing::post(crate::integration_handlers::setup_discord_integration).get(crate::integration_handlers::get_discord_integration).delete(crate::integration_handlers::delete_discord_integration))
        // Issue #1348: Microsoft Teams integration
        .route("/subscriptions/{id}/integrations/teams", axum::routing::post(crate::integration_handlers::setup_teams_integration).get(crate::integration_handlers::get_teams_integration).delete(crate::integration_handlers::delete_teams_integration))
        .route("/subscriptions/{id}/test", axum::routing::post(crate::integration_handlers::test_subscription_integrations))
        // Issue #676: Slack integration
        .route("/subscriptions/{id}/integrations/slack", axum::routing::post(crate::integration_handlers::setup_slack_integration).get(crate::integration_handlers::get_slack_integration).delete(crate::integration_handlers::delete_slack_integration))
        // Issue #677: Telegram integration
        .route("/subscriptions/{id}/integrations/telegram", axum::routing::post(crate::integration_handlers::setup_telegram_integration).get(crate::integration_handlers::get_telegram_integration).delete(crate::integration_handlers::delete_telegram_integration))
        // Issue #951: PagerDuty integration
        .route("/subscriptions/{id}/integrations/pagerduty", axum::routing::post(crate::integration_handlers::setup_pagerduty_integration).get(crate::integration_handlers::get_pagerduty_integration).delete(crate::integration_handlers::delete_pagerduty_integration))
        .route("/subscriptions/{id}/integrations/pagerduty/incidents", axum::routing::get(crate::integration_handlers::list_pagerduty_incidents))
        .route("/subscriptions/{id}/integrations/pagerduty/incidents/acknowledge", axum::routing::post(crate::integration_handlers::acknowledge_pagerduty_incident))
        .route("/subscriptions/{id}/integrations/pagerduty/incidents/resolve", axum::routing::post(crate::integration_handlers::resolve_pagerduty_incident))
        // Issue #1785: SQS dead-letter replay visibility and operator controls
        .route("/subscriptions/{id}/integrations/sqs/dlq", axum::routing::get(crate::integration_handlers::list_sqs_dlq_deliveries))
        .route("/subscriptions/{id}/integrations/sqs/dlq/replay", axum::routing::post(crate::integration_handlers::replay_sqs_dlq_deliveries))
        .route("/subscriptions/{id}/integrations/sqs/dlq/discard", axum::routing::post(crate::integration_handlers::discard_sqs_dlq_deliveries))
        // Issue #1786: Documented EventBridge event-envelope examples
        .route("/integrations/eventbridge/envelope-examples", axum::routing::get(crate::integration_handlers::get_eventbridge_envelope_examples))
        // Issue #487: email open tracking (public – email clients fetch the pixel)
        .route("/notifications/email/track/{token}", get(handlers::track_email_open))
        // Issue #487: email open stats (admin)
        .route("/admin/notifications/email/stats", get(handlers::get_email_stats))
        // Issue #488: email click tracking (public – email link redirect)
        .route("/notifications/email/click/{token}", get(handlers::track_email_click))
        // Issue #489: A/B test results (admin)
        .route("/admin/notifications/email/ab-test/results", get(handlers::get_ab_test_results))
        // Issue #490: suppression list management (admin)
        .route("/admin/notifications/suppress", axum::routing::post(handlers::add_suppression))
        .route("/admin/notifications/suppress/{id}", axum::routing::delete(handlers::remove_suppression))
        // #586: Replica sync monitoring
        .route("/admin/replication/status", axum::routing::get(handlers::get_replication_status))
        // #587: Feature flag management
        .route("/admin/feature-flags", axum::routing::get(handlers::list_feature_flags))
        .route("/admin/feature-flags/audit", axum::routing::get(handlers::get_feature_flag_audit))
        // #694: Index fragmentation monitoring
        .route("/admin/indexes/fragmentation", axum::routing::get(handlers::get_index_fragmentation))
        .route("/admin/indexes/{index_name}/reindex", axum::routing::post(handlers::reindex_index))
        // Issue #609: Multi-chain networks
        .route("/networks", axum::routing::get(handlers::list_networks))
        // Issue #608: Ledger hash endpoints
        .route("/ledgers/{ledger}/hash", axum::routing::get(handlers::get_ledger_hash))
        .route("/ledgers/verify-chain", axum::routing::get(handlers::verify_ledger_hash_chain))
        // Issue #610: Compression admin endpoints
        .route("/admin/compression/stats", axum::routing::get(handlers::compression_stats))
        .route("/admin/compression/migrate", axum::routing::post(handlers::start_compression_migration))
        .route("/tokens/{contract_id}/transfers", axum::routing::get(crate::token_events::get_token_transfers))
        .route("/accounts/{address}/events", axum::routing::get(crate::account_events::get_account_events))
        .route("/events/sep41", axum::routing::get(crate::sep41::get_sep41_events))
        .route("/contracts/{contract_id}/versions", axum::routing::get(crate::contract_versions::get_contract_versions))
        // Issue #1768: contract upgrade history with ledger-bounded spec diffs
        .route("/contracts/{contract_id}/upgrades", axum::routing::get(handlers::get_contract_upgrade_history))
        // Issue #1255: deployment record (deployer, WASM hash, label)
        .route("/contracts/{contract_id}", axum::routing::get(crate::contract_tracker::get_contract))
        // Issue #1253: contract spec auto-fetched from on-chain WASM
        .route("/contracts/{contract_id}/spec", axum::routing::get(crate::contract_specs::get_contract_spec))
        // Issue #607: Cached ABI endpoint
        .route("/contracts/{contract_id}/abi/cached", axum::routing::get(handlers::get_contract_abi_cached))
        // Issue #632: Feature flag client-side endpoint
        .route("/features", axum::routing::get(handlers::get_feature_flag_status))
        // Issue #670: Audit log query endpoint (admin)
        .route("/admin/audit-logs", axum::routing::get(handlers::get_audit_logs))
        // Issue #671: Trending analytics
        .route("/analytics/trending", axum::routing::get(handlers::get_trending_events))
        // Issue #672: Event correlation analysis
        .route("/analytics/correlations", axum::routing::get(handlers::get_event_correlations))
        // Issue #673: Dedicated export endpoints
        .route("/export/csv", axum::routing::get(handlers::export_events_csv))
        .route("/export/json", axum::routing::get(handlers::export_events_json))
        .route("/export/parquet", axum::routing::get(handlers::export_events_parquet))
        .route("/export/schedule", axum::routing::post(handlers::schedule_export_job))
        .route("/export/jobs/{job_id}", axum::routing::get(handlers::get_export_job_status_db))
        .route("/export/history", axum::routing::get(handlers::get_export_history))
        // Push-preload endpoints: read-only schema/ABI lookup for HTTP/2 push
        // and client-side preloading. Gated by enable_push_preload at the
        // handler level so the routes are always registered (returning 501 when
        // the flag is off) to keep the routing table stable.
        .route(
            "/push/{contract_id}/schema",
            axum::routing::get(crate::push_preload::get_push_schema),
        )
        .route(
            "/push/{contract_id}/abi",
            axum::routing::get(crate::push_preload::get_push_abi),
        )
        // Issue #931: Batch event operations
        .route("/events/batch/retrieve", axum::routing::post(crate::batch_operations::batch_retrieve_events))
        .route("/events/batch/delete", axum::routing::post(crate::batch_operations::batch_delete_events))
        .route("/events/batch/tag", axum::routing::post(crate::batch_operations::batch_tag_events))
        .route("/events/batch/subscriptions", axum::routing::post(crate::batch_operations::batch_update_subscriptions))
        .route("/events/batch/transform", axum::routing::post(crate::batch_operations::batch_transform_events))
        .route("/events/batch/progress/{job_id}", axum::routing::get(crate::batch_operations::get_batch_progress))
        // Issue #929: Real-time event stream statistics
        .route("/stats/stream", axum::routing::get(crate::stream_statistics::get_stream_stats))
        .route("/stats/stream/throughput", axum::routing::get(crate::stream_statistics::get_stream_throughput))
        .route("/stats/stream/{contract_id}", axum::routing::get(crate::stream_statistics::get_contract_stream_stats))
        // Issue #928: Event filtering DSL
        .route("/events/filter", axum::routing::post(crate::filter_dsl::get_events_with_dsl))
        .route("/admin/dsl/compile", axum::routing::post(crate::filter_dsl::compile_dsl_filter))
        .route("/admin/dsl/filters", axum::routing::post(crate::filter_dsl::save_dsl_filter).get(crate::filter_dsl::list_dsl_filters))
        // Issue #1416: event tagging, scheduled replay, and timezone/locale
        // modules are now compiled and reachable at runtime.
        .route("/events/tags", axum::routing::get(crate::event_tagging::list_tags).post(crate::event_tagging::create_tag))
        .route("/events/tags/{tag}", axum::routing::delete(crate::event_tagging::delete_tag))
        .route("/events/{id}/tags", axum::routing::get(crate::event_tagging::get_event_tags).post(crate::event_tagging::tag_event))
        .route("/events/{id}/tags/{tag}", axum::routing::delete(crate::event_tagging::untag_event))
        .route("/admin/scheduled-replays", axum::routing::get(crate::scheduled_replay::list_scheduled_replays).post(crate::scheduled_replay::create_scheduled_replay))
        .route("/admin/scheduled-replays/{id}", axum::routing::get(crate::scheduled_replay::get_scheduled_replay).delete(crate::scheduled_replay::cancel_scheduled_replay))
        .route("/admin/scheduled-replays/{id}/run", axum::routing::post(crate::scheduled_replay::run_scheduled_replay))
        .route("/timezone", axum::routing::get(crate::timezone_locale::get_timezone))
        .route("/timezone/{timezone}", axum::routing::get(crate::timezone_locale::get_timezone_info))
        .route("/locales", axum::routing::get(crate::timezone_locale::list_locales))
        .route("/locales/{locale}", axum::routing::get(crate::timezone_locale::get_locale))
        // Append Link preload headers to responses for
        // /v1/events/contract/{contract_id} when the feature flag is on.
        .route_layer(axum::middleware::from_fn_with_state(
            push_preload_state,
            crate::push_preload::push_link_header_middleware,
        ))
        // Merged after the push-preload route_layer, so that layer does not wrap these.
        .merge(admin::api_key_routes(admin_auth_state));

    // Health endpoints — exempt from rate limiting.
    // The unsubscribe endpoint is public (reached from email links) and must
    // bypass both auth and rate limiting (Issue #483).
    let health_routes = Router::new()
        .route("/health", get(handlers::health))
        .route("/healthz/live", get(handlers::health_live))
        .route("/healthz/ready", get(handlers::health_ready))
        .route("/healthz/postgres", get(handlers::health_postgres))
        .route("/healthz/rpc", get(handlers::health_rpc))
        .route("/healthz/external/{service}", get(handlers::health_external))
        .route("/unsubscribe", get(handlers::unsubscribe))
        .route("/metrics", get(handlers::metrics))
        // Issue #1259: capability discovery — public and never rate-limited.
        .route("/v1/meta", get(crate::meta::get_meta));

    // All other routes — subject to rate limiting.
    let api_routes = Router::new()
        .route("/status", get(handlers::status))
        .route("/openapi.json", get(handlers::openapi_json))
        .route("/docs", get(handlers::swagger_ui))
        .route("/redoc", get(handlers::redoc_ui))
        .merge(graphql_routes())
        .nest("/v1", v1)
        .merge(deprecated::routes());

    // Apply the governor rate limiter keyed by `$extractor`. A macro rather
    // than a function because each extractor yields a distinct layer type.
    macro_rules! rate_limited {
        ($routes:ident, $replenish_ms:expr, $burst:expr, $extractor:expr) => {
            match GovernorConfigBuilder::default()
                .per_millisecond($replenish_ms)
                .burst_size($burst)
                .key_extractor($extractor)
                .use_headers()
                .finish()
            {
                Some(conf) => $routes
                    .layer(axum::middleware::from_fn(middleware::rate_limit_reject_middleware))
                    .layer(GovernorLayer::new(Arc::new(conf))),
                // Unreachable with the clamped period/burst above; never panic at startup.
                None => {
                    tracing::error!("Invalid rate limiter configuration; IP rate limiting disabled");
                    $routes
                }
            }
        };
    }

    let rate_limited_routes = if config.multi_tenant {
        // In multi-tenant mode rate-limit per API key so each tenant has an
        // independent quota regardless of IP (tenants may share egress IPs).
        let effective_limit = config
            .tenant_rate_limit_per_minute
            .unwrap_or(rate_limit_per_minute);
        let replenish_ms_t = (60_000u64 / u64::from(effective_limit.max(1))).max(1);
        let burst_t = effective_limit.max(1);
        rate_limited!(api_routes, replenish_ms_t, burst_t, ApiKeyExtractor)
    } else if behind_proxy {
        rate_limited!(api_routes, replenish_ms, burst, SmartIpKeyExtractor)
    } else {
        rate_limited!(api_routes, replenish_ms, burst, PeerIpKeyExtractor)
    };

    // Issue #1112: static dashboard at /ui — outside auth-gated rate limiting.
    let dashboard_routes = crate::dashboard::router(&app_state.config);

    Router::new()
        .merge(health_routes)
        .merge(dashboard_routes)
        .merge(rate_limited_routes)
        .layer(axum::middleware::from_fn({
            let config = middleware::SecurityHeadersConfig::from_env();
            middleware::security_headers_with_config(config)
        }))
        .layer(axum::middleware::from_fn_with_state(
            app_state.clone(),
            middleware::rate_limit_headers_middleware,
        ))
        // Issue #942: registered after (so it runs before, in tower's
        // outside-in layering) rate limiting — a blocked IP should never
        // spend a rate-limit quota check before being rejected.
        .layer(axum::middleware::from_fn_with_state(
            app_state.clone(),
            middleware::ip_access_control_middleware,
        ))
        .layer(axum::middleware::from_fn(middleware::head_middleware))
        .layer(axum::middleware::from_fn(middleware::request_id_middleware))
        .layer(axum::middleware::from_fn(
            middleware::tracing_middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            auth_state,
            middleware::auth_middleware,
        ))
        .layer(axum::middleware::from_fn(middleware::slow_request_middleware(1000)))
        .layer(cors)
        .layer(
            TraceLayer::new_for_http().make_span_with(|request: &Request<Body>| {
                let request_id = request
                    .headers()
                    .get("x-request-id")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("unknown")
                    .to_owned();
                tracing::info_span!(
                    "request",
                    method = %request.method(),
                    uri = %request.uri(),
                    request_id = %request_id,
                )
            }),
        )
        .layer(PropagateRequestIdLayer::x_request_id())
        .layer(crate::compression_config::CompressionSettings::from_env().layer())
        // Issue #961: registered *after* (so it wraps, and on the
        // response path runs *after*) CompressionLayer, so it observes the
        // final Content-Encoding header rather than the pre-compression
        // response.
        .layer(axum::middleware::from_fn(
            crate::compression_config::compression_metrics_middleware,
        ))
        .layer(SetRequestIdLayer::x_request_id(UuidMakeRequestId))
        .layer(RequestBodyLimitLayer::new(1024 * 1024)) // 1 MB default
        .with_state(app_state)
}

/// Issue #683: GraphQL API routes (requires `graphql` feature)
///
/// **Status: Experimental (issue #1484).** The GraphQL API is not yet wired
/// up: without the `graphql` feature this returns an empty router, and even
/// with the feature enabled only the WebSocket subscription endpoint is
/// registered — there is no query/mutation schema served. Do not rely on
/// GraphQL for production use. See `docs/feature-maturity.md` for the
/// authoritative maturity status of this and other subsystems.
fn graphql_routes() -> Router<AppState> {
    #[cfg(feature = "graphql")]
    {
        // Issue #1463: Mount GraphQL endpoint for queries and mutations
        // Issue #1350: GraphQL subscriptions over WebSocket
        Router::new()
            .route(
                "/graphql",
                post(crate::graphql::handle_graphql_query),
            )
            .route(
                "/graphql/ws",
                get(crate::graphql_subscriptions::handle_graphql_ws),
            )
    }
    #[cfg(not(feature = "graphql"))]
    {
        // Experimental / not wired up (issue #1484): no GraphQL routes are
        // registered unless the `graphql` feature is enabled.
        Router::new()
    }
}

fn build_cors(allowed_origins: &[String]) -> CorsLayer {
    let methods = [Method::GET, Method::POST];
    let allowed_headers = [
        axum::http::header::AUTHORIZATION,
        axum::http::header::CONTENT_TYPE,
        axum::http::header::HeaderName::from_static("x-api-key"),
        axum::http::header::HeaderName::from_static("x-request-id"),
        // Lets cross-origin SSE clients (e.g. the embeddable feed widget, #1111)
        // resume a stream after reconnecting.
        axum::http::header::HeaderName::from_static("last-event-id"),
    ];
    let exposed_headers = [axum::http::header::HeaderName::from_static("x-request-id")];
    let max_age = std::time::Duration::from_secs(86400);

    // Issue #1428: an empty allow-list means same-origin only. No
    // `Access-Control-Allow-Origin` header is emitted, so browsers block
    // cross-origin reads. The config layer decides whether `*` is permitted
    // (development mode or explicit ALLOW_WILDCARD_CORS=true); if it reaches
    // us here we honour it but warn loudly.
    if allowed_origins.iter().any(|o| o == "*") {
        tracing::warn!(
            "CORS is configured with a wildcard origin (*); any website can make \
             cross-origin requests. Set ALLOWED_ORIGINS to an explicit list in production."
        );
        return CorsLayer::new()
            .allow_origin(tower_http::cors::Any)
            .allow_methods(methods)
            .allow_headers(allowed_headers)
            .expose_headers(exposed_headers)
            .max_age(max_age);
    }

    let origins: Vec<HeaderValue> = allowed_origins
        .iter()
        .filter(|o| !o.trim().is_empty())
        .filter_map(|o| o.parse().ok())
        .collect();

    if origins.is_empty() {
        // Same-origin only: install no permissive CORS layer at all.
        return CorsLayer::new();
    }

    CorsLayer::new()
        .allow_origin(origins)
        .allow_methods(methods)
        .allow_headers(allowed_headers)
        .expose_headers(exposed_headers)
        .max_age(max_age)
        .vary([axum::http::header::ORIGIN])
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Request, StatusCode};
    use tower::ServiceExt;
    use tracing_subscriber::layer::SubscriberExt;

    /// Build a minimal router that sleeps for `delay_ms` and runs the metrics
    /// middleware with the given `threshold_ms`.
    fn slow_request_test_app(delay_ms: u64, threshold_ms: u64) -> Router {
        Router::new()
            .route(
                "/slow",
                get(move || async move {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    "ok"
                }),
            )
            .layer(axum::middleware::from_fn(
                move |req: axum::http::Request<Body>, next: axum::middleware::Next| async move {
                    let method = req.method().as_str().to_string();
                    let route = req
                        .extensions()
                        .get::<MatchedPath>()
                        .map(|p| p.as_str().to_string())
                        .unwrap_or_else(|| "<unknown>".to_string());
                    let request_id = req
                        .headers()
                        .get("x-request-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("unknown")
                        .to_owned();
                    let start = std::time::Instant::now();
                    let response = next.run(req).await;
                    let duration = start.elapsed();
                    let status = response.status().as_u16().to_string();
                    if duration.as_millis() as u64 > threshold_ms {
                        tracing::warn!(
                            method = %method,
                            path = %route,
                            status = %status,
                            duration_ms = duration.as_millis(),
                            request_id = %request_id,
                            "slow request"
                        );
                    }
                    response
                },
            ))
    }

    #[tokio::test]
    async fn slow_request_warn_is_emitted() {
        // Capture warn-level events.
        let (writer, output) = tracing_subscriber::fmt::TestWriter::new();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(writer)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = slow_request_test_app(20, 0); // threshold=0 → always warn
        app.oneshot(Request::builder().uri("/slow").body(Body::empty()).unwrap())
            .await
            .unwrap();

        let logs = output.into_string();
        assert!(
            logs.contains("slow request"),
            "expected 'slow request' warn, got: {logs}"
        );
    }

    #[tokio::test]
    async fn fast_request_no_warn() {
        let (writer, output) = tracing_subscriber::fmt::TestWriter::new();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(writer)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let app = slow_request_test_app(0, 60_000); // threshold=60s → never warn
        app.oneshot(Request::builder().uri("/slow").body(Body::empty()).unwrap())
            .await
            .unwrap();

        let logs = output.into_string();
        assert!(
            !logs.contains("slow request"),
            "unexpected 'slow request' warn: {logs}"
        );
    }

    #[tokio::test]
    async fn test_compression_header() {
        let pool = PgPool::connect_lazy("postgres://localhost/unused").unwrap();

        let api = Router::new().route("/large", axum::routing::get(|| async { "A".repeat(2000) }));

        let app = Router::new()
            .merge(api)
            .layer(tower_http::compression::CompressionLayer::new())
            .with_state(pool);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/large")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(
            response.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip"
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/large")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert!(response.headers().get(header::CONTENT_ENCODING).is_none());
    }

    /// Issue #961: responses smaller than the configured floor must bypass
    /// compression even when the client advertises gzip support, while
    /// large responses are still compressed.
    #[tokio::test]
    async fn compression_settings_bypass_small_responses() {
        std::env::set_var("COMPRESSION_MIN_SIZE_BYTES", "512");

        let settings = crate::compression_config::CompressionSettings::from_env();
        let app = Router::new()
            .route("/small", axum::routing::get(|| async { "ok" }))
            .route("/large", axum::routing::get(|| async { "A".repeat(2000) }))
            .layer(settings.layer());

        let small = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/small")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            small.headers().get(header::CONTENT_ENCODING).is_none(),
            "small responses must bypass compression"
        );

        let large = app
            .oneshot(
                Request::builder()
                    .uri("/large")
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            large.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip"
        );

        std::env::remove_var("COMPRESSION_MIN_SIZE_BYTES");
    }

    /// Build a minimal router with GovernorLayer using SmartIpKeyExtractor so tests
    /// can inject a fake IP via X-Forwarded-For without a real TCP connection.
    fn rate_limited_test_app(burst: u32) -> Router {
        let governor_conf = Arc::new(
            GovernorConfigBuilder::default()
                .per_millisecond(60_000u64 / u64::from(burst.max(1)))
                .burst_size(burst)
                .key_extractor(SmartIpKeyExtractor)
                .use_headers()
                .finish()
                .expect("invalid governor config"),
        );
        Router::new()
            .route("/test", get(|| async { "ok" }))
            .layer(GovernorLayer::new(governor_conf))
    }

    #[tokio::test]
    async fn rate_limit_returns_429_after_burst_exhausted() {
        let app = rate_limited_test_app(2);

        // First two requests (burst=2) should succeed.
        for _ in 0..2 {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri("/test")
                        .header("X-Forwarded-For", "1.2.3.4")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }

        // Third request must be rate-limited.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "1.2.3.4")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(
            resp.headers().contains_key("retry-after"),
            "expected Retry-After header on 429"
        );
        assert!(
            resp.headers().contains_key("x-ratelimit-limit"),
            "expected X-RateLimit-Limit header on 429"
        );
    }

    #[tokio::test]
    async fn rate_limit_different_ips_are_independent() {
        let app = rate_limited_test_app(1);

        // Exhaust the quota for IP A.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "10.0.0.1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // IP A is now rate-limited.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "10.0.0.1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

        // IP B still has quota.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "10.0.0.2")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    fn cors_test_app(origins: &[&str]) -> Router {
        let origins: Vec<String> = origins.iter().map(|s| s.to_string()).collect();
        let cors = build_cors(&origins);
        Router::new()
            .route("/test", get(|| async { "ok" }))
            .layer(cors)
    }

    /// Issue #1428: with no configured origins, cross-origin requests must not
    /// receive an `Access-Control-Allow-Origin` header.
    #[tokio::test]
    async fn empty_origins_emit_no_allow_origin_header() {
        let app = cors_test_app(&[]);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("Origin", "http://evil.example")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            resp.headers().get("access-control-allow-origin").is_none(),
            "empty allow-list must not emit Access-Control-Allow-Origin"
        );
    }

    #[tokio::test]
    async fn preflight_includes_max_age() {
        let app = cors_test_app(&["http://example.com"]);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/test")
                    .header("Origin", "http://example.com")
                    .header("Access-Control-Request-Method", "GET")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let max_age = resp
            .headers()
            .get("access-control-max-age")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert_eq!(max_age, "86400");
    }

    #[tokio::test]
    async fn preflight_exposes_x_request_id() {
        let app = cors_test_app(&["http://example.com"]);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("OPTIONS")
                    .uri("/test")
                    .header("Origin", "http://example.com")
                    .header("Access-Control-Request-Method", "GET")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let expose = resp
            .headers()
            .get("access-control-expose-headers")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            expose.to_lowercase().contains("x-request-id"),
            "expose headers: {expose}"
        );
    }

    // ── Issue #422: HEAD request support ─────────────────────────────────────

    #[tokio::test]
    async fn head_request_returns_200_no_body() {
        use crate::middleware::head_middleware;
        let app = Router::new()
            .route("/v1/events", get(|| async { "hello world" }))
            .layer(axum::middleware::from_fn(head_middleware));

        let resp = app
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body_bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body_bytes.is_empty(), "HEAD response body must be empty");
    }

    #[tokio::test]
    async fn head_request_content_length_matches_get() {
        use crate::middleware::head_middleware;
        let app = Router::new()
            .route("/v1/events", get(|| async { "hello world" }))
            .layer(axum::middleware::from_fn(head_middleware));

        let head_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/v1/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let get_resp = app
            .oneshot(
                Request::builder()
                    .uri("/v1/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        let get_body = axum::body::to_bytes(get_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let expected_len = get_body.len().to_string();

        let content_length = head_resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert_eq!(content_length, expected_len);
    }

    // ── Issue #424: machine-readable 429 JSON response ────────────────────────

    fn rate_limited_json_test_app(burst: u32) -> Router {
        let governor_conf = Arc::new(
            GovernorConfigBuilder::default()
                .per_millisecond(60_000u64 / u64::from(burst.max(1)))
                .burst_size(burst)
                .key_extractor(SmartIpKeyExtractor)
                .use_headers()
                .finish()
                .expect("invalid governor config"),
        );
        Router::new()
            .route("/test", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(
                |req: Request<Body>, next: axum::middleware::Next| async move {
                    let resp = next.run(req).await;
                    if resp.status() == axum::http::StatusCode::TOO_MANY_REQUESTS {
                        return rate_limit_json_response(resp);
                    }
                    resp
                },
            ))
            .layer(GovernorLayer::new(governor_conf))
    }

    #[tokio::test]
    async fn rate_limit_429_returns_json_error_response() {
        let app = rate_limited_json_test_app(1);

        // Exhaust burst.
        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "5.6.7.8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        // This request should be rate-limited.
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/test")
                    .header("X-Forwarded-For", "5.6.7.8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/json")
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).expect("body must be valid JSON");
        assert_eq!(v["code"], "RATE_LIMIT_EXCEEDED");
        assert!(v["error"].as_str().is_some());
        assert!(v["correlation_id"].as_str().is_some());
    }
}

/// Build a minimal HTTP router for `ROLE=indexer` pods.
///
/// Exposes only health probes (`/healthz/*`, `/health`) and the Prometheus
/// `/metrics` endpoint.  No API routes, no rate limiting, no auth middleware.
/// Kubernetes can still probe liveness/readiness and Prometheus can still
/// scrape metrics from indexer pods.
pub fn create_minimal_router(
    pool: sqlx::PgPool,
    health_state: std::sync::Arc<crate::config::HealthState>,
    indexer_state: std::sync::Arc<crate::config::IndexerState>,
    prometheus_handle: metrics_exporter_prometheus::PrometheusHandle,
    config: crate::config::Config,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    sse_ring_buf: std::sync::Arc<crate::sse_ring_buffer::SseRingBuffer>,
) -> Router {
    use axum::routing::get;
    use tokio::sync::broadcast;

    // A dummy broadcast sender — no SSE on indexer pods, but AppState requires it.
    let (event_tx, _) = broadcast::channel::<crate::models::SorobanEvent>(1);

    let read_pool = pool.clone();

    let contract_count_cache = moka::future::Cache::builder()
        .max_capacity(config.contract_count_cache_size)
        .time_to_live(std::time::Duration::from_secs(config.contract_count_cache_ttl_secs))
        .build();

    let stats_cache = moka::future::Cache::builder()
        .max_capacity(128)
        .time_to_live(std::time::Duration::from_secs(config.stats_cache_ttl_secs))
        .build();

    let query_result_cache = std::sync::Arc::new(
        moka::future::Cache::builder()
            .max_capacity(config.query_cache_max_capacity)
            .time_to_live(std::time::Duration::from_secs(config.query_cache_ttl_secs))
            .build(),
    );

    let abi_cache = crate::abi::AbiCache::new(
        config.abi_cache_max_entries,
        std::time::Duration::from_secs(config.abi_cache_ttl_secs),
    );

    let sse_connections_per_ip = std::sync::Arc::new(dashmap::DashMap::new());

    let crate::db_pool::PoolMonitors {
        stats: pool_stats,
        adaptive: adaptive_pool,
    } = crate::db_pool::monitors();

    // Initialize serialization cache with 5-second TTL (Issue #959)
    let serialization_cache = std::sync::Arc::new(
        crate::serialization_cache::SerializedEventCache::new(
            crate::serialization_cache::DEFAULT_MAX_CAPACITY,
            5, // 5 second TTL for hot events
        )
    );

    let config_reload = Arc::new(crate::config::ConfigReloadManager::new(
        std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()),
        config.rate_limit_per_minute,
        (config.sse_keepalive_interval_ms / 1000).max(1),
    ));

    let app_state = AppState {
        pool: pool.clone(),
        read_pool,
        health_state,
        indexer_state,
        prometheus_handle,
        event_tx,
        sse_keepalive_interval_ms: config.sse_keepalive_interval_ms,
        sse_connections: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        sse_max_connections: config.sse_max_connections,
        health_check_timeout_ms: config.health_check_timeout_ms,
        encryption_key: config.event_data_encryption_key,
        encryption_key_old: config.event_data_encryption_key_old,
        contract_count_cache,
        config: config.clone(),
        schema_validator: None,
        tenant_map: std::sync::Arc::new(std::collections::HashMap::new()),
        stats_cache,
        shutdown_rx,
        sse_connections_per_ip,
        super_admin_key_hash: None,
        abi_cache,
        sse_ring_buffer: sse_ring_buf,
        query_result_cache,
        anonymization_config: None,
        pool_stats,
        adaptive_pool,
        db: pool,
        circuit_breaker_manager: crate::webhook_circuit_breaker::CircuitBreakerManager::new(),
        bulk_export_manager: crate::bulk_export::BulkExportManager::new(),
        role: config.role.clone(),
        serialization_cache,
        config_reload,
    };

    Router::new()
        .route("/health", get(handlers::health))
        .route("/healthz/live", get(handlers::health_live))
        .route("/healthz/ready", get(handlers::health_ready))
        .route("/healthz/postgres", get(handlers::health_postgres))
        .route("/metrics", get(handlers::metrics))
        .with_state(app_state)
}
