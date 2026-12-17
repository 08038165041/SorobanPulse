use axum::extract::State;
use axum::Json;
use serde::Serialize;
use sqlx::PgPool;

use crate::state::AppState;

/// Embedded build information captured at compile time by `build.rs`.
const GIT_SHA: &str = env!("GIT_SHA");
const BUILD_TIMESTAMP: &str = env!("BUILD_TIMESTAMP");
const RUSTC_VERSION: &str = env!("RUSTC_VERSION");
const ENABLED_FEATURES: &str = env!("ENABLED_FEATURES");

#[derive(Debug, Serialize)]
pub struct MetaResponse {
    pub name: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct BuildInfoResponse {
    pub version: &'static str,
    pub git_sha: &'static str,
    pub build_timestamp: &'static str,
    pub rustc_version: &'static str,
    pub features: Vec<&'static str>,
    pub subsystems: Vec<&'static str>,
    pub schema_version: Option<i64>,
    pub rpc_network: Option<String>,
}

/// Returns the build summary used by both the `/v1/meta/build` endpoint and
/// the startup log line.
pub fn build_summary(state: &AppState) -> BuildInfoResponse {
    BuildInfoResponse {
        version: env!("CARGO_PKG_VERSION"),
        git_sha: GIT_SHA,
        build_timestamp: BUILD_TIMESTAMP,
        rustc_version: RUSTC_VERSION,
        features: enabled_features(),
        subsystems: enabled_subsystems(state),
        schema_version: None,
        rpc_network: state.config.rpc_network.clone(),
    }
}

fn enabled_features() -> Vec<&'static str> {
    ENABLED_FEATURES
        .split(',')
        .map(str::trim)
        .filter(|f| !f.is_empty())
        .collect()
}

fn enabled_subsystems(state: &AppState) -> Vec<&'static str> {
    let mut subsystems = Vec::new();
    if state.config.enable_webhooks {
        subsystems.push("webhooks");
    }
    if state.config.enable_metrics {
        subsystems.push("metrics");
    }
    if state.config.enable_indexer {
        subsystems.push("indexer");
    }
    subsystems
}

/// `GET /v1/meta` — public, minimal metadata.
pub async fn get_meta() -> Json<MetaResponse> {
    Json(MetaResponse {
        name: env!("CARGO_PKG_NAME"),
        version: env!("CARGO_PKG_VERSION"),
    })
}

/// `GET /v1/meta/build` — admin-only build information.
pub async fn get_build_info(State(state): State<AppState>) -> Json<BuildInfoResponse> {
    let mut info = build_summary(&state);
    info.schema_version = latest_migration_version(&state.db).await;
    Json(info)
}

async fn latest_migration_version(pool: &PgPool) -> Option<i64> {
    sqlx::query_scalar::<_, i64>("SELECT MAX(version) FROM _sqlx_migrations WHERE success = true")
        .fetch_one(pool)
        .await
        .ok()
}

/// Emits the build summary at startup so operators can see exactly what is
/// running without hitting the API.
pub fn log_build_summary(state: &AppState) {
    let info = build_summary(state);
    tracing::info!(
        version = info.version,
        git_sha = info.git_sha,
        build_timestamp = info.build_timestamp,
        rustc_version = info.rustc_version,
        features = ?info.features,
        subsystems = ?info.subsystems,
        rpc_network = ?info.rpc_network,
        "soroban-pulse build info"
    );
}
