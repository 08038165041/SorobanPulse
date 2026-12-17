// Issue #1246: a panic in production is a silent availability incident.
#![deny(clippy::unwrap_used, clippy::expect_used)]

//! Soroban Pulse entry point. All wiring lives in `soroban_pulse::app` (#1346).

use soroban_pulse::app::{self, AppBuilder};

const GIT_SHA: &str = env!("GIT_SHA");
const BUILD_TIMESTAMP: &str = env!("BUILD_TIMESTAMP");
const RUSTC_VERSION: &str = env!("RUSTC_VERSION");
const ENABLED_FEATURES: &str = env!("ENABLED_FEATURES");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    app::init_telemetry()?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        git_sha = GIT_SHA,
        build_timestamp = BUILD_TIMESTAMP,
        rustc_version = RUSTC_VERSION,
        features = ENABLED_FEATURES,
        "soroban-pulse build info"
    );
    let app = AppBuilder::new().build().await?;
    app.serve().await?;
    app::shutdown_telemetry();
    Ok(())
}
