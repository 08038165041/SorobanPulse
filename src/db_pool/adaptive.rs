//! Adaptive pool tuning (Issue #817; moved under `db_pool` by #1244).
//!
//! Implements adaptive pool sizing, advanced metrics, connection health checks,
//! leak detection, and a runtime configuration API for the database connection pool.
//!
//! ## Architecture
//!
//! The adaptive tuner runs as a background task and maintains a sliding window of
//! utilization samples. Based on observed patterns it calculates recommended
//! min/max connection counts and emits those as metrics + log advice so operators
//! can hot-reload config without restarting the service.
//!
//! ## Metrics emitted
//! | Name | Kind | Description |
//! |------|------|-------------|
//! | `soroban_pulse_db_pool_acquire_timeout_total` | Counter | Acquisition timeouts |
//! | `soroban_pulse_db_pool_health_check_failures_total` | Counter | Failed keepalive pings |
//! | `soroban_pulse_db_pool_stale_connections_total` | Counter | Idle connections flagged stale |
//! | `soroban_pulse_db_pool_adaptive_target_min` | Gauge | Recommended min_connections |
//! | `soroban_pulse_db_pool_adaptive_target_max` | Gauge | Recommended max_connections |
//!
//! Queue depth is reported by [`super::monitor`] as `soroban_pulse_db_pool_queue_depth`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tokio::sync::watch;
use tracing::{debug, info, warn};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Maximum number of utilization samples held in the sliding window.
const WINDOW_SIZE: usize = 60;

/// Fraction of the window that must be above the high-water mark before
/// the tuner recommends increasing max_connections.
const SCALE_UP_FRACTION: f64 = 0.7;

/// Fraction of the window that must be below the low-water mark before
/// the tuner recommends reducing min_connections.
const SCALE_DOWN_FRACTION: f64 = 0.8;

/// Utilization high-water mark for scale-up decisions.
const HIGH_WATER: f64 = 0.75;

/// Utilization low-water mark for scale-down decisions.
const LOW_WATER: f64 = 0.25;

// ---------------------------------------------------------------------------
// Runtime config (hot-reloadable)
// ---------------------------------------------------------------------------

/// Runtime-mutable pool configuration. Changes take effect on the next tuning
/// cycle without restarting the process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdaptivePoolConfig {
    /// Maximum connections ceiling the tuner may recommend.
    pub max_connections_ceiling: u32,
    /// Minimum connections floor the tuner may recommend.
    pub min_connections_floor: u32,
    /// Enable automatic advisory logging of tuning recommendations.
    pub adaptive_enabled: bool,
    /// Enable periodic connection health checks.
    pub health_checks_enabled: bool,
    /// Interval between health checks.
    pub health_check_interval_secs: u64,
    /// Age (seconds) above which an idle connection is considered stale.
    pub stale_connection_age_secs: u64,
    /// Sampling interval.
    pub sample_interval_secs: u64,
    /// Enable A/B configuration testing (records both configs in metrics).
    pub ab_testing_enabled: bool,
    /// Label for the current configuration variant (used in A/B metrics).
    pub config_variant: String,
    /// Configuration version for rollback tracking.
    pub config_version: u32,
}

impl Default for AdaptivePoolConfig {
    fn default() -> Self {
        Self {
            max_connections_ceiling: 200,
            min_connections_floor: 1,
            adaptive_enabled: true,
            health_checks_enabled: true,
            health_check_interval_secs: 30,
            stale_connection_age_secs: 600,
            sample_interval_secs: 15,
            ab_testing_enabled: false,
            config_variant: "default".to_string(),
            config_version: 1,
        }
    }
}

impl AdaptivePoolConfig {
    /// Validate untrusted runtime configuration before applying it.
    pub fn validate(&self) -> Result<(), String> {
        if self.min_connections_floor == 0 {
            return Err("min_connections_floor must be at least 1".to_string());
        }
        if self.max_connections_ceiling < self.min_connections_floor {
            return Err(format!(
                "max_connections_ceiling ({}) must be >= min_connections_floor ({})",
                self.max_connections_ceiling, self.min_connections_floor
            ));
        }
        if self.max_connections_ceiling > 10_000 {
            return Err("max_connections_ceiling must not exceed 10000".to_string());
        }
        if self.sample_interval_secs == 0 {
            return Err("sample_interval_secs must be at least 1".to_string());
        }
        if self.health_check_interval_secs == 0 {
            return Err("health_check_interval_secs must be at least 1".to_string());
        }
        if self.stale_connection_age_secs == 0 {
            return Err("stale_connection_age_secs must be at least 1".to_string());
        }
        let variant = self.config_variant.trim();
        if variant.is_empty() || variant.len() > 64 {
            return Err("config_variant must be between 1 and 64 characters".to_string());
        }
        if !variant
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(
                "config_variant may only contain ASCII letters, digits, '-', '_', and '.'"
                    .to_string(),
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Advanced metrics counters
// ---------------------------------------------------------------------------

/// Atomic counters for advanced pool metrics.
#[derive(Debug, Default)]
pub struct AdvancedPoolCounters {
    /// Total connection acquisition timeouts.
    pub acquire_timeouts: AtomicU64,
    /// Total failed health-check pings.
    pub health_check_failures: AtomicU64,
    /// Total stale connections cleaned up.
    pub stale_cleaned: AtomicU64,
    /// Sum of acquire latencies in microseconds (for average calculation).
    pub acquire_latency_sum_us: AtomicU64,
    /// Number of acquire latency samples.
    pub acquire_latency_count: AtomicU64,
    /// Peak queue depth seen.
    pub peak_queue_depth: AtomicU64,
}

impl AdvancedPoolCounters {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Record a successful connection acquisition with its latency.
    pub fn record_acquire(&self, latency: Duration) {
        let us = latency.as_micros() as u64;
        self.acquire_latency_sum_us.fetch_add(us, Ordering::Relaxed);
        self.acquire_latency_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Record an acquisition timeout.
    pub fn record_timeout(&self) {
        self.acquire_timeouts.fetch_add(1, Ordering::Relaxed);
        crate::metrics::record_pool_acquire_timeout();
    }

    /// Record a health-check failure.
    pub fn record_health_failure(&self) {
        self.health_check_failures.fetch_add(1, Ordering::Relaxed);
        crate::metrics::record_pool_health_check_failure();
    }

    /// Record a stale connection cleanup.
    pub fn record_stale_cleaned(&self) {
        self.stale_cleaned.fetch_add(1, Ordering::Relaxed);
    }

    /// Update peak queue depth if current is higher.
    pub fn update_queue_depth(&self, depth: u64) {
        let _ = self
            .peak_queue_depth
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |prev| {
                if depth > prev { Some(depth) } else { None }
            });
    }

    /// Average acquire latency in milliseconds.
    pub fn avg_acquire_latency_ms(&self) -> f64 {
        let count = self.acquire_latency_count.load(Ordering::Relaxed);
        if count == 0 {
            return 0.0;
        }
        let sum_us = self.acquire_latency_sum_us.load(Ordering::Relaxed);
        (sum_us as f64 / count as f64) / 1000.0
    }
}

// ---------------------------------------------------------------------------
// Utilization sliding window
// ---------------------------------------------------------------------------

/// A fixed-size sliding window of utilization samples used for adaptive scaling decisions.
#[derive(Debug)]
struct UtilizationWindow {
    samples: VecDeque<f64>,
    capacity: usize,
}

impl UtilizationWindow {
    fn new(capacity: usize) -> Self {
        Self {
            samples: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn push(&mut self, sample: f64) {
        if self.samples.len() >= self.capacity {
            self.samples.pop_front();
        }
        self.samples.push_back(sample);
    }

    fn fraction_above(&self, threshold: f64) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        let above = self.samples.iter().filter(|&&s| s >= threshold).count();
        above as f64 / self.samples.len() as f64
    }

    fn fraction_below(&self, threshold: f64) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        let below = self.samples.iter().filter(|&&s| s < threshold).count();
        below as f64 / self.samples.len() as f64
    }

    fn average(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        self.samples.iter().sum::<f64>() / self.samples.len() as f64
    }

    fn is_full(&self) -> bool {
        self.samples.len() >= self.capacity
    }

    fn standard_deviation(&self) -> f64 {
        if self.samples.len() < 2 {
            return 0.0;
        }
        let avg = self.average();
        let variance = self.samples
            .iter()
            .map(|s| (s - avg).powi(2))
            .sum::<f64>() / (self.samples.len() - 1) as f64;
        variance.sqrt()
    }
}

// ---------------------------------------------------------------------------
// Predictive load analysis
// ---------------------------------------------------------------------------

/// Prediction model using exponential smoothing for connection demand forecasting
#[derive(Debug, Clone)]
struct DemandPredictor {
    /// Exponential smoothing factor (0.1-0.3 typical, higher = more responsive)
    alpha: f64,
    /// Last observed utilization
    last_observation: f64,
    /// Exponentially smoothed level
    level: f64,
    /// Exponentially smoothed trend
    trend: f64,
    /// Trend smoothing factor
    beta: f64,
}

impl DemandPredictor {
    fn new() -> Self {
        Self {
            alpha: 0.2,
            last_observation: 0.0,
            level: 0.0,
            trend: 0.0,
            beta: 0.1,
        }
    }

    /// Update the predictor with a new observation and return predicted next utilization
    fn update(&mut self, observation: f64) -> f64 {
        self.last_observation = observation;

        // Update level
        let new_level = self.alpha * observation + (1.0 - self.alpha) * (self.level + self.trend);
        let new_trend =
            self.beta * (new_level - self.level) + (1.0 - self.beta) * self.trend;

        self.level = new_level;
        self.trend = new_trend;

        // Predict next value
        self.level + self.trend
    }

    /// Get the current prediction for 1 step ahead
    fn predict(&self) -> f64 {
        (self.level + self.trend).min(1.0).max(0.0)
    }
}

// ---------------------------------------------------------------------------
// Adaptive tuner state
// ---------------------------------------------------------------------------

/// Action chosen by the adaptive pool tuner on a given cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TuningAction {
    /// Sliding window has not yet reached full capacity.
    WarmingUp,
    /// Adaptive tuning is disabled in the active configuration.
    Disabled,
    /// Utilization is within normal operating bounds; no change recommended.
    Hold,
    /// Sustained high utilization triggered a scale-up recommendation.
    ScaleUp,
    /// Sustained low utilization triggered a scale-down recommendation.
    ScaleDown,
}

/// Structured, deterministic explanation of why a [`TuningSnapshot`] reached
/// its recommendation. Enables operators to audit decisions and replay inputs
/// offline to reproduce identical outcomes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TuningExplanation {
    /// Categorical decision taken on this cycle.
    pub action: TuningAction,
    /// Human-readable rationale for the decision.
    pub reason: String,
    /// Number of utilization samples currently in the sliding window.
    pub window_samples: usize,
    /// Required sliding-window capacity before scaling activates.
    pub window_capacity: usize,
    /// Fraction of samples at or above `high_water_threshold`.
    pub fraction_above_high_water: f64,
    /// Fraction of samples strictly below `low_water_threshold`.
    pub fraction_below_low_water: f64,
    /// High-water utilization threshold applied.
    pub high_water_threshold: f64,
    /// Low-water utilization threshold applied.
    pub low_water_threshold: f64,
    /// Window fraction threshold required to trigger scale-up.
    pub scale_up_fraction_threshold: f64,
    /// Window fraction threshold required to trigger scale-down.
    pub scale_down_fraction_threshold: f64,
    /// Whether the target recommendation was clamped by `min_connections_floor`
    /// or `max_connections_ceiling`.
    pub clamped_by_bound: bool,
    /// Deterministic SHA-256 hex digest of the canonical inputs, config bounds,
    /// and resulting decision for reproducibility verification.
    pub inputs_digest: String,
}

/// Snapshot produced by the adaptive tuner on each cycle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TuningSnapshot {
    /// Current recommended minimum connections.
    pub recommended_min: u32,
    /// Current recommended maximum connections.
    pub recommended_max: u32,
    /// Average utilization over the sliding window.
    pub avg_utilization: f64,
    /// Whether scale-up is advised.
    pub scale_up_advised: bool,
    /// Whether scale-down is advised.
    pub scale_down_advised: bool,
    /// Current configuration version.
    pub config_version: u32,
    /// Unix timestamp (seconds) of this snapshot.
    pub timestamp_secs: u64,
    /// Predicted next utilization (ML-based forecast)
    pub predicted_utilization: f64,
    /// Standard deviation of recent utilization samples
    pub utilization_std_dev: f64,
    /// Explainable and reproducible decision metadata for this cycle.
    pub explanation: TuningExplanation,
}

/// Deterministic, side-effect-free adaptive tuning state machine.
///
/// Both the live background monitor ([`spawn_adaptive_monitor`]) and offline
/// replay ([`AdaptiveTunerEngine::replay`]) execute through [`Self::step`],
/// guaranteeing that identical utilization sequences and configurations produce
/// identical recommendations, explanations, and input digests.
#[derive(Debug)]
pub struct AdaptiveTunerEngine {
    window: UtilizationWindow,
    demand_predictor: DemandPredictor,
    recommended_min: u32,
    recommended_max: u32,
}

impl AdaptiveTunerEngine {
    /// Create a new engine with the default production sliding window size.
    pub fn new(current_min: u32, current_max: u32) -> Self {
        Self::with_window_size(current_min, current_max, WINDOW_SIZE)
    }

    /// Create a new engine with a custom sliding window capacity (clamped to >= 1).
    pub fn with_window_size(current_min: u32, current_max: u32, window_size: usize) -> Self {
        Self {
            window: UtilizationWindow::new(window_size.max(1)),
            demand_predictor: DemandPredictor::new(),
            recommended_min: current_min,
            recommended_max: current_max,
        }
    }

    /// Advance the tuner by one utilization observation and return an
    /// explainable [`TuningSnapshot`].
    ///
    /// Non-finite samples are treated as `0.0`; out-of-range values are clamped
    /// to `[0.0, 1.0]`.
    pub fn step(
        &mut self,
        raw_utilization: f64,
        config: &AdaptivePoolConfig,
        timestamp_secs: u64,
    ) -> TuningSnapshot {
        let utilization = if raw_utilization.is_finite() {
            raw_utilization.clamp(0.0, 1.0)
        } else {
            0.0
        };

        self.window.push(utilization);

        let avg_util = self.window.average();
        let frac_above = self.window.fraction_above(HIGH_WATER);
        let frac_below = self.window.fraction_below(LOW_WATER);
        let window_samples = self.window.samples.len();
        let window_capacity = self.window.capacity;
        let is_full = self.window.is_full();

        let scale_up = config.adaptive_enabled && is_full && frac_above >= SCALE_UP_FRACTION;
        let scale_down = config.adaptive_enabled && is_full && frac_below >= SCALE_DOWN_FRACTION;

        let mut clamped_by_bound = false;
        let (action, reason) = if !config.adaptive_enabled {
            (
                TuningAction::Disabled,
                "adaptive tuning is disabled in runtime configuration".to_string(),
            )
        } else if !is_full {
            (
                TuningAction::WarmingUp,
                format!(
                    "sliding window warming up ({window_samples}/{window_capacity} samples collected)"
                ),
            )
        } else if scale_up {
            let prev_max = self.recommended_max;
            let uncapped = (prev_max as f64 * 1.25).ceil() as u32;
            let new_max = uncapped.min(config.max_connections_ceiling);
            clamped_by_bound = uncapped > config.max_connections_ceiling;
            if new_max > prev_max {
                self.recommended_max = new_max;
                (
                    TuningAction::ScaleUp,
                    format!(
                        "scale-up triggered: {:.1}% of window >= {:.1}% high-water mark (threshold {:.1}%), recommended_max raised {} -> {}{}",
                        frac_above * 100.0,
                        HIGH_WATER * 100.0,
                        SCALE_UP_FRACTION * 100.0,
                        prev_max,
                        new_max,
                        if clamped_by_bound {
                            format!(" (clamped at ceiling {})", config.max_connections_ceiling)
                        } else {
                            String::new()
                        }
                    ),
                )
            } else {
                clamped_by_bound = true;
                (
                    TuningAction::ScaleUp,
                    format!(
                        "scale-up condition met ({:.1}% >= {:.1}%) but recommended_max is already at ceiling {}",
                        frac_above * 100.0,
                        SCALE_UP_FRACTION * 100.0,
                        config.max_connections_ceiling
                    ),
                )
            }
        } else if scale_down {
            let prev_min = self.recommended_min;
            let uncapped = (prev_min as f64 * 0.75).floor() as u32;
            let new_min = uncapped.max(config.min_connections_floor);
            clamped_by_bound = uncapped < config.min_connections_floor;
            if new_min < prev_min {
                self.recommended_min = new_min;
                (
                    TuningAction::ScaleDown,
                    format!(
                        "scale-down triggered: {:.1}% of window < {:.1}% low-water mark (threshold {:.1}%), recommended_min lowered {} -> {}{}",
                        frac_below * 100.0,
                        LOW_WATER * 100.0,
                        SCALE_DOWN_FRACTION * 100.0,
                        prev_min,
                        new_min,
                        if clamped_by_bound {
                            format!(" (clamped at floor {})", config.min_connections_floor)
                        } else {
                            String::new()
                        }
                    ),
                )
            } else {
                clamped_by_bound = true;
                (
                    TuningAction::ScaleDown,
                    format!(
                        "scale-down condition met ({:.1}% >= {:.1}%) but recommended_min is already at floor {}",
                        frac_below * 100.0,
                        SCALE_DOWN_FRACTION * 100.0,
                        config.min_connections_floor
                    ),
                )
            }
        } else {
            (
                TuningAction::Hold,
                format!(
                    "steady utilization (avg {:.1}%, {:.1}% above high-water, {:.1}% below low-water); keeping min={}, max={}",
                    avg_util * 100.0,
                    frac_above * 100.0,
                    frac_below * 100.0,
                    self.recommended_min,
                    self.recommended_max
                ),
            )
        };

        let predicted_util = self.demand_predictor.update(utilization);
        let std_dev = self.window.standard_deviation();

        let inputs_digest = Self::compute_inputs_digest(
            utilization,
            window_samples,
            window_capacity,
            avg_util,
            frac_above,
            frac_below,
            config,
            action,
            self.recommended_min,
            self.recommended_max,
        );

        TuningSnapshot {
            recommended_min: self.recommended_min,
            recommended_max: self.recommended_max,
            avg_utilization: avg_util,
            scale_up_advised: scale_up,
            scale_down_advised: scale_down,
            config_version: config.config_version,
            timestamp_secs,
            predicted_utilization: predicted_util,
            utilization_std_dev: std_dev,
            explanation: TuningExplanation {
                action,
                reason,
                window_samples,
                window_capacity,
                fraction_above_high_water: frac_above,
                fraction_below_low_water: frac_below,
                high_water_threshold: HIGH_WATER,
                low_water_threshold: LOW_WATER,
                scale_up_fraction_threshold: SCALE_UP_FRACTION,
                scale_down_fraction_threshold: SCALE_DOWN_FRACTION,
                clamped_by_bound,
                inputs_digest,
            },
        }
    }

    /// Deterministically replay a sequence of utilization samples using a fixed
    /// configuration and starting timestamp. Each sample advances the timestamp
    /// by `config.sample_interval_secs.max(1)`.
    pub fn replay(
        samples: &[f64],
        config: &AdaptivePoolConfig,
        current_min: u32,
        current_max: u32,
        start_timestamp_secs: u64,
    ) -> Vec<TuningSnapshot> {
        let mut engine = Self::new(current_min, current_max);
        let step_secs = config.sample_interval_secs.max(1);
        samples
            .iter()
            .enumerate()
            .map(|(idx, &sample)| {
                let ts = start_timestamp_secs.saturating_add((idx as u64).saturating_mul(step_secs));
                engine.step(sample, config, ts)
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_inputs_digest(
        utilization: f64,
        window_samples: usize,
        window_capacity: usize,
        avg_util: f64,
        frac_above: f64,
        frac_below: f64,
        config: &AdaptivePoolConfig,
        action: TuningAction,
        recommended_min: u32,
        recommended_max: u32,
    ) -> String {
        let mut hasher = Sha256::new();
        let canonical = format!(
            "v1|u={:.6}|n={}/{}|avg={:.6}|hi={:.6}|lo={:.6}|en={}|floor={}|ceil={}|cv={}|var={}|act={:?}|rmin={}|rmax={}",
            utilization,
            window_samples,
            window_capacity,
            avg_util,
            frac_above,
            frac_below,
            config.adaptive_enabled,
            config.min_connections_floor,
            config.max_connections_ceiling,
            config.config_version,
            config.config_variant,
            action,
            recommended_min,
            recommended_max,
        );
        hasher.update(canonical.as_bytes());
        hex::encode(hasher.finalize())
    }
}

/// Shared adaptive tuner state, accessible from HTTP handlers.
#[derive(Debug)]
pub struct AdaptiveTunerState {
    /// Latest tuning snapshot. `None` until first cycle completes.
    pub latest_snapshot: RwLock<Option<TuningSnapshot>>,
    /// Advanced counters.
    pub counters: Arc<AdvancedPoolCounters>,
    /// Runtime config sender — write a new config to hot-reload.
    pub config_tx: watch::Sender<AdaptivePoolConfig>,
    /// Config history for rollback (up to 5 versions).
    config_history: RwLock<VecDeque<AdaptivePoolConfig>>,
}

impl AdaptiveTunerState {
    /// Tuner state with no background task attached — for routers built
    /// without [`super::DbPool::init`] (e.g. tests). Config updates are still
    /// stored and readable; there is simply no tuner consuming them.
    pub fn detached(config: AdaptivePoolConfig) -> Arc<Self> {
        Self::new(AdvancedPoolCounters::new(), config).0
    }

    fn new(
        counters: Arc<AdvancedPoolCounters>,
        config: AdaptivePoolConfig,
    ) -> (Arc<Self>, watch::Receiver<AdaptivePoolConfig>) {
        let (tx, rx) = watch::channel(config);
        let state = Arc::new(Self {
            latest_snapshot: RwLock::new(None),
            counters,
            config_tx: tx,
            config_history: RwLock::new(VecDeque::with_capacity(5)),
        });
        (state, rx)
    }

    /// Apply a new runtime configuration (hot-reload). Validates untrusted
    /// inputs first, then saves current config to history before applying so it
    /// can be rolled back.
    pub fn apply_config(&self, new_config: AdaptivePoolConfig) -> Result<(), String> {
        new_config.validate()?;
        // Save current to history.
        {
            let current = self.config_tx.borrow().clone();
            let mut history = self
                .config_history
                .write()
                .map_err(|e| format!("lock poisoned: {e}"))?;
            if history.len() >= 5 {
                history.pop_front();
            }
            history.push_back(current);
        }
        // `send_replace` stores the value even when the tuner task is not
        // running (detached state), unlike `send`.
        self.config_tx.send_replace(new_config);
        Ok(())
    }

    /// Roll back to the previous configuration version.
    pub fn rollback(&self) -> Result<AdaptivePoolConfig, String> {
        let prev = {
            let mut history = self
                .config_history
                .write()
                .map_err(|e| format!("lock poisoned: {e}"))?;
            history
                .pop_back()
                .ok_or_else(|| "no previous configuration to roll back to".to_string())?
        };
        self.config_tx.send_replace(prev.clone());
        Ok(prev)
    }

    /// Return the current runtime configuration.
    pub fn current_config(&self) -> AdaptivePoolConfig {
        self.config_tx.borrow().clone()
    }

    /// Return the latest tuning snapshot, if available.
    pub fn latest_snapshot(&self) -> Option<TuningSnapshot> {
        self.latest_snapshot.read().ok()?.clone()
    }

    fn store_snapshot(&self, snapshot: TuningSnapshot) {
        if let Ok(mut guard) = self.latest_snapshot.write() {
            *guard = Some(snapshot);
        }
    }
}

// ---------------------------------------------------------------------------
// Spawn adaptive monitor
// ---------------------------------------------------------------------------

/// Spawn the adaptive pool monitor background task.
///
/// Returns an `Arc<AdaptiveTunerState>` that handlers can use to query the
/// latest tuning recommendation and to hot-reload configuration at runtime.
pub fn spawn_adaptive_monitor(
    pool: PgPool,
    initial_config: AdaptivePoolConfig,
    current_max: u32,
    current_min: u32,
) -> Arc<AdaptiveTunerState> {
    let counters = AdvancedPoolCounters::new();
    let (state, mut config_rx) = AdaptiveTunerState::new(Arc::clone(&counters), initial_config);
    let state_clone = Arc::clone(&state);

    tokio::spawn(async move {
        let mut engine = AdaptiveTunerEngine::new(current_min, current_max);
        let mut last_health_check = Instant::now();

        loop {
            // Reload config if it has changed.
            let config = config_rx.borrow().clone();
            let interval = Duration::from_secs(config.sample_interval_secs.max(1));

            tokio::time::sleep(interval).await;

            // Re-borrow after sleeping (might have changed).
            let config = config_rx.borrow_and_update().clone();

            // --- Sample pool utilization ----------------------------------------
            let size = pool.size();
            let idle = pool.num_idle();
            let active = size.saturating_sub(idle as u32);
            let utilization = if current_max > 0 {
                active as f64 / current_max as f64
            } else {
                0.0
            };

            // Approximate queue depth as connections beyond idle but approaching max.
            let queue_depth = if active as f64 > current_max as f64 * 0.9 {
                (active as f64 - current_max as f64 * 0.9).max(0.0) as u64
            } else {
                0
            };
            counters.update_queue_depth(queue_depth);

            // --- Health checks ---------------------------------------------------
            if config.health_checks_enabled
                && last_health_check.elapsed()
                    >= Duration::from_secs(config.health_check_interval_secs)
            {
                last_health_check = Instant::now();
                match sqlx::query("SELECT 1").execute(&pool).await {
                    Ok(_) => {
                        debug!("Pool health check passed");
                    }
                    Err(e) => {
                        counters.record_health_failure();
                        warn!(error = %e, "Pool health check failed — connection may be stale");
                    }
                }
            }

            // --- Stale connection tracking (advisory) ----------------------------
            // SQLx recycles connections automatically, but we track the configured
            // idle timeout as a proxy for stale connection detection.
            let since_epoch = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or(Duration::ZERO);
            // A proxy: if pool has more idle connections than min and they've been
            // idle for longer than the threshold, count them as "potentially stale".
            if idle as u32 > current_min
                && since_epoch.as_secs() % config.stale_connection_age_secs.max(1) < interval.as_secs()
            {
                let stale_estimate = idle as u32 - current_min;
                if stale_estimate > 0 {
                    counters
                        .stale_cleaned
                        .fetch_add(stale_estimate as u64, Ordering::Relaxed);
                    crate::metrics::record_pool_stale_connections(u64::from(stale_estimate));
                    debug!(
                        stale_estimate,
                        "Pool stale connection advisory: {} connections may benefit from cleanup",
                        stale_estimate
                    );
                }
            }

            // --- Deterministic adaptive sizing & snapshot ------------------------
            let prev_max = engine.recommended_max;
            let prev_min = engine.recommended_min;
            let snapshot = engine.step(utilization, &config, since_epoch.as_secs());

            if snapshot.explanation.action == TuningAction::ScaleUp
                && snapshot.recommended_max > prev_max
            {
                warn!(
                    recommended_max = snapshot.recommended_max,
                    avg_utilization = format!("{:.1}%", snapshot.avg_utilization * 100.0),
                    config_variant = %config.config_variant,
                    reason = %snapshot.explanation.reason,
                    inputs_digest = %snapshot.explanation.inputs_digest,
                    "Adaptive tuner: scale-up recommended — restart with DB_MAX_CONNECTIONS={}",
                    snapshot.recommended_max
                );
            } else if snapshot.explanation.action == TuningAction::ScaleDown
                && snapshot.recommended_min < prev_min
            {
                info!(
                    recommended_min = snapshot.recommended_min,
                    avg_utilization = format!("{:.1}%", snapshot.avg_utilization * 100.0),
                    config_variant = %config.config_variant,
                    reason = %snapshot.explanation.reason,
                    inputs_digest = %snapshot.explanation.inputs_digest,
                    "Adaptive tuner: scale-down recommended — restart with DB_MIN_CONNECTIONS={}",
                    snapshot.recommended_min
                );
            }

            let recommended_min = snapshot.recommended_min;
            let recommended_max = snapshot.recommended_max;
            let avg_util = snapshot.avg_utilization;
            state_clone.store_snapshot(snapshot);
            crate::metrics::update_pool_adaptive_targets(recommended_min, recommended_max);

            debug!(
                utilization = format!("{:.1}%", utilization * 100.0),
                avg_utilization = format!("{:.1}%", avg_util * 100.0),
                recommended_min,
                recommended_max,
                "Adaptive pool tuner cycle complete"
            );
        }
    });

    state
}

// ---------------------------------------------------------------------------
// Acquire with timeout tracking
// ---------------------------------------------------------------------------

/// Acquire a pool connection, recording latency and timeout events.
///
/// Returns the connection on success, or an error if the pool times out.
/// Use this wrapper in background workers where detailed latency attribution
/// is needed.
pub async fn acquire_with_tracking(
    pool: &PgPool,
    counters: &Arc<AdvancedPoolCounters>,
    timeout: Duration,
) -> Result<sqlx::pool::PoolConnection<sqlx::Postgres>, sqlx::Error> {
    let start = Instant::now();
    let result = tokio::time::timeout(timeout, pool.acquire()).await;

    match result {
        Ok(Ok(conn)) => {
            counters.record_acquire(start.elapsed());
            Ok(conn)
        }
        Ok(Err(e)) => {
            counters.record_acquire(start.elapsed());
            Err(e)
        }
        Err(_elapsed) => {
            counters.record_timeout();
            Err(sqlx::Error::PoolTimedOut)
        }
    }
}

// ---------------------------------------------------------------------------
// API response types
// ---------------------------------------------------------------------------

/// Response body for `GET /v1/admin/pool-config/adaptive`.
#[derive(Debug, Serialize)]
pub struct AdaptivePoolStatus {
    pub latest_snapshot: Option<TuningSnapshot>,
    pub current_config: AdaptivePoolConfig,
    pub acquire_timeouts_total: u64,
    pub health_check_failures_total: u64,
    pub stale_cleaned_total: u64,
    pub avg_acquire_latency_ms: f64,
    pub peak_queue_depth: u64,
}

impl AdaptivePoolStatus {
    pub fn from_state(state: &AdaptiveTunerState) -> Self {
        let c = &state.counters;
        Self {
            latest_snapshot: state.latest_snapshot(),
            current_config: state.current_config(),
            acquire_timeouts_total: c.acquire_timeouts.load(Ordering::Relaxed),
            health_check_failures_total: c.health_check_failures.load(Ordering::Relaxed),
            stale_cleaned_total: c.stale_cleaned.load(Ordering::Relaxed),
            avg_acquire_latency_ms: c.avg_acquire_latency_ms(),
            peak_queue_depth: c.peak_queue_depth.load(Ordering::Relaxed),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utilization_window_fraction_above() {
        let mut w = UtilizationWindow::new(10);
        for v in [0.1, 0.2, 0.8, 0.9, 0.95] {
            w.push(v);
        }
        // 3 of 5 samples (0.8, 0.9, 0.95) are >= 0.75
        assert!((w.fraction_above(0.75) - 0.6).abs() < 0.01);
    }

    #[test]
    fn utilization_window_fraction_below() {
        let mut w = UtilizationWindow::new(10);
        for v in [0.1, 0.2, 0.3, 0.8, 0.9] {
            w.push(v);
        }
        // 3 of 5 (0.1, 0.2, 0.3) are below 0.4
        assert!((w.fraction_below(0.4) - 0.6).abs() < 0.01);
    }

    #[test]
    fn utilization_window_eviction() {
        let mut w = UtilizationWindow::new(3);
        w.push(0.1);
        w.push(0.2);
        w.push(0.3);
        w.push(0.4); // evicts 0.1
        assert_eq!(w.samples.len(), 3);
        assert!(!w.samples.contains(&0.1f64));
        assert!(w.samples.contains(&0.4f64));
    }

    #[test]
    fn utilization_window_average() {
        let mut w = UtilizationWindow::new(5);
        for v in [0.2, 0.4, 0.6] {
            w.push(v);
        }
        assert!((w.average() - 0.4).abs() < 0.001);
    }

    #[test]
    fn advanced_counters_avg_latency() {
        let c = AdvancedPoolCounters::default();
        c.record_acquire(Duration::from_millis(10));
        c.record_acquire(Duration::from_millis(30));
        // Average should be 20ms
        assert!((c.avg_acquire_latency_ms() - 20.0).abs() < 0.1);
    }

    #[test]
    fn advanced_counters_timeout() {
        let c = AdvancedPoolCounters::default();
        c.record_timeout();
        c.record_timeout();
        assert_eq!(c.acquire_timeouts.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn advanced_counters_peak_queue_depth() {
        let c = AdvancedPoolCounters::default();
        c.update_queue_depth(5);
        c.update_queue_depth(10);
        c.update_queue_depth(3);
        assert_eq!(c.peak_queue_depth.load(Ordering::Relaxed), 10);
    }

    #[test]
    fn adaptive_pool_config_defaults() {
        let cfg = AdaptivePoolConfig::default();
        assert!(cfg.adaptive_enabled);
        assert!(cfg.health_checks_enabled);
        assert_eq!(cfg.config_version, 1);
    }

    #[tokio::test]
    async fn adaptive_tuner_state_config_rollback() {
        let initial = AdaptivePoolConfig {
            config_version: 1,
            config_variant: "v1".to_string(),
            ..Default::default()
        };
        let counters = AdvancedPoolCounters::new();
        let (state, _rx) = AdaptiveTunerState::new(counters, initial);

        let v2 = AdaptivePoolConfig {
            config_version: 2,
            config_variant: "v2".to_string(),
            ..Default::default()
        };
        state.apply_config(v2).unwrap();
        assert_eq!(state.current_config().config_version, 2);

        let rolled_back = state.rollback().unwrap();
        assert_eq!(rolled_back.config_version, 1);
        assert_eq!(state.current_config().config_version, 1);
    }

    #[tokio::test]
    async fn adaptive_tuner_state_rollback_empty() {
        let initial = AdaptivePoolConfig::default();
        let counters = AdvancedPoolCounters::new();
        let (state, _rx) = AdaptiveTunerState::new(counters, initial);
        // No history yet — rollback should fail gracefully.
        assert!(state.rollback().is_err());
    }

    #[test]
    fn adaptive_pool_status_from_state() {
        let config = AdaptivePoolConfig::default();
        let counters = AdvancedPoolCounters::new();
        let (state, _rx) = AdaptiveTunerState::new(Arc::clone(&counters), config);
        counters.record_timeout();
        counters.record_health_failure();

        let status = AdaptivePoolStatus::from_state(&state);
        assert_eq!(status.acquire_timeouts_total, 1);
        assert_eq!(status.health_check_failures_total, 1);
    }

    #[test]
    fn adaptive_tuner_replay_is_reproducible() {
        let config = AdaptivePoolConfig::default();
        let samples: Vec<f64> = (0..65)
            .map(|i| if i < 10 { 0.3 } else { 0.85 })
            .collect();

        let run_a = AdaptiveTunerEngine::replay(&samples, &config, 4, 20, 1_700_000_000);
        let run_b = AdaptiveTunerEngine::replay(&samples, &config, 4, 20, 1_700_000_000);

        assert_eq!(run_a, run_b);
        assert_eq!(run_a.len(), samples.len());
        assert_eq!(run_a[0].explanation.action, TuningAction::WarmingUp);
        assert_eq!(run_a[0].explanation.window_samples, 1);
        assert_eq!(run_a[59].explanation.action, TuningAction::ScaleUp);
        assert!(run_a[59].recommended_max > 20);
        assert!(!run_a[59].explanation.inputs_digest.is_empty());
        assert_eq!(run_a[59].explanation.inputs_digest.len(), 64);
    }

    #[test]
    fn adaptive_tuner_explains_scale_down_and_floor_clamp() {
        let config = AdaptivePoolConfig {
            min_connections_floor: 3,
            ..AdaptivePoolConfig::default()
        };
        let mut engine = AdaptiveTunerEngine::with_window_size(4, 20, 5);
        for i in 0..4 {
            let snap = engine.step(0.1, &config, 100 + i);
            assert_eq!(snap.explanation.action, TuningAction::WarmingUp);
        }
        let snap = engine.step(0.1, &config, 104);
        assert_eq!(snap.explanation.action, TuningAction::ScaleDown);
        assert_eq!(snap.recommended_min, 3);
        assert!(snap.explanation.reason.contains("scale-down triggered"));

        // Next cycle hits the floor and explains clamping.
        let clamped = engine.step(0.1, &config, 105);
        assert_eq!(clamped.explanation.action, TuningAction::ScaleDown);
        assert_eq!(clamped.recommended_min, 3);
        assert!(clamped.explanation.clamped_by_bound);
        assert!(clamped.explanation.reason.contains("already at floor"));
    }

    #[test]
    fn adaptive_tuner_explains_disabled_and_sanitizes_samples() {
        let disabled = AdaptivePoolConfig {
            adaptive_enabled: false,
            ..AdaptivePoolConfig::default()
        };
        let mut engine = AdaptiveTunerEngine::with_window_size(2, 10, 2);
        let snap = engine.step(f64::NAN, &disabled, 100);
        assert_eq!(snap.explanation.action, TuningAction::Disabled);
        assert_eq!(snap.avg_utilization, 0.0);

        let snap2 = engine.step(2.5, &disabled, 115);
        assert!((snap2.avg_utilization - 0.5).abs() < 1e-6);
    }

    #[test]
    fn adaptive_config_validation_rejects_invalid_bounds() {
        let bad_floor = AdaptivePoolConfig {
            min_connections_floor: 0,
            ..AdaptivePoolConfig::default()
        };
        assert!(bad_floor.validate().is_err());

        let inverted = AdaptivePoolConfig {
            min_connections_floor: 50,
            max_connections_ceiling: 10,
            ..AdaptivePoolConfig::default()
        };
        assert!(inverted.validate().is_err());

        let bad_variant = AdaptivePoolConfig {
            config_variant: "bad variant\nwith newline".to_string(),
            ..AdaptivePoolConfig::default()
        };
        assert!(bad_variant.validate().is_err());

        let state = AdaptiveTunerState::detached(AdaptivePoolConfig::default());
        assert!(state.apply_config(inverted).is_err());
    }
}
