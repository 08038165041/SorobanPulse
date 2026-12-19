//! Unified background job orchestration (issue #1248).
//!
//! Every long-running background task (indexer, monitors, delivery workers,
//! publishers, …) is registered here by name so it can be listed via
//! `GET /v1/admin/jobs`, health-checked with [`JobScheduler::jobs_alive`],
//! and aborted together on shutdown with [`JobScheduler::shutdown_all`].
//!
//! Tasks are either spawned through the scheduler ([`JobScheduler::spawn`])
//! or, for helpers that already spawn internally and hand back a
//! `JoinHandle`, adopted after the fact ([`JobScheduler::adopt`]). Tasks that
//! are expected to finish (startup backfills, checks) use
//! [`JobScheduler::spawn_oneshot`] so that finishing does not count as a
//! failure in [`JobScheduler::jobs_alive`].

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use axum::Json;
use serde::Serialize;
use serde_json::{json, Value};
use tokio::task::JoinHandle;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// The task has not completed.
    Running,
    /// A one-shot task that has finished.
    Completed,
    /// A long-running task that returned, panicked or was aborted.
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// Expected to run until shutdown.
    LongRunning,
    /// Expected to finish on its own.
    OneShot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobInfo {
    pub name: String,
    pub kind: JobKind,
    pub status: JobStatus,
}

struct Job {
    name: String,
    kind: JobKind,
    handle: JoinHandle<()>,
}

impl Job {
    fn status(&self) -> JobStatus {
        match (self.handle.is_finished(), self.kind) {
            (false, _) => JobStatus::Running,
            (true, JobKind::OneShot) => JobStatus::Completed,
            (true, JobKind::LongRunning) => JobStatus::Stopped,
        }
    }
}

/// Default upper bound on tracked queue depth per background job queue (issue #1758).
pub const DEFAULT_QUEUE_MAX_DEPTH: usize = 10_000;
/// Default upper bound on distinct tracked queue names to bound Prometheus label cardinality.
pub const DEFAULT_MAX_TRACKED_QUEUES: usize = 128;

/// Error returned when a bounded background job queue is at capacity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueFullError {
    pub queue: String,
    pub capacity: usize,
}

impl std::fmt::Display for QueueFullError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "background job queue '{}' is full (capacity={})",
            self.queue, self.capacity
        )
    }
}

impl std::error::Error for QueueFullError {}

/// Point-in-time snapshot of a bounded background job queue (issue #1758).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct JobQueueSnapshot {
    pub queue: String,
    pub depth: usize,
    pub capacity: usize,
    pub utilization_pct: f64,
    pub oldest_item_age_secs: f64,
    pub dropped_total: u64,
    pub high_water_mark: usize,
}

struct TrackedQueue {
    capacity: usize,
    enqueued_at: VecDeque<Instant>,
    /// Optional externally-reported depth/oldest age for DB or channel queues.
    external_state: Option<(usize, f64)>,
    dropped_total: u64,
    high_water_mark: usize,
}

impl TrackedQueue {
    fn new(capacity: usize) -> Self {
        let bounded_cap = capacity.clamp(1, 1_000_000);
        Self {
            capacity: bounded_cap,
            enqueued_at: VecDeque::new(),
            external_state: None,
            dropped_total: 0,
            high_water_mark: 0,
        }
    }

    fn snapshot(&self, name: &str) -> JobQueueSnapshot {
        let (depth, oldest_age_secs) = match self.external_state {
            Some((ext_depth, ext_age)) => (ext_depth.min(self.capacity), ext_age.max(0.0)),
            None => {
                let d = self.enqueued_at.len();
                let age = self
                    .enqueued_at
                    .front()
                    .map(|t| t.elapsed().as_secs_f64())
                    .unwrap_or(0.0);
                (d, age)
            }
        };
        let utilization_pct = if self.capacity > 0 {
            ((depth as f64 / self.capacity as f64) * 100.0).min(100.0)
        } else {
            0.0
        };
        JobQueueSnapshot {
            queue: name.to_string(),
            depth,
            capacity: self.capacity,
            utilization_pct,
            oldest_item_age_secs: oldest_age_secs,
            dropped_total: self.dropped_total,
            high_water_mark: self.high_water_mark,
        }
    }
}

struct JobQueueRegistry {
    max_queues: usize,
    default_capacity: usize,
    queues: HashMap<String, TrackedQueue>,
}

impl Default for JobQueueRegistry {
    fn default() -> Self {
        Self {
            max_queues: DEFAULT_MAX_TRACKED_QUEUES,
            default_capacity: DEFAULT_QUEUE_MAX_DEPTH,
            queues: HashMap::new(),
        }
    }
}

/// Validate a queue name so untrusted inputs cannot cause metric cardinality
/// explosion or invalid Prometheus label values.
pub fn validate_queue_name(name: &str) -> Result<(), String> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err("queue name must be between 1 and 64 characters".to_string());
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
    {
        return Err("queue name must contain only ASCII alphanumeric, '_' or '-'".to_string());
    }
    Ok(())
}

/// Registry of named background tasks and bounded job queue metrics.
#[derive(Default)]
pub struct JobScheduler {
    jobs: Mutex<Vec<Job>>,
    queues: Mutex<JobQueueRegistry>,
}

impl JobScheduler {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a scheduler with custom queue bounds (used for config wiring and tests).
    #[must_use]
    pub fn with_queue_bounds(max_queues: usize, default_capacity: usize) -> Self {
        Self {
            jobs: Mutex::new(Vec::new()),
            queues: Mutex::new(JobQueueRegistry {
                max_queues: max_queues.clamp(1, 1_024),
                default_capacity: default_capacity.clamp(1, 1_000_000),
                queues: HashMap::new(),
            }),
        }
    }

    // A panic while holding the lock cannot leave the Vec half-updated, so
    // recovering from poisoning is safe.
    fn lock(&self) -> MutexGuard<'_, Vec<Job>> {
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lock_queues(&self) -> MutexGuard<'_, JobQueueRegistry> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Register a named background job queue with a bounded `capacity`.
    pub fn register_queue(&self, name: &str, capacity: usize) -> Result<(), String> {
        validate_queue_name(name)?;
        let mut reg = self.lock_queues();
        if !reg.queues.contains_key(name) && reg.queues.len() >= reg.max_queues {
            return Err(format!(
                "maximum tracked background job queues ({}) reached",
                reg.max_queues
            ));
        }
        let bounded_cap = capacity.clamp(1, 1_000_000);
        reg.queues
            .entry(name.to_string())
            .and_modify(|q| q.capacity = bounded_cap)
            .or_insert_with(|| TrackedQueue::new(bounded_cap));
        Ok(())
    }

    /// Record an item entering a bounded background job queue.
    ///
    /// Returns the new queue depth, or [`QueueFullError`] if the queue is at
    /// capacity (incrementing `dropped_total` without growing memory).
    pub fn record_enqueue(&self, queue: &str) -> Result<usize, QueueFullError> {
        let mut reg = self.lock_queues();
        let default_cap = reg.default_capacity;
        let max_queues = reg.max_queues;
        if !reg.queues.contains_key(queue) {
            if validate_queue_name(queue).is_err() || reg.queues.len() >= max_queues {
                return Err(QueueFullError {
                    queue: queue.to_string(),
                    capacity: 0,
                });
            }
            reg.queues
                .insert(queue.to_string(), TrackedQueue::new(default_cap));
        }
        let Some(entry) = reg.queues.get_mut(queue) else {
            return Err(QueueFullError {
                queue: queue.to_string(),
                capacity: default_cap,
            });
        };
        entry.external_state = None;
        if entry.enqueued_at.len() >= entry.capacity {
            entry.dropped_total = entry.dropped_total.saturating_add(1);
            let cap = entry.capacity;
            drop(reg);
            metrics::counter!(
                "soroban_pulse_background_job_queue_dropped_total",
                1,
                "queue" => queue.to_string()
            );
            return Err(QueueFullError {
                queue: queue.to_string(),
                capacity: cap,
            });
        }
        entry.enqueued_at.push_back(Instant::now());
        let depth = entry.enqueued_at.len();
        if depth > entry.high_water_mark {
            entry.high_water_mark = depth;
        }
        Ok(depth)
    }

    /// Record the oldest item leaving a background job queue and return its
    /// queue wait duration (if the queue was non-empty).
    pub fn record_dequeue(&self, queue: &str) -> Option<Duration> {
        let mut reg = self.lock_queues();
        let entry = reg.queues.get_mut(queue)?;
        entry.external_state = None;
        entry.enqueued_at.pop_front().map(|ts| ts.elapsed())
    }

    /// Update an externally-managed queue's depth and oldest-item age (clamped
    /// to the configured `capacity`), for queues backed by PostgreSQL or channels.
    pub fn set_queue_state(
        &self,
        queue: &str,
        depth: usize,
        oldest_item_age_secs: f64,
        capacity: usize,
    ) -> Result<(), String> {
        validate_queue_name(queue)?;
        let mut reg = self.lock_queues();
        if !reg.queues.contains_key(queue) && reg.queues.len() >= reg.max_queues {
            return Err(format!(
                "maximum tracked background job queues ({}) reached",
                reg.max_queues
            ));
        }
        let bounded_cap = capacity.clamp(1, 1_000_000);
        let entry = reg
            .queues
            .entry(queue.to_string())
            .or_insert_with(|| TrackedQueue::new(bounded_cap));
        entry.capacity = bounded_cap;
        let clamped_depth = depth.min(bounded_cap);
        if clamped_depth > entry.high_water_mark {
            entry.high_water_mark = clamped_depth;
        }
        let sanitized_age = if oldest_item_age_secs.is_finite() && oldest_item_age_secs >= 0.0 {
            oldest_item_age_secs
        } else {
            0.0
        };
        entry.external_state = Some((clamped_depth, sanitized_age));
        Ok(())
    }

    /// Snapshot of all tracked background job queues, sorted by queue name.
    #[must_use]
    pub fn queue_snapshots(&self) -> Vec<JobQueueSnapshot> {
        let reg = self.lock_queues();
        let mut snaps: Vec<JobQueueSnapshot> = reg
            .queues
            .iter()
            .map(|(name, q)| q.snapshot(name))
            .collect();
        snaps.sort_by(|a, b| a.queue.cmp(&b.queue));
        snaps
    }

    /// Publish bounded queue-depth and oldest-item-age Prometheus gauges for
    /// all tracked background job queues (issue #1758).
    pub fn publish_queue_metrics(&self) {
        for snap in self.queue_snapshots() {
            metrics::gauge!(
                "soroban_pulse_background_job_queue_depth",
                snap.depth as f64,
                "queue" => snap.queue.clone()
            );
            metrics::gauge!(
                "soroban_pulse_background_job_queue_capacity",
                snap.capacity as f64,
                "queue" => snap.queue.clone()
            );
            metrics::gauge!(
                "soroban_pulse_background_job_queue_oldest_item_age_seconds",
                snap.oldest_item_age_secs,
                "queue" => snap.queue.clone()
            );
            metrics::gauge!(
                "soroban_pulse_background_job_queue_high_water_mark",
                snap.high_water_mark as f64,
                "queue" => snap.queue
            );
        }
    }

    /// Spawn a long-running `future` and register it under `name`.
    pub fn spawn<F>(&self, name: impl Into<String>, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.register(name.into(), JobKind::LongRunning, tokio::spawn(future));
    }

    /// Spawn a `future` that is expected to finish on its own.
    pub fn spawn_oneshot<F>(&self, name: impl Into<String>, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.register(name.into(), JobKind::OneShot, tokio::spawn(future));
    }

    /// Register a long-running task that was spawned elsewhere.
    pub fn adopt(&self, name: impl Into<String>, handle: JoinHandle<()>) {
        self.register(name.into(), JobKind::LongRunning, handle);
    }

    fn register(&self, name: String, kind: JobKind, handle: JoinHandle<()>) {
        tracing::debug!(job = %name, ?kind, "Registered background job");
        self.lock().push(Job { name, kind, handle });
        self.publish_metrics();
    }

    /// Name and status of every registered job, in registration order.
    #[must_use]
    pub fn jobs(&self) -> Vec<JobInfo> {
        self.lock()
            .iter()
            .map(|j| JobInfo { name: j.name.clone(), kind: j.kind, status: j.status() })
            .collect()
    }

    /// Number of registered jobs that are still running.
    #[must_use]
    pub fn alive_count(&self) -> usize {
        self.lock().iter().filter(|j| !j.handle.is_finished()).count()
    }

    /// Health predicate: true when no long-running job has stopped.
    #[must_use]
    pub fn jobs_alive(&self) -> bool {
        self.lock().iter().all(|j| j.status() != JobStatus::Stopped)
    }

    /// Remove the first job registered under `name` and return its handle,
    /// e.g. so the caller can await it during shutdown.
    pub fn take(&self, name: &str) -> Option<JoinHandle<()>> {
        let mut jobs = self.lock();
        let idx = jobs.iter().position(|j| j.name == name)?;
        let handle = jobs.remove(idx).handle;
        drop(jobs);
        self.publish_metrics();
        Some(handle)
    }

    /// Abort every registered job and clear the registry.
    pub fn shutdown_all(&self) {
        let jobs: Vec<Job> = std::mem::take(&mut *self.lock());
        for job in &jobs {
            tracing::debug!(job = %job.name, "Aborting background job");
            job.handle.abort();
        }
        self.publish_metrics();
    }

    /// Update `soroban_pulse_background_jobs_alive` and bounded queue metrics.
    pub fn publish_metrics(&self) {
        crate::metrics::set_background_jobs_alive(self.alive_count());
        self.publish_queue_metrics();
    }
}

static SCHEDULER: OnceLock<Arc<JobScheduler>> = OnceLock::new();

/// The process-wide scheduler used by `main` and `GET /v1/admin/jobs`.
pub fn global() -> &'static Arc<JobScheduler> {
    SCHEDULER.get_or_init(|| Arc::new(JobScheduler::new()))
}

/// Periodically refresh the jobs-alive gauge so stopped jobs are reflected
/// even when nobody calls the admin endpoint.
pub async fn run_metrics_refresher(
    scheduler: Arc<JobScheduler>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let mut ticker = tokio::time::interval(std::time::Duration::from_secs(15));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = ticker.tick() => scheduler.publish_metrics(),
            _ = shutdown_rx.changed() => break,
        }
    }
}

/// `GET /v1/admin/jobs` — list background jobs and their status.
#[utoipa::path(
    get,
    path = "/v1/admin/jobs",
    tag = "admin",
    responses(
        (status = 200, description = "Registered background jobs and their status", body = serde_json::Value),
        (status = 401, description = "Missing or invalid admin API key"),
    ),
    security(("admin_key" = []))
)]
pub async fn list_jobs() -> Json<Value> {
    let scheduler = global();
    let jobs = scheduler.jobs();
    let alive = jobs.iter().filter(|j| j.status == JobStatus::Running).count();
    scheduler.publish_metrics();
    Json(json!({
        "jobs": jobs,
        "total": jobs.len(),
        "alive": alive,
        "healthy": scheduler.jobs_alive(),
        "queues": scheduler.queue_snapshots(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn settle() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn lists_running_and_stopped_jobs() {
        let s = JobScheduler::new();
        s.spawn("forever", std::future::pending());
        s.spawn("oneshot", async {});
        settle().await;
        assert_eq!(
            s.jobs(),
            vec![
                JobInfo { name: "forever".into(), kind: JobKind::LongRunning, status: JobStatus::Running },
                JobInfo { name: "oneshot".into(), kind: JobKind::LongRunning, status: JobStatus::Stopped },
            ]
        );
        assert_eq!(s.alive_count(), 1);
        assert!(!s.jobs_alive());
    }

    #[tokio::test]
    async fn finished_oneshot_is_completed_and_healthy() {
        let s = JobScheduler::new();
        s.spawn("forever", std::future::pending());
        s.spawn_oneshot("backfill", async {});
        settle().await;
        assert_eq!(s.jobs()[1].status, JobStatus::Completed);
        assert!(s.jobs_alive());
    }

    #[tokio::test]
    async fn adopt_registers_external_handle() {
        let s = JobScheduler::new();
        s.adopt("external", tokio::spawn(std::future::pending()));
        assert!(s.jobs_alive());
        assert_eq!(s.jobs()[0].name, "external");
    }

    #[tokio::test]
    async fn panicking_job_reports_stopped() {
        let s = JobScheduler::new();
        s.spawn("boom", async { panic!("job failed") });
        settle().await;
        assert_eq!(s.jobs()[0].status, JobStatus::Stopped);
    }

    #[tokio::test]
    async fn take_removes_and_returns_handle() {
        let s = JobScheduler::new();
        s.spawn("a", async {});
        s.spawn("b", std::future::pending());
        let h = s.take("a").expect("job a registered");
        h.await.expect("job a completes");
        assert!(s.take("a").is_none());
        assert_eq!(s.jobs().len(), 1);
    }

    #[tokio::test]
    async fn shutdown_all_aborts_everything() {
        let s = JobScheduler::new();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        s.spawn("waiter", async move {
            let _ = rx.await;
        });
        s.shutdown_all();
        assert!(s.jobs().is_empty());
        settle().await;
        // The aborted task dropped its receiver.
        assert!(tx.send(()).is_err());
    }

    #[test]
    fn empty_scheduler_is_alive() {
        assert!(JobScheduler::new().jobs_alive());
    }

    #[test]
    fn bounded_queue_enforces_capacity_and_tracks_oldest_item_age() {
        let s = JobScheduler::with_queue_bounds(4, 2);
        s.register_queue("webhook_delivery", 2).unwrap();

        assert_eq!(s.record_enqueue("webhook_delivery").unwrap(), 1);
        std::thread::sleep(Duration::from_millis(15));
        assert_eq!(s.record_enqueue("webhook_delivery").unwrap(), 2);

        // Third enqueue must fail and increment dropped_total without growing depth.
        let err = s.record_enqueue("webhook_delivery").unwrap_err();
        assert_eq!(err.capacity, 2);

        let snaps = s.queue_snapshots();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].depth, 2);
        assert_eq!(snaps[0].capacity, 2);
        assert_eq!(snaps[0].dropped_total, 1);
        assert_eq!(snaps[0].high_water_mark, 2);
        assert!(snaps[0].oldest_item_age_secs >= 0.01);

        // Dequeue pops oldest item first.
        let wait = s.record_dequeue("webhook_delivery").unwrap();
        assert!(wait >= Duration::from_millis(10));
        assert_eq!(s.queue_snapshots()[0].depth, 1);

        // Dequeue remaining item -> depth 0, oldest_item_age_secs 0.0.
        assert!(s.record_dequeue("webhook_delivery").is_some());
        assert!(s.record_dequeue("webhook_delivery").is_none());
        let empty_snap = &s.queue_snapshots()[0];
        assert_eq!(empty_snap.depth, 0);
        assert_eq!(empty_snap.oldest_item_age_secs, 0.0);
    }

    #[test]
    fn queue_registry_bounds_cardinality_and_validates_names() {
        let s = JobScheduler::with_queue_bounds(2, 10);
        assert!(s.register_queue("", 10).is_err());
        assert!(s.register_queue("bad queue name!", 10).is_err());
        assert!(s.register_queue("q1", 10).is_ok());
        assert!(s.register_queue("q2", 10).is_ok());
        // Exceeding max_queues is rejected to prevent Prometheus label explosion.
        assert!(s.register_queue("q3", 10).is_err());
    }

    #[test]
    fn set_queue_state_clamps_depth_and_sanitizes_age() {
        let s = JobScheduler::with_queue_bounds(4, 100);
        s.set_queue_state("archiver_backlog", 500, f64::NAN, 100).unwrap();
        let snap = &s.queue_snapshots()[0];
        assert_eq!(snap.depth, 100);
        assert_eq!(snap.oldest_item_age_secs, 0.0);

        s.set_queue_state("archiver_backlog", 25, 42.5, 100).unwrap();
        let snap = &s.queue_snapshots()[0];
        assert_eq!(snap.depth, 25);
        assert_eq!(snap.oldest_item_age_secs, 42.5);
    }
}
