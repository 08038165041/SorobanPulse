//! # Event handler trait — Issue #665
//!
//! Defines an extensible processing pipeline for Soroban events.
//!
//! ## Architecture
//!
//! ```text
//! ┌──────────────────────────────────────────────────────────┐
//! │                     HandlerPipeline                       │
//! │  ┌─────────────┐  ┌────────────┐  ┌──────────────────┐  │
//! │  │ Validation  │→ │  Filter    │→ │   Transform      │→ … │
//! │  │ Decorator   │  │ Decorator  │  │   Decorator      │   │
//! │  └─────────────┘  └────────────┘  └──────────────────┘  │
//! │                                        ↓                  │
//! │                              ┌──────────────────┐        │
//! │                              │ Base / Sink       │        │
//! │                              │ EventHandler      │        │
//! │                              └──────────────────┘        │
//! └──────────────────────────────────────────────────────────┘
//! ```
//!
//! ## Core trait
//!
//! [`EventHandler`] is the single, async trait that every stage implements.
//!
//! ```rust,ignore
//! #[async_trait]
//! impl EventHandler for MyHandler {
//!     async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
//!         // process event
//!         Ok(HandlerResult::Processed(event))
//!     }
//!
//!     fn name(&self) -> &str { "my_handler" }
//! }
//! ```
//!
//! ## Composition
//!
//! Use the decorator types to wrap any [`EventHandler`]:
//!
//! ```rust,ignore
//! let pipeline = ValidationDecorator::new(inner_handler, |e| {
//!     if e.ledger == 0 { Err(AppError::Validation("ledger 0 invalid".into())) }
//!     else { Ok(()) }
//! });
//! let pipeline = FilterDecorator::new(pipeline, |e| e.event_type == "contract");
//! let pipeline = TransformDecorator::new(pipeline, |mut e| {
//!     e.event_type = e.event_type.to_uppercase();
//!     e
//! });
//! ```
//!
//! Or use the [`HandlerPipeline`] builder:
//!
//! ```rust,ignore
//! let pipeline = HandlerPipeline::new(sink)
//!     .validate(|e| { /* ... */ Ok(()) })
//!     .filter(|e| e.ledger > 1_000_000)
//!     .transform(|e| { /* normalise */ e });
//! ```
//!
//! ## Extension Points
//! - Implement [`EventHandler`] for any new processing stage.
//! - Use [`RecoveryDecorator`] to add error-recovery logic without modifying
//!   the wrapped handler.
//! - Chain multiple handlers via [`ComposedHandler`].

use async_trait::async_trait;
use std::sync::Arc;

use crate::{error::AppError, models::Event};

// ---------------------------------------------------------------------------
// Ledger hash validation / normalisation
// ---------------------------------------------------------------------------

/// Number of hex characters in a canonical ledger hash (32 bytes).
pub const LEDGER_HASH_HEX_LEN: usize = 64;

/// Validate and normalise a ledger hash before it is compared against stored
/// chain links.
///
/// Accepts a 64-character hexadecimal string (optionally prefixed with `0x`)
/// in any letter case and returns the canonical lowercase, unprefixed form.
/// Empty, wrong-length, or non-hex inputs are rejected with
/// [`AppError::Validation`] so callers never compare unvalidated values.
pub fn normalize_ledger_hash(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);

    if hex.is_empty() {
        return Err(AppError::Validation("ledger hash must not be empty".into()));
    }
    if hex.len() != LEDGER_HASH_HEX_LEN {
        return Err(AppError::Validation(format!(
            "ledger hash must be {LEDGER_HASH_HEX_LEN} hex characters, got {}",
            hex.len()
        )));
    }
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(AppError::Validation(
            "ledger hash must contain only hexadecimal characters".into(),
        ));
    }

    Ok(hex.to_ascii_lowercase())
}

/// Compare two ledger hashes after validating and normalising both.
///
/// Returns `Ok(true)` when both hashes are valid and represent the same
/// canonical value, `Ok(false)` when both are valid but differ, and
/// `Err(AppError::Validation)` when either input is malformed.
pub fn ledger_hashes_match(stored: &str, candidate: &str) -> Result<bool, AppError> {
    let stored = normalize_ledger_hash(stored)?;
    let candidate = normalize_ledger_hash(candidate)?;
    Ok(stored == candidate)
}
=======

// ---------------------------------------------------------------------------
// Core result type
// ---------------------------------------------------------------------------

/// The outcome of a single handler stage.
#[derive(Debug, Clone)]
pub enum HandlerResult {
    /// The event was processed and (possibly transformed) output is ready for
    /// the next stage.
    Processed(Event),

    /// The event was intentionally skipped by this stage (e.g. filtered out).
    /// Subsequent stages will not receive the event.
    Skipped,

    /// The event has been fully consumed by this stage and should not
    /// propagate further.
    Consumed,

    /// The event was persisted and the write transaction has been committed.
    ///
    /// Callers that track durable progress (for example, the indexer advancing
    /// its checkpoint) must only advance after observing this outcome.  A
    /// persistence stage that fails to commit must return `Err(AppError)`
    /// instead of this variant so that checkpoints are never advanced past
    /// uncommitted writes.
    Committed(Event),
}

impl HandlerResult {
    /// Returns `true` when this outcome confirms that the event write has
    /// durably committed.
    pub fn is_committed(&self) -> bool {
        matches!(self, HandlerResult::Committed(_))
    }

    /// Returns the event carried by this outcome, if any.
    ///
    /// `Skipped` and `Consumed` carry no event and yield `None`.
    pub fn event(&self) -> Option<&Event> {
        match self {
            HandlerResult::Processed(e) | HandlerResult::Committed(e) => Some(e),
            HandlerResult::Skipped | HandlerResult::Consumed => None,
        }
    }
}
=======

// ---------------------------------------------------------------------------
// Core trait
// ---------------------------------------------------------------------------

/// The primary trait for event processing stages.
///
/// Every middleware, decorator, and sink in the pipeline implements this trait.
///
/// ## Implementing
/// - `handle` receives an owned [`Event`]; the implementation may mutate and
///   return it as [`HandlerResult::Processed`], discard it as
///   [`HandlerResult::Skipped`], or signal it was consumed.
/// - Return `Err(AppError)` only for unrecoverable failures.  Wrap the handler
///   in a [`RecoveryDecorator`] to provide fallback behaviour.
/// - `name` is used in logs and metrics; override it with a meaningful label.
#[async_trait]
pub trait EventHandler: Send + Sync {
    /// Process a single event.
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError>;

    /// Human-readable name for this handler stage (used in logs/metrics).
    fn name(&self) -> &str {
        "event_handler"
    }

    /// Optional description of what this stage does.
    fn description(&self) -> Option<&str> {
        None
    }
}

// ---------------------------------------------------------------------------
// Stable ordering helper (Issue #1689)
// ---------------------------------------------------------------------------

/// Deterministic ordering key for events that share a ledger and timestamp.
///
/// Events emitted within the same ledger and timestamp are ordered by their
/// position within the ledger (`event_index` when available, otherwise the
/// event id) so that consumers observe a stable, reproducible sequence.
///
/// The key is `(ledger, timestamp, event_index, id)` — all fields are compared
/// in ascending order.  This preserves the existing ordering for events that
/// differ in ledger or timestamp and only disambiguates ties.
pub fn stable_event_order_key(event: &Event) -> (u32, i64, u32, String) {
    (
        event.ledger,
        event.timestamp,
        event.event_index,
        event.id.clone(),
    )
}

/// Sort a slice of events into a stable, deterministic order.
///
/// Uses [`stable_event_order_key`] so that events sharing a ledger and
/// timestamp are ordered by their in-ledger index and id rather than by
/// arrival order.  The sort is stable, so events that are fully identical
/// retain their relative input order.
pub fn sort_events_stable(events: &mut [Event]) {
    events.sort_by(|a, b| stable_event_order_key(a).cmp(&stable_event_order_key(b)));
}

// ---------------------------------------------------------------------------
// No-op / passthrough handler (useful as a base/sink in tests)
// ---------------------------------------------------------------------------

/// A trivial handler that passes every event through unchanged.
///
/// Useful as the final sink in a pipeline when you only care about the
/// decorators applied above it.
pub struct PassthroughHandler;

#[async_trait]
impl EventHandler for PassthroughHandler {
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        Ok(HandlerResult::Processed(event))
    }

    fn name(&self) -> &str {
        "passthrough"
    }

    fn description(&self) -> Option<&str> {
        Some("Passes every event through unchanged.")
    }
}

// ---------------------------------------------------------------------------
// Filter decorator
// ---------------------------------------------------------------------------

/// Wraps an inner handler with a predicate filter.
///
/// Events that do not satisfy the predicate are returned as
/// [`HandlerResult::Skipped`] — the inner handler never sees them.
///
/// ## Usage
/// ```rust,ignore
/// let handler = FilterDecorator::new(inner, |e: &Event| e.ledger > 1_000_000);
/// ```
pub struct FilterDecorator<H, F>
where
    H: EventHandler,
    F: Fn(&Event) -> bool + Send + Sync,
{
    inner: H,
    predicate: F,
    handler_name: String,
}

impl<H, F> FilterDecorator<H, F>
where
    H: EventHandler,
    F: Fn(&Event) -> bool + Send + Sync,
{
    /// Create a new filter wrapping `inner` with the given `predicate`.
    pub fn new(inner: H, predicate: F) -> Self {
        let handler_name = format!("filter({})", inner.name());
        Self {
            inner,
            predicate,
            handler_name,
        }
    }
}

#[async_trait]
impl<H, F> EventHandler for FilterDecorator<H, F>
where
    H: EventHandler,
    F: Fn(&Event) -> bool + Send + Sync,
{
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        if (self.predicate)(&event) {
            self.inner.handle(event).await
        } else {
            Ok(HandlerResult::Skipped)
        }
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Filters events based on a predicate; non-matching events are skipped.")
    }
}

// ---------------------------------------------------------------------------
// Transform decorator
// ---------------------------------------------------------------------------

/// Wraps an inner handler with a synchronous transformation function.
///
/// The transform is applied to the event *before* it is passed to the inner
/// handler, allowing normalisation, enrichment, or field rewriting.
///
/// ## Usage
/// ```rust,ignore
/// let handler = TransformDecorator::new(inner, |mut e: Event| {
///     e.event_type = e.event_type.to_lowercase();
///     e
/// });
/// ```
pub struct TransformDecorator<H, T>
where
    H: EventHandler,
    T: Fn(Event) -> Event + Send + Sync,
{
    inner: H,
    transform: T,
    handler_name: String,
}

impl<H, T> TransformDecorator<H, T>
where
    H: EventHandler,
    T: Fn(Event) -> Event + Send + Sync,
{
    /// Create a new transform wrapping `inner` with `transform`.
    pub fn new(inner: H, transform: T) -> Self {
        let handler_name = format!("transform({})", inner.name());
        Self {
            inner,
            transform,
            handler_name,
        }
    }
}

#[async_trait]
impl<H, T> EventHandler for TransformDecorator<H, T>
where
    H: EventHandler,
    T: Fn(Event) -> Event + Send + Sync,
{
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        let transformed = (self.transform)(event);
        self.inner.handle(transformed).await
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Applies a synchronous transformation to each event before forwarding.")
    }
}

// ---------------------------------------------------------------------------
// Retention filter decorator
// ---------------------------------------------------------------------------

/// Wraps an inner handler with a retention-boundary filter.
///
/// Events whose timestamp falls **at or inside** the retention boundary
/// (`event.timestamp >= cutoff`) are passed to the inner handler.  Only events
/// strictly older than the cutoff (`event.timestamp < cutoff`) are skipped.
///
/// This mirrors the strict boundary semantics used by partition cleanup in
/// `src/indexer.rs`: an event exactly on the cutoff is retained, never dropped.
///
/// ## Usage
/// ```rust,ignore
/// let handler = RetentionFilterDecorator::new(inner, cutoff);
/// ```
pub struct RetentionFilterDecorator<H>
where
    H: EventHandler,
{
    inner: H,
    cutoff: chrono::DateTime<chrono::Utc>,
    handler_name: String,
}

impl<H> RetentionFilterDecorator<H>
where
    H: EventHandler,
{
    /// Create a retention filter wrapping `inner` with the given `cutoff`.
    ///
    /// Events with `timestamp >= cutoff` are retained; events with
    /// `timestamp < cutoff` are skipped.
    pub fn new(inner: H, cutoff: chrono::DateTime<chrono::Utc>) -> Self {
        let handler_name = format!("retention({})", inner.name());
        Self {
            inner,
            cutoff,
            handler_name,
        }
    }

    /// Returns `true` when the event is inside the retention boundary.
    ///
    /// The boundary is inclusive: an event exactly at `cutoff` is retained.
    pub fn is_within_retention(&self, event: &Event) -> bool {
        event.timestamp >= self.cutoff
    }
}

#[async_trait]
impl<H> EventHandler for RetentionFilterDecorator<H>
where
    H: EventHandler,
{
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        if self.is_within_retention(&event) {
            self.inner.handle(event).await
        } else {
            Ok(HandlerResult::Skipped)
        }
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Skips events strictly older than the retention cutoff; boundary events are retained.")
    }
}

// ---------------------------------------------------------------------------
// Validation decorator
// ---------------------------------------------------------------------------

/// Wraps an inner handler with a validation predicate.
///
/// If the predicate returns `Err`, the event is rejected and the error is
/// propagated to the caller without invoking the inner handler.
pub struct ValidationDecorator<H, V>
where
    H: EventHandler,
    V: Fn(&Event) -> Result<(), AppError> + Send + Sync,
{
    inner: H,
    validator: V,
    handler_name: String,
}

impl<H, V> ValidationDecorator<H, V>
where
    H: EventHandler,
    V: Fn(&Event) -> Result<(), AppError> + Send + Sync,
{
    /// Create a new validation stage wrapping `inner` with `validator`.
    pub fn new(inner: H, validator: V) -> Self {
        let handler_name = format!("validate({})", inner.name());
        Self {
            inner,
            validator,
            handler_name,
        }
    }
}

#[async_trait]
impl<H, V> EventHandler for ValidationDecorator<H, V>
where
    H: EventHandler,
    V: Fn(&Event) -> Result<(), AppError> + Send + Sync,
{
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        (self.validator)(&event)?;
        self.inner.handle(event).await
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Validates each event before forwarding; invalid events are rejected.")
    }
}

// ---------------------------------------------------------------------------
// Recovery decorator
// ---------------------------------------------------------------------------

/// Wraps an inner handler with error-recovery logic.
///
/// When the inner handler returns `Err`, the recovery function is invoked with
/// the error and the original event.  It may return a replacement
/// [`HandlerResult`] or propagate the error.
pub struct RecoveryDecorator<H, R>
where
    H: EventHandler,
    R: Fn(AppError, Event) -> Result<HandlerResult, AppError> + Send + Sync,
{
    inner: H,
    recover: R,
    handler_name: String,
}

impl<H, R> RecoveryDecorator<H, R>
where
    H: EventHandler,
    R: Fn(AppError, Event) -> Result<HandlerResult, AppError> + Send + Sync,
{
    /// Create a new recovery stage wrapping `inner` with `recover`.
    pub fn new(inner: H, recover: R) -> Self {
        let handler_name = format!("recover({})", inner.name());
        Self {
            inner,
            recover,
            handler_name,
        }
    }
}

#[async_trait]
impl<H, R> EventHandler for RecoveryDecorator<H, R>
where
    H: EventHandler,
    R: Fn(AppError, Event) -> Result<HandlerResult, AppError> + Send + Sync,
{
    async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
        match self.inner.handle(event.clone()).await {
            Ok(result) => Ok(result),
            Err(err) => (self.recover)(err, event),
        }
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Recovers from inner handler errors using a fallback function.")
    }
}

// ---------------------------------------------------------------------------
// Composed handler
// ---------------------------------------------------------------------------

/// Chains multiple handlers sequentially, passing the output of one stage as
/// the input to the next.
///
/// If any stage returns [`HandlerResult::Skipped`] or
/// [`HandlerResult::Consumed`], the chain short-circuits and returns that
/// result immediately.
pub struct ComposedHandler {
    stages: Vec<Arc<dyn EventHandler>>,
    handler_name: String,
}

impl ComposedHandler {
    /// Create a new composed handler from an ordered list of stages.
    pub fn new(stages: Vec<Arc<dyn EventHandler>>) -> Self {
        let names: Vec<&str> = stages.iter().map(|s| s.name()).collect();
        let handler_name = format!("composed({})", names.join(" -> "));
        Self {
            stages,
            handler_name,
        }
    }
}

#[async_trait]
impl EventHandler for ComposedHandler {
    async fn handle(&self, mut event: Event) -> Result<HandlerResult, AppError> {
        for stage in &self.stages {
            match stage.handle(event).await? {
                HandlerResult::Processed(next) => event = next,
                other => return Ok(other),
            }
        }
        Ok(HandlerResult::Processed(event))
    }

    fn name(&self) -> &str {
        &self.handler_name
    }

    fn description(&self) -> Option<&str> {
        Some("Chains multiple handlers sequentially.")
    }
}

// ---------------------------------------------------------------------------
// Handler pipeline builder
// ---------------------------------------------------------------------------

/// Fluent builder for constructing a [`ComposedHandler`] pipeline.
///
/// Stages are applied in the order they are added.
pub struct HandlerPipeline {
    stages: Vec<Arc<dyn EventHandler>>,
}

impl HandlerPipeline {
    /// Create a new pipeline with the given base/sink handler.
    pub fn new<H: EventHandler + 'static>(base: H) -> Self {
        Self {
            stages: vec![Arc::new(base)],
        }
    }

    /// Append a validation stage.
    pub fn validate<V>(mut self, validator: V) -> Self
    where
        V: Fn(&Event) -> Result<(), AppError> + Send + Sync + 'static,
    {
        let inner = self.stages.pop().expect("pipeline always has a base");
        self.stages
            .push(Arc::new(ValidationDecorator::new(inner, validator)));
        self
    }

    /// Append a filter stage.
    pub fn filter<F>(mut self, predicate: F) -> Self
    where
        F: Fn(&Event) -> bool + Send + Sync + 'static,
    {
        let inner = self.stages.pop().expect("pipeline always has a base");
        self.stages
            .push(Arc::new(FilterDecorator::new(inner, predicate)));
        self
    }

    /// Append a transform stage.
    pub fn transform<T>(mut self, transform: T) -> Self
    where
        T: Fn(Event) -> Event + Send + Sync + 'static,
    {
        let inner = self.stages.pop().expect("pipeline always has a base");
        self.stages
            .push(Arc::new(TransformDecorator::new(inner, transform)));
        self
    }

    /// Append a recovery stage.
    pub fn recover<R>(mut self, recover: R) -> Self
    where
        R: Fn(AppError, Event) -> Result<HandlerResult, AppError> + Send + Sync + 'static,
    {
        let inner = self.stages.pop().expect("pipeline always has a base");
        self.stages
            .push(Arc::new(RecoveryDecorator::new(inner, recover)));
        self
    }

    /// Build the final [`ComposedHandler`].
    pub fn build(self) -> ComposedHandler {
        ComposedHandler::new(self.stages)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_event(id: &str, ledger: u32, timestamp: i64, event_index: u32) -> Event {
        Event {
            id: id.to_string(),
            ledger,
            timestamp,
            event_index,
            ..Default::default()
        }
    }

    #[test]
    fn stable_order_preserves_ledger_and_timestamp_ordering() {
        let mut events = vec![
            make_event("b", 2, 100, 0),
            make_event("a", 1, 100, 0),
            make_event("c", 1, 200, 0),
        ];
        sort_events_stable(&mut events);
        let ids: Vec<&str> = events.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "c", "b"]);
    }

    #[test]
    fn stable_order_disambiguates_shared_ledger_and_timestamp() {
        let mut events = vec![
            make_event("z", 10, 500, 2),
            make_event("y", 10, 500, 0),
            make_event("x", 10, 500, 1),
        ];
        sort_events_stable(&mut events);
        let ids: Vec<&str> = events.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, vec!["y", "x", "z"]);
    }

    #[test]
    fn stable_order_breaks_index_ties_by_id() {
        let mut events = vec![
            make_event("b", 10, 500, 0),
            make_event("a", 10, 500, 0),
        ];
        sort_events_stable(&mut events);
        let ids: Vec<&str> = events.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b"]);
    }

    #[test]
    fn stable_order_is_idempotent() {
        let mut events = vec![
            make_event("c", 10, 500, 2),
            make_event("a", 10, 500, 0),
            make_event("b", 10, 500, 1),
        ];
        sort_events_stable(&mut events);
        let first: Vec<String> = events.iter().map(|e| e.id.clone()).collect();
        sort_events_stable(&mut events);
        let second: Vec<String> = events.iter().map(|e| e.id.clone()).collect();
        assert_eq!(first, second);
    }

    // -----------------------------------------------------------------------
    // Commit-confirmed outcomes
    // -----------------------------------------------------------------------

    /// A persistence stage that commits successfully.
    struct CommittingHandler;

    #[async_trait]
    impl EventHandler for CommittingHandler {
        async fn handle(&self, event: Event) -> Result<HandlerResult, AppError> {
            Ok(HandlerResult::Committed(event))
        }

        fn name(&self) -> &str {
            "committing"
        }
    }

    /// A persistence stage whose write transaction fails to commit.
    struct FailingCommitHandler;

    #[async_trait]
    impl EventHandler for FailingCommitHandler {
        async fn handle(&self, _event: Event) -> Result<HandlerResult, AppError> {
            Err(AppError::Database(
                "event write transaction failed to commit".into(),
            ))
        }

        fn name(&self) -> &str {
            "failing_commit"
        }
    }

    #[tokio::test]
    async fn committing_handler_reports_committed_outcome() {
        let handler = CommittingHandler;
        let result = handler.handle(make_event(1, "contract")).await.unwrap();
        assert!(result.is_committed());
        assert!(matches!(result, HandlerResult::Committed(_)));
        assert!(result.event().is_some());
    }

    #[tokio::test]
    async fn failing_commit_propagates_error_not_processed() {
        let handler = FailingCommitHandler;
        let result = handler.handle(make_event(1, "contract")).await;
        assert!(result.is_err());
        // A failed commit must never surface as a processed/committed outcome.
        assert!(result.map(|r| r.is_committed()).unwrap_or(false) == false);
    }

    #[tokio::test]
    async fn composed_handler_preserves_committed_outcome() {
        let h1: Arc<dyn EventHandler> = Arc::new(PassthroughHandler);
        let h2: Arc<dyn EventHandler> = Arc::new(CommittingHandler);
        let composed = ComposedHandler::new(vec![h1, h2]);
        let result = composed.handle(make_event(1, "contract")).await.unwrap();
        assert!(result.is_committed());
    }

    #[tokio::test]
    async fn composed_handler_propagates_commit_failure() {
        let h1: Arc<dyn EventHandler> = Arc::new(PassthroughHandler);
        let h2: Arc<dyn EventHandler> = Arc::new(FailingCommitHandler);
        let composed = ComposedHandler::new(vec![h1, h2]);
        let result = composed.handle(make_event(1, "contract")).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn pipeline_without_commit_stage_is_not_committed() {
        let pipeline = HandlerPipeline::new(PassthroughHandler)
            .filter(|_: &Event| true)
            .build();

        let result = pipeline.handle(make_event(1, "contract")).await.unwrap();
        assert!(matches!(result, HandlerResult::Processed(_)));
        assert!(!result.is_committed());
    }

    #[tokio::test]
    async fn pipeline_with_commit_stage_reports_committed() {
        let pipeline = HandlerPipeline::new(CommittingHandler)
            .validate(|e: &Event| {
                if e.ledger > 0 {
                    Ok(())
                } else {
                    Err(AppError::Validation("ledger must be > 0".into()))
                }
            })
            .build();

        let result = pipeline.handle(make_event(1, "contract")).await.unwrap();
        assert!(result.is_committed());
    }

    #[tokio::test]
    async fn pipeline_commit_failure_is_not_recovered_as_committed() {
        // Recovery that skips must not turn a failed commit into a committed
        // outcome; the checkpoint must not advance.
        let pipeline = HandlerPipeline::new(FailingCommitHandler)
            .recover(|_err| RecoveryAction::Skip)
            .build();

        let result = pipeline.handle(make_event(1, "contract")).await.unwrap();
        assert!(matches!(result, HandlerResult::Skipped));
        assert!(!result.is_committed());
    }

    // -----------------------------------------------------------------------
    // Ledger hash validation / normalisation
    // -----------------------------------------------------------------------

    const CANONICAL_HASH: &str =
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn normalize_ledger_hash_accepts_canonical_lowercase() {
        let normalized = normalize_ledger_hash(CANONICAL_HASH).unwrap();
        assert_eq!(normalized, CANONICAL_HASH);
    }

    #[test]
    fn normalize_ledger_hash_accepts_mixed_case_and_prefix() {
        let mixed = "0123456789ABCDEF0123456789abcdef0123456789ABCDEF0123456789abcdef";
        assert_eq!(normalize_ledger_hash(mixed).unwrap(), CANONICAL_HASH);
        assert_eq!(
            normalize_ledger_hash(&format!("0x{mixed}")).unwrap(),
            CANONICAL_HASH
        );
        assert_eq!(
            normalize_ledger_hash(&format!("0X{CANONICAL_HASH}")).unwrap(),
            CANONICAL_HASH
        );
    }

    #[test]
    fn normalize_ledger_hash_rejects_empty() {
        assert!(normalize_ledger_hash("").is_err());
        assert!(normalize_ledger_hash("   ").is_err());
        assert!(normalize_ledger_hash("0x").is_err());
    }

    #[test]
    fn normalize_ledger_hash_rejects_wrong_length() {
        assert!(normalize_ledger_hash("abcd").is_err());
        let too_long = format!("{CANONICAL_HASH}00");
        assert!(normalize_ledger_hash(&too_long).is_err());
    }

    #[test]
    fn normalize_ledger_hash_rejects_non_hex() {
        let non_hex = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";
        assert!(normalize_ledger_hash(non_hex).is_err());
    }

    #[test]
    fn ledger_hashes_match_compares_canonical_forms() {
        let upper = CANONICAL_HASH.to_uppercase();
        assert!(ledger_hashes_match(CANONICAL_HASH, &upper).unwrap());
        assert!(ledger_hashes_match(CANONICAL_HASH, &format!("0x{upper}")).unwrap());

        let other = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff";
        assert!(!ledger_hashes_match(CANONICAL_HASH, other).unwrap());
    }

    #[test]
    fn ledger_hashes_match_rejects_malformed_inputs() {
        assert!(ledger_hashes_match("", CANONICAL_HASH).is_err());
        assert!(ledger_hashes_match(CANONICAL_HASH, "not-a-hash").is_err());
        assert!(ledger_hashes_match("abcd", CANONICAL_HASH).is_err());
    }

    #[tokio::test]
    async fn validation_decorator_rejects_malformed_ledger_hash() {
        let handler = ValidationDecorator::new(PassthroughHandler, |e: &Event| {
            normalize_ledger_hash(&e.tx_hash).map(|_| ())
        });

        let mut event = make_event(1, "contract");
        event.tx_hash = CANONICAL_HASH.to_string();
        assert!(matches!(
            handler.handle(event).await.unwrap(),
            HandlerResult::Processed(_)
        ));

        let mut bad = make_event(1, "contract");
        bad.tx_hash = "zz".to_string();
        assert!(handler.handle(bad).await.is_err());
    }

    // -----------------------------------------------------------------------
    // RetentionFilterDecorator
    // -----------------------------------------------------------------------

    fn make_event_at(timestamp: chrono::DateTime<Utc>) -> Event {
        let mut event = make_event(1, "contract");
        event.timestamp = timestamp;
        event
    }

    #[tokio::test]
    async fn retention_keeps_event_exactly_on_boundary() {
        let cutoff = Utc::now();
        let handler = RetentionFilterDecorator::new(PassthroughHandler, cutoff);
        let result = handler
            .handle(make_event_at(cutoff))
            .await
            .unwrap();
        assert!(matches!(result, HandlerResult::Processed(_)));
    }

    #[tokio::test]
    async fn retention_keeps_event_inside_boundary() {
        let cutoff = Utc::now();
        let handler = RetentionFilterDecorator::new(PassthroughHandler, cutoff);
        let inside = cutoff + chrono::Duration::seconds(1);
        let result = handler.handle(make_event_at(inside)).await.unwrap();
        assert!(matches!(result, HandlerResult::Processed(_)));
    }

    #[tokio::test]
    async fn retention_skips_event_strictly_before_boundary() {
        let cutoff = Utc::now();
        let handler = RetentionFilterDecorator::new(PassthroughHandler, cutoff);
        let outside = cutoff - chrono::Duration::nanoseconds(1);
        let result = handler.handle(make_event_at(outside)).await.unwrap();
        assert!(matches!(result, HandlerResult::Skipped));
    }

    #[tokio::test]
    async fn pipeline_retain_since_boundary_semantics() {
        let cutoff = Utc::now();
        let pipeline = HandlerPipeline::new(PassthroughHandler)
            .retain_since(cutoff)
            .build();

        // Exactly on the boundary → retained.
        let on_boundary = pipeline.handle(make_event_at(cutoff)).await.unwrap();
        assert!(matches!(on_boundary, HandlerResult::Processed(_)));

        // Strictly before the boundary → skipped.
        let before = pipeline
            .handle(make_event_at(cutoff - chrono::Duration::seconds(1)))
            .await
            .unwrap();
        assert!(matches!(before, HandlerResult::Skipped));

        // After the boundary → retained.
        let after = pipeline
            .handle(make_event_at(cutoff + chrono::Duration::seconds(1)))
            .await
            .unwrap();
        assert!(matches!(after, HandlerResult::Processed(_)));
    }
}
=======
