//! Issue #1467 — Unified notification pipeline consolidating:
//! - notification_formatter: Format by channel type
//! - notification_dedup: Deduplicate messages
//! - notification_rate_limit: Apply global rate limits
//! - notification_channel: Route to channel handler
//! - Channel handler: Channel-specific logic with unified guards
//! - notification_delivery: Track delivery status
//! - notification_admin: Admin logging/alerting
//!
//! Provides common patterns for all channels:
//! - SSRF guard: Outbound URL validation (applies to all, not just Discord)
//! - Retry policy: Unified exponential backoff
//! - Rate limiting: Per-channel and global limits

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

/// Channel type for routing and configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NotificationChannel {
    Email,
    Sms,
    Push,
    Slack,
    Teams,
    Telegram,
    Discord,
    PagerDuty,
    Webhook,
    EventBridge,
    Sqs,
    Kafka,
}

/// Retry policy with unified exponential backoff
#[derive(Debug, Clone)]
pub struct RetryPolicy {
    max_attempts: u32,
    initial_backoff: Duration,
    max_backoff: Duration,
    backoff_multiplier: f64,
}

impl RetryPolicy {
    /// Create a default retry policy for a channel
    pub fn for_channel(channel: NotificationChannel) -> Self {
        match channel {
            NotificationChannel::Email => Self {
                max_attempts: 5,
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(300),
                backoff_multiplier: 2.0,
            },
            NotificationChannel::Sms => Self {
                max_attempts: 3,
                initial_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(60),
                backoff_multiplier: 2.0,
            },
            NotificationChannel::Discord | NotificationChannel::Slack => Self {
                max_attempts: 4,
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(120),
                backoff_multiplier: 2.0,
            },
            NotificationChannel::Webhook => Self {
                max_attempts: 5,
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(300),
                backoff_multiplier: 2.0,
            },
            NotificationChannel::Sqs | NotificationChannel::EventBridge => Self {
                max_attempts: MAX_SQS_DLQ_REPLAY_ATTEMPTS,
                initial_backoff: Duration::from_secs(2),
                max_backoff: Duration::from_secs(60),
                backoff_multiplier: 2.0,
            },
            _ => Self {
                max_attempts: 3,
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(60),
                backoff_multiplier: 2.0,
            },
        }
    }

    /// Maximum bounded retry attempts for this policy.
    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// Calculate backoff duration for attempt N
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        if attempt == 0 {
            return Duration::ZERO;
        }
        let backoff_secs =
            self.initial_backoff.as_secs_f64() * self.backoff_multiplier.powi((attempt - 1) as i32);
        let capped = backoff_secs.min(self.max_backoff.as_secs_f64());
        Duration::from_secs_f64(capped)
    }
}

/// SSRF (Server-Side Request Forgery) guard for outbound URLs
/// Issue #1467: Apply to all channels, not just Discord
pub struct SsrfGuard {
    allowed_domains: Vec<String>,
    blocked_ips: Vec<String>,
}

impl SsrfGuard {
    /// Create default SSRF guard
    pub fn new() -> Self {
        Self {
            // Whitelist public webhook domains
            allowed_domains: vec![
                "discord.com".to_string(),
                "discordapp.com".to_string(),
                "slack.com".to_string(),
                "api.telegram.org".to_string(),
                "graph.microsoft.com".to_string(),
                "api.pagerduty.com".to_string(),
            ],
            // Block private IP ranges
            blocked_ips: vec![
                "127.0.0.1".to_string(),
                "0.0.0.0".to_string(),
                "169.254".to_string(),
                "172.16".to_string(),
                "192.168".to_string(),
                "10.0".to_string(),
            ],
        }
    }

    /// Validate URL is safe for outbound requests
    pub fn validate_url(&self, url: &str) -> Result<(), String> {
        // Parse and check domain
        let parsed = url::Url::parse(url).map_err(|e| format!("Invalid URL: {}", e))?;

        // Extract domain
        let domain = parsed
            .host_str()
            .ok_or_else(|| "Missing host in URL".to_string())?;

        // Check IP address is not private
        if let Ok(ip) = domain.parse::<std::net::IpAddr>() {
            if ip.is_loopback() || ip.is_private() || ip.is_link_local() {
                return Err(format!("Private IP address not allowed: {}", ip));
            }
        }

        // Check domain is whitelisted or allow public domains
        let is_allowed = self.allowed_domains.iter().any(|d| domain.ends_with(d))
            || !domain.starts_with("internal")
            && !domain.starts_with("localhost")
            && !domain.contains(".local");

        if !is_allowed {
            return Err(format!("Domain not whitelisted: {}", domain));
        }

        Ok(())
    }
}

impl Default for SsrfGuard {
    fn default() -> Self {
        Self::new()
    }
}

/// Notification message in the pipeline
#[derive(Debug, Clone)]
pub struct NotificationMessage {
    pub id: Uuid,
    pub channel: NotificationChannel,
    pub recipient: String,
    pub subject: Option<String>,
    pub body: String,
    pub metadata: std::collections::HashMap<String, String>,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// Pipeline context for notification processing
pub struct NotificationPipelineContext {
    pub ssrf_guard: Arc<SsrfGuard>,
    pub rate_limiter: Arc<RateLimiter>,
}

/// Unified rate limiter for all channels
#[derive(Debug)]
pub struct RateLimiter {
    limits: std::collections::HashMap<NotificationChannel, (u32, Duration)>,
}

impl RateLimiter {
    /// Create default rate limiter with channel-specific limits
    pub fn new() -> Self {
        let mut limits = std::collections::HashMap::new();

        // Email: 100/min per recipient
        limits.insert(NotificationChannel::Email, (100, Duration::from_secs(60)));

        // SMS: 10/min per recipient
        limits.insert(NotificationChannel::Sms, (10, Duration::from_secs(60)));

        // Discord/Slack: 30/min per channel
        limits.insert(NotificationChannel::Discord, (30, Duration::from_secs(60)));
        limits.insert(NotificationChannel::Slack, (30, Duration::from_secs(60)));

        // Webhook: 100/min per endpoint
        limits.insert(NotificationChannel::Webhook, (100, Duration::from_secs(60)));

        Self { limits }
    }

    /// Get rate limit for channel
    pub fn get_limit(&self, channel: NotificationChannel) -> (u32, Duration) {
        self.limits.get(&channel).copied().unwrap_or((100, Duration::from_secs(60)))
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

/// Notification delivery status
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryStatus {
    Pending,
    Sent,
    Failed,
    Bounced,
    Deferred,
}

/// Delivery result
#[derive(Debug, Clone)]
pub struct DeliveryResult {
    pub message_id: Uuid,
    pub channel: NotificationChannel,
    pub status: DeliveryStatus,
    pub attempt: u32,
    pub error_message: Option<String>,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

/// Pipeline trait for channel handlers
pub trait NotificationChannelHandler: Send + Sync {
    /// Send notification via this channel
    async fn send(
        &self,
        message: &NotificationMessage,
        context: &NotificationPipelineContext,
    ) -> Result<DeliveryResult, String>;
}

// ============================================================================
// Issue #1785: SQS Dead-Letter Replay Visibility & Operator Controls
// ============================================================================

/// AWS SQS maximum message payload size (256 KiB).
pub const MAX_SQS_DLQ_PAYLOAD_BYTES: usize = 256 * 1024;
/// Upper bound on replay attempts for a single SQS dead-letter delivery.
pub const MAX_SQS_DLQ_REPLAY_ATTEMPTS: u32 = 5;
/// Upper bound on deliveries processed in a single operator replay/discard call.
pub const MAX_SQS_DLQ_REPLAY_BATCH: usize = 50;
/// Upper bound on deliveries returned by a single DLQ listing query.
pub const MAX_SQS_DLQ_LIST_LIMIT: usize = 100;
/// Maximum length of a sanitized provider error stored or surfaced to operators.
const MAX_PROVIDER_ERROR_LEN: usize = 512;
/// Maximum length of an operator note recorded on discard/replay actions.
const MAX_OPERATOR_NOTE_LEN: usize = 256;

/// Lifecycle status of an SQS dead-letter delivery record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SqsDlqDeliveryStatus {
    Pending,
    Replaying,
    Replayed,
    Exhausted,
    Discarded,
}

impl SqsDlqDeliveryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Replaying => "replaying",
            Self::Replayed => "replayed",
            Self::Exhausted => "exhausted",
            Self::Discarded => "discarded",
        }
    }

    pub fn parse_status(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "pending" => Ok(Self::Pending),
            "replaying" => Ok(Self::Replaying),
            "replayed" => Ok(Self::Replayed),
            "exhausted" => Ok(Self::Exhausted),
            "discarded" => Ok(Self::Discarded),
            _ => Err(
                "invalid SQS DLQ status: expected one of pending, replaying, replayed, exhausted, discarded"
                    .to_string(),
            ),
        }
    }
}

/// Sanitize a provider error message before logging, storing, or returning it.
///
/// Strips AWS SigV4 credentials, signatures, security tokens, and authorization
/// headers, and bounds the output length so untrusted provider payloads cannot
/// leak secrets or bloat operator logs.
pub fn sanitize_provider_error(raw: &str) -> String {
    const SENSITIVE_MARKERS: [&str; 7] = [
        "Credential=",
        "Signature=",
        "X-Amz-Security-Token",
        "Authorization",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_ACCESS_KEY_ID",
        "SessionToken",
    ];

    let mut sanitized = raw.replace(['\r', '\n'], " ");
    for marker in SENSITIVE_MARKERS {
        let lower_marker = marker.to_ascii_lowercase();
        while let Some(pos) = sanitized.to_ascii_lowercase().find(&lower_marker) {
            // Redact from the marker until the next comma, semicolon, or whitespace.
            let tail = &sanitized[pos..];
            let end_offset = tail
                .find([',', ';', ' '])
                .unwrap_or(tail.len());
            sanitized.replace_range(pos..pos + end_offset, "[REDACTED]");
        }
    }

    let trimmed = sanitized.trim();
    if trimmed.chars().count() > MAX_PROVIDER_ERROR_LEN {
        let mut out: String = trimmed.chars().take(MAX_PROVIDER_ERROR_LEN).collect();
        out.push_str("...[truncated]");
        out
    } else {
        trimmed.to_string()
    }
}

/// Sanitize an SQS queue URL for operator visibility by stripping userinfo,
/// query parameters, and fragments while validating scheme and host.
pub fn sanitize_sqs_queue_url(raw: &str) -> Result<String, String> {
    let mut parsed =
        url::Url::parse(raw.trim()).map_err(|_| "invalid SQS queue URL".to_string())?;
    match parsed.scheme() {
        "https" | "http" if parsed.host_str().is_some() => {}
        _ => return Err("SQS queue URL must use http or https with a valid host".to_string()),
    }
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.set_fragment(None);
    Ok(parsed.to_string())
}

/// Validate an SQS dead-letter payload size against the 256 KiB SQS bound.
pub fn validate_sqs_dlq_payload(payload: &str) -> Result<usize, String> {
    let len = payload.len();
    if len == 0 {
        return Err("SQS DLQ payload must not be empty".to_string());
    }
    if len > MAX_SQS_DLQ_PAYLOAD_BYTES {
        return Err(format!(
            "SQS DLQ payload exceeds maximum size of {MAX_SQS_DLQ_PAYLOAD_BYTES} bytes"
        ));
    }
    Ok(len)
}

/// Operator-facing visibility record for a single SQS dead-letter delivery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SqsDlqDeliveryRecord {
    pub id: Uuid,
    pub subscription_id: Uuid,
    pub queue_url_redacted: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    pub failure_reason: String,
    pub payload_bytes: usize,
    pub replay_attempts: u32,
    pub max_replay_attempts: u32,
    pub status: SqsDlqDeliveryStatus,
    pub first_failed_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_replay_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_replay_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator_note: Option<String>,
}

/// Aggregate visibility counts across SQS dead-letter deliveries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SqsDlqReplaySummary {
    pub total: usize,
    pub pending: usize,
    pub replaying: usize,
    pub replayed: usize,
    pub exhausted: usize,
    pub discarded: usize,
}

/// Outcome of a single SQS dead-letter replay attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct SqsDlqReplayOutcome {
    pub delivery_id: Uuid,
    pub status: SqsDlqDeliveryStatus,
    pub attempt: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_backoff_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Transport-level error returned by an SQS redrive implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqsDlqTransportError {
    Timeout,
    ProviderRejected { status: u16, message: String },
    Network(String),
}

impl std::fmt::Display for SqsDlqTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout => write!(f, "SQS replay timed out"),
            Self::ProviderRejected { status, message } => {
                write!(f, "SQS rejected replay (HTTP {status}): {message}")
            }
            Self::Network(msg) => write!(f, "SQS replay network error: {msg}"),
        }
    }
}

/// Mockable transport abstraction for redriving SQS dead-letter messages.
#[async_trait]
pub trait SqsDlqTransport: Send + Sync {
    async fn redrive(
        &self,
        delivery: &SqsDlqDeliveryRecord,
        payload: &str,
    ) -> Result<String, SqsDlqTransportError>;
}

/// Operator controller for bounded SQS dead-letter replay and discard actions.
#[derive(Debug, Clone)]
pub struct SqsDlqReplayController {
    retry_policy: RetryPolicy,
}

impl Default for SqsDlqReplayController {
    fn default() -> Self {
        Self::new()
    }
}

impl SqsDlqReplayController {
    pub fn new() -> Self {
        Self {
            retry_policy: RetryPolicy::for_channel(NotificationChannel::Sqs),
        }
    }

    /// Compute aggregate visibility counts for a slice of DLQ records.
    pub fn summarize(records: &[SqsDlqDeliveryRecord]) -> SqsDlqReplaySummary {
        let mut summary = SqsDlqReplaySummary {
            total: records.len(),
            ..Default::default()
        };
        for record in records {
            match record.status {
                SqsDlqDeliveryStatus::Pending => summary.pending += 1,
                SqsDlqDeliveryStatus::Replaying => summary.replaying += 1,
                SqsDlqDeliveryStatus::Replayed => summary.replayed += 1,
                SqsDlqDeliveryStatus::Exhausted => summary.exhausted += 1,
                SqsDlqDeliveryStatus::Discarded => summary.discarded += 1,
            }
        }
        summary
    }

    /// Attempt to replay a single SQS dead-letter delivery with bounded retries,
    /// payload size validation, and sanitized provider error reporting.
    pub async fn replay_delivery(
        &self,
        record: &mut SqsDlqDeliveryRecord,
        payload: &str,
        transport: &dyn SqsDlqTransport,
    ) -> SqsDlqReplayOutcome {
        if record.status == SqsDlqDeliveryStatus::Replayed {
            return SqsDlqReplayOutcome {
                delivery_id: record.id,
                status: record.status,
                attempt: record.replay_attempts,
                provider_message_id: None,
                next_backoff_secs: None,
                error: Some("delivery has already been replayed".to_string()),
            };
        }
        if record.status == SqsDlqDeliveryStatus::Discarded {
            return SqsDlqReplayOutcome {
                delivery_id: record.id,
                status: record.status,
                attempt: record.replay_attempts,
                provider_message_id: None,
                next_backoff_secs: None,
                error: Some("delivery was discarded by operator".to_string()),
            };
        }

        let effective_max = record
            .max_replay_attempts
            .clamp(1, MAX_SQS_DLQ_REPLAY_ATTEMPTS);
        if record.replay_attempts >= effective_max {
            record.status = SqsDlqDeliveryStatus::Exhausted;
            return SqsDlqReplayOutcome {
                delivery_id: record.id,
                status: SqsDlqDeliveryStatus::Exhausted,
                attempt: record.replay_attempts,
                provider_message_id: None,
                next_backoff_secs: None,
                error: Some(format!(
                    "replay attempt limit ({effective_max}) exhausted; discard or inspect payload"
                )),
            };
        }

        if let Err(payload_err) = validate_sqs_dlq_payload(payload) {
            record.last_replay_error = Some(payload_err.clone());
            return SqsDlqReplayOutcome {
                delivery_id: record.id,
                status: record.status,
                attempt: record.replay_attempts,
                provider_message_id: None,
                next_backoff_secs: None,
                error: Some(payload_err),
            };
        }

        record.status = SqsDlqDeliveryStatus::Replaying;
        record.replay_attempts += 1;
        record.last_replay_at = Some(chrono::Utc::now());

        match transport.redrive(record, payload).await {
            Ok(message_id) => {
                record.status = SqsDlqDeliveryStatus::Replayed;
                record.last_replay_error = None;
                SqsDlqReplayOutcome {
                    delivery_id: record.id,
                    status: SqsDlqDeliveryStatus::Replayed,
                    attempt: record.replay_attempts,
                    provider_message_id: Some(message_id),
                    next_backoff_secs: None,
                    error: None,
                }
            }
            Err(err) => {
                let safe_err = sanitize_provider_error(&err.to_string());
                record.last_replay_error = Some(safe_err.clone());
                if record.replay_attempts >= effective_max {
                    record.status = SqsDlqDeliveryStatus::Exhausted;
                    SqsDlqReplayOutcome {
                        delivery_id: record.id,
                        status: SqsDlqDeliveryStatus::Exhausted,
                        attempt: record.replay_attempts,
                        provider_message_id: None,
                        next_backoff_secs: None,
                        error: Some(safe_err),
                    }
                } else {
                    record.status = SqsDlqDeliveryStatus::Pending;
                    let backoff = self
                        .retry_policy
                        .backoff_for_attempt(record.replay_attempts)
                        .as_secs();
                    SqsDlqReplayOutcome {
                        delivery_id: record.id,
                        status: SqsDlqDeliveryStatus::Pending,
                        attempt: record.replay_attempts,
                        provider_message_id: None,
                        next_backoff_secs: Some(backoff),
                        error: Some(safe_err),
                    }
                }
            }
        }
    }

    /// Operator control to discard a dead-letter delivery that should not be
    /// replayed (e.g. poison pill payload). Refuses to discard already-replayed
    /// deliveries.
    pub fn discard_delivery(
        record: &mut SqsDlqDeliveryRecord,
        operator_note: Option<&str>,
    ) -> Result<(), String> {
        if record.status == SqsDlqDeliveryStatus::Replayed {
            return Err("cannot discard a delivery that has already been replayed".to_string());
        }
        record.status = SqsDlqDeliveryStatus::Discarded;
        record.operator_note = operator_note.map(|note| {
            let safe = sanitize_provider_error(note);
            safe.chars().take(MAX_OPERATOR_NOTE_LEN).collect()
        });
        Ok(())
    }
}

// ============================================================================
// Issue #1786: Documented Event-Envelope Examples for EventBridge Targets
// ============================================================================

/// Schema version embedded in SorobanPulse EventBridge `detail` payloads.
pub const EVENTBRIDGE_ENVELOPE_VERSION: &str = "1.0";
/// AWS EventBridge maximum `PutEvents` entry `detail` size (256 KiB).
pub const MAX_EVENTBRIDGE_DETAIL_BYTES: usize = 256 * 1024;
/// Default EventBridge event source emitted by SorobanPulse.
pub const DEFAULT_EVENTBRIDGE_SOURCE: &str = "soroban-pulse";
/// Default EventBridge `detail-type` emitted by SorobanPulse.
pub const DEFAULT_EVENTBRIDGE_DETAIL_TYPE: &str = "SorobanEvent";

/// Supported AWS EventBridge target types with documented envelope examples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EventBridgeTargetKind {
    Lambda,
    Sqs,
    Sns,
    Kinesis,
    StepFunctions,
    HttpApiDestination,
}

impl EventBridgeTargetKind {
    pub fn all() -> &'static [Self] {
        &[
            Self::Lambda,
            Self::Sqs,
            Self::Sns,
            Self::Kinesis,
            Self::StepFunctions,
            Self::HttpApiDestination,
        ]
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lambda => "lambda",
            Self::Sqs => "sqs",
            Self::Sns => "sns",
            Self::Kinesis => "kinesis",
            Self::StepFunctions => "step_functions",
            Self::HttpApiDestination => "http_api_destination",
        }
    }

    pub fn parse_target(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "lambda" => Ok(Self::Lambda),
            "sqs" => Ok(Self::Sqs),
            "sns" => Ok(Self::Sns),
            "kinesis" => Ok(Self::Kinesis),
            "step_functions" | "step-functions" | "sfn" => Ok(Self::StepFunctions),
            "http_api_destination" | "http-api-destination" | "api_destination" => {
                Ok(Self::HttpApiDestination)
            }
            _ => Err(
                "unsupported EventBridge target: expected one of lambda, sqs, sns, kinesis, step_functions, http_api_destination"
                    .to_string(),
            ),
        }
    }
}

/// Canonical AWS EventBridge event envelope delivered to downstream targets.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct EventBridgeEnvelope {
    pub version: String,
    pub id: String,
    #[serde(rename = "detail-type")]
    pub detail_type: String,
    pub source: String,
    pub account: String,
    pub time: String,
    pub region: String,
    pub resources: Vec<String>,
    pub detail: Value,
}

/// Documented EventBridge envelope, rule pattern, and input transformer example
/// for a specific AWS target type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct EventBridgeTargetExample {
    pub target: EventBridgeTargetKind,
    pub description: String,
    pub rule_pattern: Value,
    pub envelope: EventBridgeEnvelope,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_transformer_example: Option<Value>,
    pub delivery_notes: Vec<String>,
}

/// Build and validate a bounded EventBridge event envelope, scrubbing any
/// credential-like keys from `detail` before serialization.
pub fn build_eventbridge_envelope(
    id: &str,
    source: &str,
    detail_type: &str,
    region: &str,
    account: &str,
    time_rfc3339: &str,
    resources: Vec<String>,
    mut detail: Value,
) -> Result<EventBridgeEnvelope, String> {
    let source = source.trim();
    if source.is_empty() || source.len() > 256 {
        return Err("EventBridge source must be 1..=256 characters".to_string());
    }
    let detail_type = detail_type.trim();
    if detail_type.is_empty() || detail_type.len() > 128 {
        return Err("EventBridge detail-type must be 1..=128 characters".to_string());
    }
    let region = region.trim();
    if region.is_empty()
        || !region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("EventBridge region contains invalid characters".to_string());
    }

    // Scrub credential-looking keys from top-level detail object if present.
    if let Some(obj) = detail.as_object_mut() {
        obj.retain(|k, _| {
            let lower = k.to_ascii_lowercase();
            !lower.contains("secret")
                && !lower.contains("authorization")
                && !lower.contains("access_key")
                && !lower.contains("session_token")
        });
    }

    let envelope = EventBridgeEnvelope {
        version: "0".to_string(),
        id: id.trim().to_string(),
        detail_type: detail_type.to_string(),
        source: source.to_string(),
        account: account.trim().to_string(),
        time: time_rfc3339.trim().to_string(),
        region: region.to_string(),
        resources,
        detail,
    };
    validate_eventbridge_envelope(&envelope)?;
    Ok(envelope)
}

/// Validate an EventBridge envelope's required fields and 256 KiB detail bound.
pub fn validate_eventbridge_envelope(envelope: &EventBridgeEnvelope) -> Result<(), String> {
    if envelope.version != "0" {
        return Err("EventBridge envelope version must be '0'".to_string());
    }
    if envelope.id.trim().is_empty() {
        return Err("EventBridge envelope id must not be empty".to_string());
    }
    if envelope.source.trim().is_empty() || envelope.detail_type.trim().is_empty() {
        return Err("EventBridge envelope source and detail-type must not be empty".to_string());
    }
    if chrono::DateTime::parse_from_rfc3339(&envelope.time).is_err() {
        return Err("EventBridge envelope time must be valid RFC 3339".to_string());
    }
    let detail_bytes = serde_json::to_vec(&envelope.detail)
        .map_err(|e| format!("failed to serialize EventBridge detail: {e}"))?
        .len();
    if detail_bytes > MAX_EVENTBRIDGE_DETAIL_BYTES {
        return Err(format!(
            "EventBridge detail exceeds maximum size of {MAX_EVENTBRIDGE_DETAIL_BYTES} bytes"
        ));
    }
    Ok(())
}

fn sample_eventbridge_detail(event_type: &str) -> Value {
    json!({
        "envelope_version": EVENTBRIDGE_ENVELOPE_VERSION,
        "network": "mainnet",
        "event_id": "0000123456789-0000000001",
        "contract_id": "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA",
        "event_type": event_type,
        "ledger": 54218910,
        "tx_hash": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
        "topic": ["transfer", "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN"],
        "data": {
            "amount": "2500000000",
            "asset": "USDC"
        },
        "timestamp": "2026-01-15T12:34:56Z"
    })
}

/// Return a documented, deterministic EventBridge event-envelope example for
/// the given target type.
pub fn eventbridge_target_example(target: EventBridgeTargetKind) -> EventBridgeTargetExample {
    let base_envelope = EventBridgeEnvelope {
        version: "0".to_string(),
        id: "7bf73129-1428-4cd3-a780-95db273d1602".to_string(),
        detail_type: DEFAULT_EVENTBRIDGE_DETAIL_TYPE.to_string(),
        source: DEFAULT_EVENTBRIDGE_SOURCE.to_string(),
        account: "123456789012".to_string(),
        time: "2026-01-15T12:34:56Z".to_string(),
        region: "us-east-1".to_string(),
        resources: vec![
            "arn:aws:events:us-east-1:123456789012:event-bus/soroban-events".to_string(),
        ],
        detail: sample_eventbridge_detail("Transfer"),
    };

    match target {
        EventBridgeTargetKind::Lambda => EventBridgeTargetExample {
            target,
            description: "Full EventBridge envelope delivered to an AWS Lambda function handler for custom Soroban event processing.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE],
                "detail": {
                    "network": ["mainnet"],
                    "event_type": ["Transfer"]
                }
            }),
            envelope: base_envelope,
            input_transformer_example: None,
            delivery_notes: vec![
                "Lambda receives the complete EventBridge JSON envelope as the handler event object.".to_string(),
                "Configure a target DLQ (SQS) and bounded RetryPolicy (e.g. MaximumRetryAttempts: 3, MaximumEventAgeInSeconds: 3600).".to_string(),
                "Detail payloads are bounded to 256 KiB and never contain AWS credentials or signing headers.".to_string(),
            ],
        },
        EventBridgeTargetKind::Sqs => EventBridgeTargetExample {
            target,
            description: "EventBridge envelope queued into Amazon SQS for durable, decoupled downstream consumption.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE],
                "detail": {
                    "contract_id": ["CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA"]
                }
            }),
            envelope: base_envelope,
            input_transformer_example: Some(json!({
                "InputPathsMap": {
                    "event_id": "$.detail.event_id",
                    "contract_id": "$.detail.contract_id",
                    "ledger": "$.detail.ledger",
                    "data": "$.detail.data"
                },
                "InputTemplate": "{\"event_id\":\"<event_id>\",\"contract_id\":\"<contract_id>\",\"ledger\":<ledger>,\"data\":<data>}"
            })),
            delivery_notes: vec![
                "Attach an SQS redrive policy (maxReceiveCount: 5) pointing to a dead-letter queue for replay visibility.".to_string(),
                "For FIFO queues, map $.detail.contract_id to MessageGroupId and $.detail.event_id to MessageDeduplicationId.".to_string(),
            ],
        },
        EventBridgeTargetKind::Sns => EventBridgeTargetExample {
            target,
            description: "EventBridge envelope fanned out to an Amazon SNS topic with an optional human-readable InputTransformer.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE],
                "detail": {
                    "event_type": ["Transfer", "Burn"]
                }
            }),
            envelope: base_envelope,
            input_transformer_example: Some(json!({
                "InputPathsMap": {
                    "event_type": "$.detail.event_type",
                    "contract_id": "$.detail.contract_id",
                    "ledger": "$.detail.ledger"
                },
                "InputTemplate": "\"SorobanPulse <event_type> on contract <contract_id> at ledger <ledger>\""
            })),
            delivery_notes: vec![
                "Use InputTransformer when delivering to email/SMS subscribers to avoid raw JSON dumps.".to_string(),
                "SNS topic policy must grant events.amazonaws.com sns:Publish scoped by aws:SourceArn.".to_string(),
            ],
        },
        EventBridgeTargetKind::Kinesis => EventBridgeTargetExample {
            target,
            description: "EventBridge envelope streamed into Amazon Kinesis Data Streams partitioned by contract_id.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE]
            }),
            envelope: base_envelope,
            input_transformer_example: Some(json!({
                "KinesisParameters": {
                    "PartitionKeyPath": "$.detail.contract_id"
                }
            })),
            delivery_notes: vec![
                "Partitioning by $.detail.contract_id preserves per-contract ordering within a Kinesis shard.".to_string(),
                "Payload size is bounded to 256 KiB to remain below both EventBridge and Kinesis limits.".to_string(),
            ],
        },
        EventBridgeTargetKind::StepFunctions => EventBridgeTargetExample {
            target,
            description: "EventBridge envelope triggering an AWS Step Functions state machine execution for multi-step workflows.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE],
                "detail": {
                    "network": ["mainnet"],
                    "event_type": ["Transfer"]
                }
            }),
            envelope: base_envelope,
            input_transformer_example: Some(json!({
                "InputPathsMap": {
                    "tx_hash": "$.detail.tx_hash",
                    "contract_id": "$.detail.contract_id",
                    "amount": "$.detail.data.amount"
                },
                "InputTemplate": "{\"tx_hash\":\"<tx_hash>\",\"contract_id\":\"<contract_id>\",\"amount\":\"<amount>\"}"
            })),
            delivery_notes: vec![
                "Use $.detail.event_id as an idempotency key in downstream state machine steps.".to_string(),
                "Configure a target DLQ to capture executions rejected due to throttling.".to_string(),
            ],
        },
        EventBridgeTargetKind::HttpApiDestination => EventBridgeTargetExample {
            target,
            description: "EventBridge envelope forwarded to an HTTPS API Destination with bounded retries and Connection auth.".to_string(),
            rule_pattern: json!({
                "source": [DEFAULT_EVENTBRIDGE_SOURCE],
                "detail-type": [DEFAULT_EVENTBRIDGE_DETAIL_TYPE],
                "detail": {
                    "network": ["mainnet"]
                }
            }),
            envelope: base_envelope,
            input_transformer_example: Some(json!({
                "InputPathsMap": {
                    "id": "$.id",
                    "time": "$.time",
                    "detail": "$.detail"
                },
                "InputTemplate": "{\"delivery_id\":\"<id>\",\"published_at\":\"<time>\",\"event\":<detail>}"
            })),
            delivery_notes: vec![
                "Store API Destination auth headers in an EventBridge Connection (Secrets Manager), never inside the event detail.".to_string(),
                "Bound invocation rate limit and attach an SQS DLQ for 5xx/timeout failures.".to_string(),
            ],
        },
    }
}

/// Return all documented EventBridge target envelope examples.
pub fn all_eventbridge_target_examples() -> Vec<EventBridgeTargetExample> {
    EventBridgeTargetKind::all()
        .iter()
        .copied()
        .map(eventbridge_target_example)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_retry_policy_backoff() {
        let policy = RetryPolicy::for_channel(NotificationChannel::Email);
        assert_eq!(policy.backoff_for_attempt(0), Duration::ZERO);
        assert!(policy.backoff_for_attempt(1) >= Duration::from_secs(1));
        assert!(policy.backoff_for_attempt(2) >= Duration::from_secs(2));
    }

    #[test]
    fn test_ssrf_guard_blocks_private_ips() {
        let guard = SsrfGuard::new();
        assert!(guard.validate_url("http://127.0.0.1:8080").is_err());
        assert!(guard.validate_url("http://192.168.1.1").is_err());
        assert!(guard.validate_url("http://10.0.0.1").is_err());
    }

    #[test]
    fn test_ssrf_guard_allows_public_urls() {
        let guard = SsrfGuard::new();
        assert!(guard.validate_url("https://discord.com/api/webhooks/123").is_ok());
        assert!(guard.validate_url("https://slack.com/api/chat.postMessage").is_ok());
    }

    #[test]
    fn test_rate_limiter_defaults() {
        let limiter = RateLimiter::new();
        let (limit, window) = limiter.get_limit(NotificationChannel::Email);
        assert_eq!(limit, 100);
        assert_eq!(window, Duration::from_secs(60));
    }

    // ── Issue #1785: Mocked SQS DLQ replay visibility & operator controls ───

    struct MockSqsTransport {
        result: Result<String, SqsDlqTransportError>,
    }

    #[async_trait]
    impl SqsDlqTransport for MockSqsTransport {
        async fn redrive(
            &self,
            _delivery: &SqsDlqDeliveryRecord,
            _payload: &str,
        ) -> Result<String, SqsDlqTransportError> {
            self.result.clone()
        }
    }

    fn sample_dlq_record(attempts: u32, max_attempts: u32) -> SqsDlqDeliveryRecord {
        SqsDlqDeliveryRecord {
            id: Uuid::new_v4(),
            subscription_id: Uuid::new_v4(),
            queue_url_redacted: "https://sqs.us-east-1.amazonaws.com/123456789012/soroban-events"
                .to_string(),
            event_id: Some("evt-123".to_string()),
            failure_reason: "SQS returned 503 Service Unavailable".to_string(),
            payload_bytes: 64,
            replay_attempts: attempts,
            max_replay_attempts: max_attempts,
            status: SqsDlqDeliveryStatus::Pending,
            first_failed_at: chrono::Utc::now(),
            last_replay_at: None,
            last_replay_error: None,
            operator_note: None,
        }
    }

    #[tokio::test]
    async fn sqs_dlq_replay_succeeds_and_updates_visibility_state() {
        let controller = SqsDlqReplayController::new();
        let mut record = sample_dlq_record(0, 3);
        let transport = MockSqsTransport {
            result: Ok("sqs-msg-999".to_string()),
        };

        let outcome = controller
            .replay_delivery(&mut record, r#"{"event_id":"evt-123"}"#, &transport)
            .await;

        assert_eq!(outcome.status, SqsDlqDeliveryStatus::Replayed);
        assert_eq!(outcome.attempt, 1);
        assert_eq!(outcome.provider_message_id.as_deref(), Some("sqs-msg-999"));
        assert!(outcome.error.is_none());
        assert_eq!(record.status, SqsDlqDeliveryStatus::Replayed);
        assert!(record.last_replay_error.is_none());
    }

    #[tokio::test]
    async fn sqs_dlq_replay_timeout_stays_pending_with_bounded_backoff() {
        let controller = SqsDlqReplayController::new();
        let mut record = sample_dlq_record(0, 3);
        let transport = MockSqsTransport {
            result: Err(SqsDlqTransportError::Timeout),
        };

        let outcome = controller
            .replay_delivery(&mut record, r#"{"event_id":"evt-123"}"#, &transport)
            .await;

        assert_eq!(outcome.status, SqsDlqDeliveryStatus::Pending);
        assert_eq!(outcome.attempt, 1);
        assert!(outcome.next_backoff_secs.is_some());
        assert!(outcome
            .error
            .as_deref()
            .unwrap_or("")
            .contains("timed out"));
    }

    #[tokio::test]
    async fn sqs_dlq_replay_redacts_credentials_and_exhausts_at_bound() {
        let controller = SqsDlqReplayController::new();
        let mut record = sample_dlq_record(2, 3);
        let transport = MockSqsTransport {
            result: Err(SqsDlqTransportError::ProviderRejected {
                status: 403,
                message: "Authorization=AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260115/us-east-1/sqs/aws4_request, Signature=deadbeef1234, X-Amz-Security-Token=secret-token-value".to_string(),
            }),
        };

        let outcome = controller
            .replay_delivery(&mut record, r#"{"event_id":"evt-123"}"#, &transport)
            .await;

        assert_eq!(outcome.status, SqsDlqDeliveryStatus::Exhausted);
        assert_eq!(outcome.attempt, 3);
        assert!(outcome.next_backoff_secs.is_none());
        let err_msg = outcome.error.as_deref().unwrap_or("");
        assert!(!err_msg.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(!err_msg.contains("deadbeef1234"));
        assert!(!err_msg.contains("secret-token-value"));
        assert!(err_msg.contains("[REDACTED]"));
    }

    #[tokio::test]
    async fn sqs_dlq_replay_rejects_oversized_payload_and_supports_discard() {
        let controller = SqsDlqReplayController::new();
        let mut record = sample_dlq_record(0, 3);
        let transport = MockSqsTransport {
            result: Ok("unused".to_string()),
        };
        let oversized = "x".repeat(MAX_SQS_DLQ_PAYLOAD_BYTES + 1);
        let outcome = controller
            .replay_delivery(&mut record, &oversized, &transport)
            .await;
        assert_eq!(record.replay_attempts, 0);
        assert!(outcome.error.as_deref().unwrap_or("").contains("exceeds maximum size"));

        SqsDlqReplayController::discard_delivery(&mut record, Some("poison pill event")).unwrap();
        assert_eq!(record.status, SqsDlqDeliveryStatus::Discarded);
        assert_eq!(record.operator_note.as_deref(), Some("poison pill event"));
    }

    #[test]
    fn sanitize_sqs_queue_url_strips_query_and_userinfo() {
        let cleaned = sanitize_sqs_queue_url(
            "https://user:pass@sqs.us-east-1.amazonaws.com/123456789012/my-dlq?AWSAccessKeyId=AKIA123#frag",
        )
        .unwrap();
        assert_eq!(
            cleaned,
            "https://sqs.us-east-1.amazonaws.com/123456789012/my-dlq"
        );
        assert!(sanitize_sqs_queue_url("ftp://sqs.example.com/queue").is_err());
    }

    // ── Issue #1786: EventBridge documented event-envelope examples ─────────

    #[test]
    fn all_eventbridge_target_examples_are_valid_and_bounded() {
        let examples = all_eventbridge_target_examples();
        assert_eq!(examples.len(), 6);
        for example in &examples {
            validate_eventbridge_envelope(&example.envelope).unwrap();
            assert_eq!(example.envelope.source, DEFAULT_EVENTBRIDGE_SOURCE);
            assert_eq!(example.envelope.detail_type, DEFAULT_EVENTBRIDGE_DETAIL_TYPE);
            assert_eq!(
                example.envelope.detail["envelope_version"],
                EVENTBRIDGE_ENVELOPE_VERSION
            );
            assert!(!example.delivery_notes.is_empty());
        }
    }

    #[test]
    fn eventbridge_target_parsing_rejects_unknown_targets() {
        assert_eq!(
            EventBridgeTargetKind::parse_target("lambda").unwrap(),
            EventBridgeTargetKind::Lambda
        );
        assert_eq!(
            EventBridgeTargetKind::parse_target("step-functions").unwrap(),
            EventBridgeTargetKind::StepFunctions
        );
        assert!(EventBridgeTargetKind::parse_target("unknown_target").is_err());
    }

    #[test]
    fn build_eventbridge_envelope_scrubs_secrets_and_enforces_size_bound() {
        let env = build_eventbridge_envelope(
            "evt-1",
            "soroban-pulse",
            "SorobanEvent",
            "us-east-1",
            "123456789012",
            "2026-01-15T12:34:56Z",
            vec![],
            json!({
                "event_type": "Transfer",
                "aws_secret_access_key": "should-be-removed",
                "authorization": "Bearer top-secret"
            }),
        )
        .unwrap();
        assert!(env.detail.get("aws_secret_access_key").is_none());
        assert!(env.detail.get("authorization").is_none());
        assert_eq!(env.detail["event_type"], "Transfer");

        let huge_detail = json!({ "blob": "a".repeat(MAX_EVENTBRIDGE_DETAIL_BYTES + 10) });
        let err = build_eventbridge_envelope(
            "evt-2",
            "soroban-pulse",
            "SorobanEvent",
            "us-east-1",
            "123456789012",
            "2026-01-15T12:34:56Z",
            vec![],
            huge_detail,
        )
        .unwrap_err();
        assert!(err.contains("exceeds maximum size"));
    }
}
