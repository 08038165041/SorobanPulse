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
    Kinesis,
    RedisCluster,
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
            _ => Self {
                max_attempts: 3,
                initial_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(60),
                backoff_multiplier: 2.0,
            },
        }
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
// Shared provider error / credential sanitization (Issues #1787, #1788)
// ============================================================================

const MAX_SANITIZED_ERROR_LEN: usize = 256;

/// Redact credentials, AWS SigV4 signing parameters, and Redis auth tokens
/// from provider error strings so sensitive material never reaches logs or API
/// responses.
pub fn sanitize_provider_error(raw: &str) -> String {
    let mut cleaned = raw.trim().to_string();

    // Strip URL-embedded credentials such as `redis://user:secret@host:6379`.
    if let Some(scheme_idx) = cleaned.find("://") {
        let after_scheme = scheme_idx + 3;
        if let Some(at_rel) = cleaned[after_scheme..].find('@') {
            let at_idx = after_scheme + at_rel;
            let host_part = &cleaned[at_idx + 1..];
            let scheme = &cleaned[..scheme_idx];
            cleaned = format!("{scheme}://[REDACTED]@{host_part}");
        }
    }

    // Mask known credential / signing tokens.
    let sensitive_markers = [
        "Credential=",
        "Signature=",
        "X-Amz-Security-Token=",
        "X-Amz-Credential=",
        "X-Amz-Signature=",
        "Authorization:",
        "aws_secret_access_key=",
        "AUTH ",
        "password=",
        "token=",
    ];
    for marker in sensitive_markers {
        if let Some(pos) = cleaned.find(marker) {
            let value_start = pos + marker.len();
            let value_end = cleaned[value_start..]
                .find(|c: char| c.is_whitespace() || c == ',' || c == '&' || c == ';')
                .map(|rel| value_start + rel)
                .unwrap_or(cleaned.len());
            cleaned.replace_range(value_start..value_end, "[REDACTED]");
        }
    }

    // Mask AWS access key prefixes (AKIA / ASIA).
    for prefix in ["AKIA", "ASIA"] {
        while let Some(pos) = cleaned.find(prefix) {
            let end = (pos + 20).min(cleaned.len());
            cleaned.replace_range(pos..end, "[REDACTED_AWS_KEY]");
        }
    }

    if cleaned.len() > MAX_SANITIZED_ERROR_LEN {
        cleaned.truncate(MAX_SANITIZED_ERROR_LEN);
        cleaned.push_str("...");
    }
    cleaned
}

// ============================================================================
// Issue #1787: Per-shard Kinesis checkpoints with bounded failover recovery
// ============================================================================

/// Maximum length of a Kinesis stream or shard identifier.
pub const MAX_KINESIS_SHARD_ID_LEN: usize = 128;
/// Maximum length of a Kinesis sequence number (arbitrary-precision decimal digits).
pub const MAX_KINESIS_SEQUENCE_NUMBER_LEN: usize = 128;
/// Maximum Kinesis record payload size (1 MiB, AWS PutRecord limit).
pub const MAX_KINESIS_PAYLOAD_BYTES: usize = 1_048_576;
/// Hard upper bound on failover recovery retries per shard attempt.
pub const MAX_KINESIS_FAILOVER_RETRIES: u32 = 5;
/// Hard upper bound on failover backoff delay.
pub const MAX_KINESIS_FAILOVER_BACKOFF: Duration = Duration::from_secs(30);
/// Default shard lease duration before failover can reclaim the shard.
pub const DEFAULT_KINESIS_LEASE_TTL: Duration = Duration::from_secs(30);

/// Lifecycle state of a persisted per-shard Kinesis checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointState {
    Active,
    Recovering,
    Exhausted,
    Closed,
}

/// Persisted per-shard Kinesis checkpoint record (Issue #1787).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ShardCheckpoint {
    pub stream_name: String,
    pub shard_id: String,
    pub sequence_number: String,
    pub owner_id: String,
    pub lease_expires_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    pub failover_attempts: u32,
    pub state: CheckpointState,
}

/// Bounded failover recovery policy for Kinesis shards (Issue #1787).
#[derive(Debug, Clone)]
pub struct KinesisFailoverPolicy {
    pub max_failover_retries: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub lease_ttl: Duration,
    pub max_payload_bytes: usize,
}

impl Default for KinesisFailoverPolicy {
    fn default() -> Self {
        Self {
            max_failover_retries: 3,
            initial_backoff: Duration::from_millis(200),
            max_backoff: MAX_KINESIS_FAILOVER_BACKOFF,
            lease_ttl: DEFAULT_KINESIS_LEASE_TTL,
            max_payload_bytes: MAX_KINESIS_PAYLOAD_BYTES,
        }
    }
}

impl KinesisFailoverPolicy {
    /// Construct a policy with all bounds clamped to safe operational limits.
    pub fn bounded(
        max_failover_retries: u32,
        initial_backoff: Duration,
        max_backoff: Duration,
        lease_ttl: Duration,
        max_payload_bytes: usize,
    ) -> Self {
        let clamped_retries = max_failover_retries.clamp(1, MAX_KINESIS_FAILOVER_RETRIES);
        let clamped_max_backoff = max_backoff
            .max(Duration::from_millis(50))
            .min(MAX_KINESIS_FAILOVER_BACKOFF);
        let clamped_initial = initial_backoff
            .max(Duration::from_millis(10))
            .min(clamped_max_backoff);
        let clamped_lease = lease_ttl
            .max(Duration::from_secs(5))
            .min(Duration::from_secs(300));
        let clamped_payload = max_payload_bytes.clamp(1, MAX_KINESIS_PAYLOAD_BYTES);

        Self {
            max_failover_retries: clamped_retries,
            initial_backoff: clamped_initial,
            max_backoff: clamped_max_backoff,
            lease_ttl: clamped_lease,
            max_payload_bytes: clamped_payload,
        }
    }

    /// Bounded exponential backoff for failover attempt `attempt` (1-indexed).
    pub fn backoff_for_attempt(&self, attempt: u32) -> Duration {
        if attempt == 0 {
            return Duration::ZERO;
        }
        let mult = 2u32.saturating_pow(attempt.saturating_sub(1).min(10));
        let raw = self.initial_backoff.saturating_mul(mult);
        raw.min(self.max_backoff)
    }
}

/// Validate a Kinesis stream name (1..=128 chars, `[a-zA-Z0-9_.-]`).
pub fn validate_kinesis_stream_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_KINESIS_SHARD_ID_LEN {
        return Err("invalid kinesis stream_name: must be 1..=128 characters".into());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err("invalid kinesis stream_name: contains disallowed characters".into());
    }
    Ok(trimmed.to_string())
}

/// Validate a Kinesis shard identifier (e.g. `shardId-000000000000`).
pub fn validate_kinesis_shard_id(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_KINESIS_SHARD_ID_LEN {
        return Err("invalid kinesis shard_id: must be 1..=128 characters".into());
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err("invalid kinesis shard_id: contains disallowed characters".into());
    }
    Ok(trimmed.to_string())
}

/// Validate a Kinesis sequence number (non-empty decimal digits, <= 128 chars).
pub fn validate_kinesis_sequence_number(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_KINESIS_SEQUENCE_NUMBER_LEN {
        return Err("invalid kinesis sequence_number: must be 1..=128 digits".into());
    }
    if !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid kinesis sequence_number: must contain only ASCII digits".into());
    }
    Ok(trimmed.to_string())
}

/// Validate a Kinesis record payload size against the configured byte limit.
pub fn validate_kinesis_payload(payload_bytes: usize, max_bytes: usize) -> Result<(), String> {
    let bound = max_bytes.min(MAX_KINESIS_PAYLOAD_BYTES);
    if payload_bytes == 0 {
        return Err("kinesis payload must not be empty".into());
    }
    if payload_bytes > bound {
        return Err(format!(
            "kinesis payload size {payload_bytes} exceeds bound of {bound} bytes"
        ));
    }
    Ok(())
}

/// Compare two validated Kinesis decimal sequence numbers numerically.
fn compare_sequence_numbers(a: &str, b: &str) -> std::cmp::Ordering {
    let a_trimmed = a.trim_start_matches('0');
    let b_trimmed = b.trim_start_matches('0');
    a_trimmed
        .len()
        .cmp(&b_trimmed.len())
        .then_with(|| a_trimmed.cmp(b_trimmed))
}

/// Storage abstraction for per-shard Kinesis checkpoints (enables mocked tests
/// and DB-backed persistence).
pub trait KinesisCheckpointStore: Send + Sync {
    fn save_checkpoint(&self, checkpoint: &ShardCheckpoint) -> Result<(), String>;
    fn load_checkpoint(
        &self,
        stream_name: &str,
        shard_id: &str,
    ) -> Result<Option<ShardCheckpoint>, String>;
    fn list_checkpoints(&self, stream_name: &str) -> Result<Vec<ShardCheckpoint>, String>;
}

/// Thread-safe in-memory checkpoint store for unit and integration tests.
#[derive(Debug, Default)]
pub struct InMemoryKinesisCheckpointStore {
    inner: std::sync::Mutex<std::collections::HashMap<(String, String), ShardCheckpoint>>,
}

impl InMemoryKinesisCheckpointStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl KinesisCheckpointStore for InMemoryKinesisCheckpointStore {
    fn save_checkpoint(&self, checkpoint: &ShardCheckpoint) -> Result<(), String> {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.insert(
            (checkpoint.stream_name.clone(), checkpoint.shard_id.clone()),
            checkpoint.clone(),
        );
        Ok(())
    }

    fn load_checkpoint(
        &self,
        stream_name: &str,
        shard_id: &str,
    ) -> Result<Option<ShardCheckpoint>, String> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .get(&(stream_name.to_string(), shard_id.to_string()))
            .cloned())
    }

    fn list_checkpoints(&self, stream_name: &str) -> Result<Vec<ShardCheckpoint>, String> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out: Vec<ShardCheckpoint> = guard
            .values()
            .filter(|cp| cp.stream_name == stream_name)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.shard_id.cmp(&b.shard_id));
        Ok(out)
    }
}

/// Outcome of a bounded Kinesis shard failover recovery attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KinesisFailoverOutcome {
    Recovered {
        checkpoint: ShardCheckpoint,
        attempts: u32,
    },
    Exhausted {
        checkpoint: ShardCheckpoint,
        attempts: u32,
        error: String,
    },
}

/// Coordinates per-shard Kinesis checkpoint persistence and bounded failover
/// recovery (Issue #1787).
pub struct KinesisCheckpointCoordinator<S: KinesisCheckpointStore> {
    store: S,
    policy: KinesisFailoverPolicy,
}

impl<S: KinesisCheckpointStore> KinesisCheckpointCoordinator<S> {
    pub fn new(store: S, policy: KinesisFailoverPolicy) -> Self {
        Self { store, policy }
    }

    pub fn policy(&self) -> &KinesisFailoverPolicy {
        &self.policy
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Persist a validated checkpoint for `(stream_name, shard_id)`.
    /// Enforces monotonic sequence progression and bounded payload size.
    pub fn commit_checkpoint(
        &self,
        stream_name: &str,
        shard_id: &str,
        sequence_number: &str,
        owner_id: &str,
        payload_bytes: usize,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<ShardCheckpoint, String> {
        let stream_name = validate_kinesis_stream_name(stream_name)?;
        let shard_id = validate_kinesis_shard_id(shard_id)?;
        let sequence_number = validate_kinesis_sequence_number(sequence_number)?;
        let owner_id = owner_id.trim();
        if owner_id.is_empty() || owner_id.len() > 128 {
            return Err("invalid owner_id: must be 1..=128 characters".into());
        }
        validate_kinesis_payload(payload_bytes, self.policy.max_payload_bytes)?;

        if let Some(existing) = self.store.load_checkpoint(&stream_name, &shard_id)? {
            if existing.state == CheckpointState::Closed {
                return Err("cannot advance checkpoint on a closed shard".into());
            }
            if existing.owner_id != owner_id && existing.lease_expires_at > now {
                return Err("shard lease is actively held by another worker".into());
            }
            if compare_sequence_numbers(&sequence_number, &existing.sequence_number)
                == std::cmp::Ordering::Less
            {
                return Err("sequence_number regression rejected".into());
            }
        }

        let lease_ttl = chrono::Duration::from_std(self.policy.lease_ttl)
            .unwrap_or_else(|_| chrono::Duration::seconds(30));
        let checkpoint = ShardCheckpoint {
            stream_name,
            shard_id,
            sequence_number,
            owner_id: owner_id.to_string(),
            lease_expires_at: now + lease_ttl,
            updated_at: now,
            failover_attempts: 0,
            state: CheckpointState::Active,
        };
        self.store.save_checkpoint(&checkpoint)?;
        Ok(checkpoint)
    }

    /// Reclaim an expired (or unowned) shard lease and execute bounded failover
    /// recovery up to `policy.max_failover_retries`.
    ///
    /// `recover_fn` receives the last persisted sequence number (if any) and
    /// attempt number (1-indexed), returning the newly verified sequence number
    /// or a provider error string (which is sanitized before persistence/logging).
    pub fn recover_shard_with_failover<F>(
        &self,
        stream_name: &str,
        shard_id: &str,
        new_owner_id: &str,
        now: chrono::DateTime<chrono::Utc>,
        mut recover_fn: F,
    ) -> Result<KinesisFailoverOutcome, String>
    where
        F: FnMut(Option<&str>, u32) -> Result<String, String>,
    {
        let stream_name = validate_kinesis_stream_name(stream_name)?;
        let shard_id = validate_kinesis_shard_id(shard_id)?;
        let new_owner_id = new_owner_id.trim();
        if new_owner_id.is_empty() || new_owner_id.len() > 128 {
            return Err("invalid new_owner_id: must be 1..=128 characters".into());
        }

        let existing = self.store.load_checkpoint(&stream_name, &shard_id)?;
        if let Some(ref cp) = existing {
            if cp.state == CheckpointState::Closed {
                return Err("cannot fail over a closed shard".into());
            }
            if cp.owner_id != new_owner_id && cp.lease_expires_at > now {
                return Err("shard lease has not expired; failover denied".into());
            }
        }

        let last_seq = existing.as_ref().map(|c| c.sequence_number.clone());
        let lease_ttl = chrono::Duration::from_std(self.policy.lease_ttl)
            .unwrap_or_else(|_| chrono::Duration::seconds(30));

        let mut last_error = String::new();
        for attempt in 1..=self.policy.max_failover_retries {
            match recover_fn(last_seq.as_deref(), attempt) {
                Ok(new_seq) => {
                    let validated_seq = validate_kinesis_sequence_number(&new_seq)?;
                    let recovered = ShardCheckpoint {
                        stream_name,
                        shard_id,
                        sequence_number: validated_seq,
                        owner_id: new_owner_id.to_string(),
                        lease_expires_at: now + lease_ttl,
                        updated_at: now,
                        failover_attempts: 0,
                        state: CheckpointState::Active,
                    };
                    self.store.save_checkpoint(&recovered)?;
                    return Ok(KinesisFailoverOutcome::Recovered {
                        checkpoint: recovered,
                        attempts: attempt,
                    });
                }
                Err(raw_err) => {
                    last_error = sanitize_provider_error(&raw_err);
                    let recovering_cp = ShardCheckpoint {
                        stream_name: stream_name.clone(),
                        shard_id: shard_id.clone(),
                        sequence_number: last_seq.clone().unwrap_or_else(|| "0".to_string()),
                        owner_id: new_owner_id.to_string(),
                        lease_expires_at: now + lease_ttl,
                        updated_at: now,
                        failover_attempts: attempt,
                        state: if attempt == self.policy.max_failover_retries {
                            CheckpointState::Exhausted
                        } else {
                            CheckpointState::Recovering
                        },
                    };
                    self.store.save_checkpoint(&recovering_cp)?;
                    if attempt == self.policy.max_failover_retries {
                        return Ok(KinesisFailoverOutcome::Exhausted {
                            checkpoint: recovering_cp,
                            attempts: attempt,
                            error: last_error,
                        });
                    }
                }
            }
        }

        unreachable!("max_failover_retries is always >= 1")
    }
}

// ============================================================================
// Issue #1788: Redis Cluster topology refresh for the event publisher
// ============================================================================

/// Total hash slots in a Redis Cluster.
pub const REDIS_CLUSTER_SLOTS: u16 = 16_384;
/// Maximum number of cluster nodes accepted in a single topology snapshot.
pub const MAX_REDIS_TOPOLOGY_NODES: usize = 256;
/// Maximum redirect / retry attempts for a single Redis Cluster publish.
pub const MAX_REDIS_REDIRECT_RETRIES: u32 = 5;
/// Maximum Redis event payload size (512 KiB).
pub const MAX_REDIS_EVENT_PAYLOAD_BYTES: usize = 512 * 1024;
/// Minimum cooldown between routine topology refreshes.
pub const MIN_TOPOLOGY_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
/// Default topology refresh TTL.
pub const DEFAULT_TOPOLOGY_REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// Strip any embedded credentials from a Redis endpoint URI so passwords and
/// usernames are never logged or returned in API responses.
pub fn sanitize_redis_endpoint(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if let Some(host) = parsed.host_str() {
            let port = parsed.port().unwrap_or(6379);
            return format!("{host}:{port}");
        }
    }
    if let Some((_, after_at)) = trimmed.rsplit_once('@') {
        return after_at.to_string();
    }
    trimmed.to_string()
}

/// Standard Redis Cluster CRC16-CCITT (XModem, poly 0x1021) hash slot
/// calculation, including `{hash_tag}` extraction.
pub fn redis_hash_slot(key: &str) -> u16 {
    let bytes = key.as_bytes();
    let slice = if let Some(open) = bytes.iter().position(|&b| b == b'{') {
        if let Some(close_rel) = bytes[open + 1..].iter().position(|&b| b == b'}') {
            if close_rel > 0 {
                &bytes[open + 1..open + 1 + close_rel]
            } else {
                bytes
            }
        } else {
            bytes
        }
    } else {
        bytes
    };

    let mut crc: u16 = 0;
    for &byte in slice {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc % REDIS_CLUSTER_SLOTS
}

/// Inclusive Redis Cluster hash-slot range `[start, end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedisSlotRange {
    pub start: u16,
    pub end: u16,
}

impl RedisSlotRange {
    pub fn contains(&self, slot: u16) -> bool {
        slot >= self.start && slot <= self.end
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.start > self.end || self.end >= REDIS_CLUSTER_SLOTS {
            return Err("invalid redis cluster slot range".into());
        }
        Ok(())
    }
}

/// Sanitized Redis Cluster node metadata (host:port only, never credentials).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedisClusterNode {
    pub node_id: String,
    pub address: String,
    pub slots: Vec<RedisSlotRange>,
    pub is_primary: bool,
}

/// Snapshot of a Redis Cluster's slot-to-node topology (Issue #1788).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedisClusterTopology {
    pub epoch: u64,
    pub nodes: Vec<RedisClusterNode>,
    pub refreshed_at: chrono::DateTime<chrono::Utc>,
}

impl RedisClusterTopology {
    /// Validate topology invariants and reject oversized or credential-bearing snapshots.
    pub fn validate(&self) -> Result<(), String> {
        if self.nodes.is_empty() {
            return Err("redis cluster topology must contain at least one node".into());
        }
        if self.nodes.len() > MAX_REDIS_TOPOLOGY_NODES {
            return Err(format!(
                "redis cluster topology exceeds max of {MAX_REDIS_TOPOLOGY_NODES} nodes"
            ));
        }
        let mut has_primary = false;
        for node in &self.nodes {
            if node.address.trim().is_empty() || node.address.contains('@') {
                return Err("invalid redis cluster node address".into());
            }
            if node.is_primary {
                has_primary = true;
            }
            for range in &node.slots {
                range.validate()?;
            }
        }
        if !has_primary {
            return Err("redis cluster topology has no primary nodes".into());
        }
        Ok(())
    }

    /// Look up the primary node owning `slot`.
    pub fn node_for_slot(&self, slot: u16) -> Option<&RedisClusterNode> {
        self.nodes
            .iter()
            .find(|n| n.is_primary && n.slots.iter().any(|r| r.contains(slot)))
    }
}

/// Typed Redis Cluster publish / topology errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RedisPublishError {
    Moved { slot: u16, target_address: String },
    Ask { slot: u16, target_address: String },
    ClusterDown(String),
    Timeout(String),
    PayloadTooLarge { size: usize, max: usize },
    InvalidKey(String),
    Transport(String),
}

/// Result metadata returned after a successful Redis Cluster event publish.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RedisPublishOutcome {
    pub channel: String,
    pub slot: u16,
    pub node_address: String,
    pub attempts: u32,
    pub topology_refreshes: u32,
    pub epoch: u64,
}

/// Transport abstraction for Redis Cluster topology discovery and publishing
/// (enables deterministic mocked integration tests).
pub trait RedisClusterTransport: Send + Sync {
    fn fetch_topology(&self) -> Result<RedisClusterTopology, RedisPublishError>;
    fn publish_to_node(
        &self,
        node_address: &str,
        channel: &str,
        payload: &[u8],
    ) -> Result<(), RedisPublishError>;
}

/// Bounded configuration for [`RedisClusterEventPublisher`].
#[derive(Debug, Clone)]
pub struct RedisClusterPublisherConfig {
    pub max_retries: u32,
    pub refresh_interval: Duration,
    pub max_payload_bytes: usize,
}

impl Default for RedisClusterPublisherConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            refresh_interval: DEFAULT_TOPOLOGY_REFRESH_INTERVAL,
            max_payload_bytes: MAX_REDIS_EVENT_PAYLOAD_BYTES,
        }
    }
}

impl RedisClusterPublisherConfig {
    pub fn bounded(
        max_retries: u32,
        refresh_interval: Duration,
        max_payload_bytes: usize,
    ) -> Self {
        Self {
            max_retries: max_retries.clamp(1, MAX_REDIS_REDIRECT_RETRIES),
            refresh_interval: refresh_interval
                .max(MIN_TOPOLOGY_REFRESH_INTERVAL)
                .min(Duration::from_secs(3_600)),
            max_payload_bytes: max_payload_bytes.clamp(1, MAX_REDIS_EVENT_PAYLOAD_BYTES),
        }
    }
}

/// Event publisher backed by Redis Cluster with bounded, automatic topology
/// refresh on staleness, `MOVED` redirects, and `CLUSTERDOWN` recovery
/// (Issue #1788).
pub struct RedisClusterEventPublisher<T: RedisClusterTransport> {
    transport: T,
    config: RedisClusterPublisherConfig,
    topology: std::sync::RwLock<Option<RedisClusterTopology>>,
    refresh_count: std::sync::atomic::AtomicU64,
}

impl<T: RedisClusterTransport> RedisClusterEventPublisher<T> {
    pub fn new(transport: T, config: RedisClusterPublisherConfig) -> Self {
        Self {
            transport,
            config,
            topology: std::sync::RwLock::new(None),
            refresh_count: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn current_topology(&self) -> Option<RedisClusterTopology> {
        self.topology
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn topology_refresh_count(&self) -> u64 {
        self.refresh_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Refresh the cached cluster topology from the transport.
    /// Respects `config.refresh_interval` unless `force` is `true` or no
    /// topology has been loaded yet.
    pub fn refresh_topology(
        &self,
        force: bool,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RedisClusterTopology, String> {
        if !force {
            if let Some(existing) = self.current_topology() {
                let elapsed = now
                    .signed_duration_since(existing.refreshed_at)
                    .to_std()
                    .unwrap_or(Duration::ZERO);
                if elapsed < self.config.refresh_interval {
                    return Ok(existing);
                }
            }
        }

        let mut fetched = self.transport.fetch_topology().map_err(|e| match e {
            RedisPublishError::Timeout(msg)
            | RedisPublishError::ClusterDown(msg)
            | RedisPublishError::Transport(msg) => sanitize_provider_error(&msg),
            other => format!("topology refresh failed: {other:?}"),
        })?;

        // Sanitize all node addresses before validation & caching.
        for node in &mut fetched.nodes {
            node.address = sanitize_redis_endpoint(&node.address);
        }
        fetched.refreshed_at = now;
        fetched.validate()?;

        {
            let mut guard = self
                .topology
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(ref existing) = *guard {
                if !force && fetched.epoch < existing.epoch {
                    return Ok(existing.clone());
                }
            }
            *guard = Some(fetched.clone());
        }

        self.refresh_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(fetched)
    }

    /// Publish an event payload to the Redis Cluster primary owning `channel`'s
    /// hash slot, performing bounded topology refreshes on `MOVED` / `CLUSTERDOWN`
    /// or staleness.
    pub fn publish_event(
        &self,
        channel: &str,
        payload: &[u8],
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<RedisPublishOutcome, String> {
        let channel = channel.trim();
        if channel.is_empty() || channel.len() > 256 {
            return Err("invalid redis channel: must be 1..=256 characters".into());
        }
        if payload.is_empty() {
            return Err("redis event payload must not be empty".into());
        }
        if payload.len() > self.config.max_payload_bytes {
            return Err(format!(
                "redis event payload size {} exceeds bound of {} bytes",
                payload.len(),
                self.config.max_payload_bytes
            ));
        }

        let slot = redis_hash_slot(channel);
        let mut refreshes_this_call: u32 = 0;

        // Ensure topology is present and not stale.
        let needs_initial_or_stale = match self.current_topology() {
            None => true,
            Some(ref topo) => {
                let elapsed = now
                    .signed_duration_since(topo.refreshed_at)
                    .to_std()
                    .unwrap_or(Duration::ZERO);
                elapsed >= self.config.refresh_interval
            }
        };
        if needs_initial_or_stale {
            self.refresh_topology(true, now)?;
            refreshes_this_call += 1;
        }

        let mut ask_override: Option<String> = None;

        for attempt in 1..=self.config.max_retries {
            let topo = match self.current_topology() {
                Some(t) => t,
                None => {
                    let t = self.refresh_topology(true, now)?;
                    refreshes_this_call += 1;
                    t
                }
            };

            let target_address = if let Some(addr) = ask_override.take() {
                addr
            } else {
                match topo.node_for_slot(slot) {
                    Some(node) => node.address.clone(),
                    None => {
                        if attempt == self.config.max_retries {
                            return Err(format!("no redis cluster primary owns slot {slot}"));
                        }
                        self.refresh_topology(true, now)?;
                        refreshes_this_call += 1;
                        continue;
                    }
                }
            };

            match self.transport.publish_to_node(&target_address, channel, payload) {
                Ok(()) => {
                    return Ok(RedisPublishOutcome {
                        channel: channel.to_string(),
                        slot,
                        node_address: target_address,
                        attempts: attempt,
                        topology_refreshes: refreshes_this_call,
                        epoch: topo.epoch,
                    });
                }
                Err(RedisPublishError::Moved { .. }) => {
                    if attempt == self.config.max_retries {
                        return Err(format!(
                            "redis cluster MOVED redirect retries exhausted ({} attempts)",
                            self.config.max_retries
                        ));
                    }
                    self.refresh_topology(true, now)?;
                    refreshes_this_call += 1;
                }
                Err(RedisPublishError::Ask { target_address, .. }) => {
                    if attempt == self.config.max_retries {
                        return Err(format!(
                            "redis cluster ASK redirect retries exhausted ({} attempts)",
                            self.config.max_retries
                        ));
                    }
                    // ASK routes only the immediate retry without mutating cached topology.
                    ask_override = Some(sanitize_redis_endpoint(&target_address));
                }
                Err(RedisPublishError::ClusterDown(msg)) => {
                    let safe_msg = sanitize_provider_error(&msg);
                    if attempt == self.config.max_retries {
                        return Err(format!("redis cluster down: {safe_msg}"));
                    }
                    let _ = self.refresh_topology(true, now);
                    refreshes_this_call += 1;
                }
                Err(RedisPublishError::Timeout(msg)) => {
                    let safe_msg = sanitize_provider_error(&msg);
                    if attempt == self.config.max_retries {
                        return Err(format!("redis cluster publish timed out: {safe_msg}"));
                    }
                }
                Err(RedisPublishError::Transport(msg)) => {
                    let safe_msg = sanitize_provider_error(&msg);
                    if attempt == self.config.max_retries {
                        return Err(format!("redis cluster transport error: {safe_msg}"));
                    }
                }
                Err(RedisPublishError::PayloadTooLarge { size, max }) => {
                    return Err(format!(
                        "redis event payload size {size} exceeds bound of {max} bytes"
                    ));
                }
                Err(RedisPublishError::InvalidKey(msg)) => {
                    return Err(sanitize_provider_error(&msg));
                }
            }
        }

        unreachable!("max_retries is always >= 1")
    }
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

    // ── Issue #1787: Kinesis checkpoint & bounded failover tests ─────────────

    #[test]
    fn kinesis_checkpoint_persists_and_enforces_monotonic_sequence() {
        let store = InMemoryKinesisCheckpointStore::new();
        let coord = KinesisCheckpointCoordinator::new(store, KinesisFailoverPolicy::default());
        let now = chrono::Utc::now();

        let cp1 = coord
            .commit_checkpoint("soroban-events", "shardId-000000000000", "1000", "worker-a", 256, now)
            .unwrap();
        assert_eq!(cp1.sequence_number, "1000");
        assert_eq!(cp1.state, CheckpointState::Active);

        // Advancing sequence succeeds.
        let cp2 = coord
            .commit_checkpoint("soroban-events", "shardId-000000000000", "1005", "worker-a", 512, now)
            .unwrap();
        assert_eq!(cp2.sequence_number, "1005");

        // Sequence regression is rejected.
        assert!(coord
            .commit_checkpoint("soroban-events", "shardId-000000000000", "999", "worker-a", 128, now)
            .is_err());

        // Oversized payload is rejected.
        assert!(coord
            .commit_checkpoint(
                "soroban-events",
                "shardId-000000000000",
                "1006",
                "worker-a",
                MAX_KINESIS_PAYLOAD_BYTES + 1,
                now,
            )
            .is_err());
    }

    #[test]
    fn kinesis_failover_recovers_after_transient_timeout_and_bounds_exhaustion() {
        let store = InMemoryKinesisCheckpointStore::new();
        let policy = KinesisFailoverPolicy::bounded(
            3,
            Duration::from_millis(50),
            Duration::from_secs(2),
            Duration::from_secs(10),
            MAX_KINESIS_PAYLOAD_BYTES,
        );
        let coord = KinesisCheckpointCoordinator::new(store, policy);
        let t0 = chrono::Utc::now();

        coord
            .commit_checkpoint("soroban-events", "shardId-000000000001", "500", "worker-a", 128, t0)
            .unwrap();

        // Active lease cannot be stolen before expiry.
        assert!(coord
            .recover_shard_with_failover(
                "soroban-events",
                "shardId-000000000001",
                "worker-b",
                t0 + chrono::Duration::seconds(5),
                |_, _| Ok("501".into()),
            )
            .is_err());

        // After lease expiry, worker-b recovers on attempt 2 after a transient timeout.
        let t_expired = t0 + chrono::Duration::seconds(15);
        let outcome = coord
            .recover_shard_with_failover(
                "soroban-events",
                "shardId-000000000001",
                "worker-b",
                t_expired,
                |last_seq, attempt| {
                    assert_eq!(last_seq, Some("500"));
                    if attempt == 1 {
                        Err("request timeout Credential=AKIAIOSFODNN7EXAMPLE/20261219/us-east-1/kinesis/aws4_request Signature=deadbeef".into())
                    } else {
                        Ok("510".into())
                    }
                },
            )
            .unwrap();
        assert!(matches!(
            outcome,
            KinesisFailoverOutcome::Recovered { ref checkpoint, attempts: 2 }
                if checkpoint.owner_id == "worker-b" && checkpoint.sequence_number == "510"
        ));

        // Exhaustion after bounded retries marks shard Exhausted and redacts secrets.
        let t_expired2 = t_expired + chrono::Duration::seconds(20);
        let exhausted = coord
            .recover_shard_with_failover(
                "soroban-events",
                "shardId-000000000001",
                "worker-c",
                t_expired2,
                |_, _| Err("upstream failure Signature=supersecret999 AKIA1234567890ABCDEF".into()),
            )
            .unwrap();
        match exhausted {
            KinesisFailoverOutcome::Exhausted { checkpoint, attempts, error } => {
                assert_eq!(attempts, 3);
                assert_eq!(checkpoint.state, CheckpointState::Exhausted);
                assert!(!error.contains("supersecret999"));
                assert!(!error.contains("AKIA1234567890ABCDEF"));
            }
            other => panic!("expected Exhausted, got {other:?}"),
        }
    }

    // ── Issue #1788: Redis Cluster topology refresh publisher tests ──────────

    struct MockRedisClusterTransport {
        topologies: std::sync::Mutex<std::collections::VecDeque<Result<RedisClusterTopology, RedisPublishError>>>,
        publish_results: std::sync::Mutex<std::collections::VecDeque<Result<(), RedisPublishError>>>,
        published_nodes: std::sync::Mutex<Vec<String>>,
    }

    impl MockRedisClusterTransport {
        fn new(
            topologies: Vec<Result<RedisClusterTopology, RedisPublishError>>,
            publish_results: Vec<Result<(), RedisPublishError>>,
        ) -> Self {
            Self {
                topologies: std::sync::Mutex::new(topologies.into()),
                publish_results: std::sync::Mutex::new(publish_results.into()),
                published_nodes: std::sync::Mutex::new(Vec::new()),
            }
        }
    }

    impl RedisClusterTransport for MockRedisClusterTransport {
        fn fetch_topology(&self) -> Result<RedisClusterTopology, RedisPublishError> {
            self.topologies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(RedisPublishError::Transport("no mock topology".into())))
        }

        fn publish_to_node(
            &self,
            node_address: &str,
            _channel: &str,
            _payload: &[u8],
        ) -> Result<(), RedisPublishError> {
            self.published_nodes
                .lock()
                .unwrap()
                .push(node_address.to_string());
            self.publish_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(()))
        }
    }

    fn sample_topology(epoch: u64, primary_addr: &str) -> RedisClusterTopology {
        RedisClusterTopology {
            epoch,
            nodes: vec![RedisClusterNode {
                node_id: format!("node-{epoch}"),
                address: primary_addr.to_string(),
                slots: vec![RedisSlotRange {
                    start: 0,
                    end: REDIS_CLUSTER_SLOTS - 1,
                }],
                is_primary: true,
            }],
            refreshed_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn redis_hash_slot_supports_hash_tags_and_redacts_endpoints() {
        assert_eq!(redis_hash_slot("events:{contractA}:1"), redis_hash_slot("events:{contractA}:2"));
        assert!(redis_hash_slot("soroban:events") < REDIS_CLUSTER_SLOTS);
        assert_eq!(
            sanitize_redis_endpoint("rediss://admin:s3cr3t@redis-01.internal:6379"),
            "redis-01.internal:6379"
        );
    }

    #[test]
    fn redis_cluster_publisher_refreshes_topology_on_moved_and_handles_ask() {
        let now = chrono::Utc::now();
        let transport = MockRedisClusterTransport::new(
            vec![
                Ok(sample_topology(1, "redis://user:pw@node1.local:6379")),
                Ok(sample_topology(2, "node2.local:6379")),
            ],
            vec![
                Err(RedisPublishError::Moved {
                    slot: redis_hash_slot("soroban:events"),
                    target_address: "node2.local:6379".into(),
                }),
                Ok(()),
                Err(RedisPublishError::Ask {
                    slot: redis_hash_slot("soroban:events"),
                    target_address: "node3.local:6379".into(),
                }),
                Ok(()),
            ],
        );
        let publisher =
            RedisClusterEventPublisher::new(transport, RedisClusterPublisherConfig::default());

        // First publish hits MOVED -> refreshes topology to epoch 2 -> succeeds on node2.
        let out1 = publisher
            .publish_event("soroban:events", b"{\"id\":1}", now)
            .unwrap();
        assert_eq!(out1.node_address, "node2.local:6379");
        assert_eq!(out1.epoch, 2);
        assert_eq!(out1.attempts, 2);
        assert_eq!(out1.topology_refreshes, 2);

        // Second publish hits ASK -> routes one-off to node3 without refreshing cached epoch 2.
        let out2 = publisher
            .publish_event("soroban:events", b"{\"id\":2}", now)
            .unwrap();
        assert_eq!(out2.node_address, "node3.local:6379");
        assert_eq!(out2.epoch, 2);
        assert_eq!(out2.topology_refreshes, 0);
        assert_eq!(publisher.current_topology().unwrap().nodes[0].address, "node2.local:6379");
    }

    #[test]
    fn redis_cluster_publisher_bounds_timeout_and_payload_size() {
        let now = chrono::Utc::now();
        let transport = MockRedisClusterTransport::new(
            vec![Ok(sample_topology(1, "node1.local:6379"))],
            vec![
                Err(RedisPublishError::Timeout("timeout AUTH supersecretpw".into())),
                Err(RedisPublishError::Timeout("timeout AUTH supersecretpw".into())),
            ],
        );
        let cfg = RedisClusterPublisherConfig::bounded(2, Duration::from_secs(10), 1024);
        let publisher = RedisClusterEventPublisher::new(transport, cfg);

        // Oversized payload rejected before network I/O.
        let big = vec![b'x'; 2048];
        assert!(publisher.publish_event("soroban:events", &big, now).is_err());

        // Bounded timeout failure redacts credentials.
        let err = publisher
            .publish_event("soroban:events", b"{\"ok\":true}", now)
            .unwrap_err();
        assert!(err.contains("timed out"));
        assert!(!err.contains("supersecretpw"));
    }
}
