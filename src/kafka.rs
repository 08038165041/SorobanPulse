//! Kafka producer integration (feature = "kafka") and Schema Registry
//! validation hooks (issue #1784).
//!
//! Defines a `KafkaPublisher` trait so the indexer can be tested with a mock
//! without pulling in the real rdkafka machinery, plus a
//! [`SchemaRegistryValidator`] hook and [`ValidatingKafkaPublisher`] decorator
//! that validate event payloads against a Confluent-compatible Schema Registry
//! before publishing.

use crate::models::SorobanEvent;
use async_trait::async_trait;
use jsonschema::{Draft, JSONSchema};
use serde::Deserialize;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// Publish a single event to Kafka.
#[async_trait]
pub trait KafkaPublisher: Send + Sync {
    async fn publish(&self, topic: &str, event: &SorobanEvent) -> Result<(), String>;
}

// ── Schema Registry validation hooks (issue #1784) ───────────────────────────

/// Maximum number of compiled schemas retained in the in-memory cache.
const SCHEMA_CACHE_MAX_ENTRIES: usize = 256;
/// Maximum response body size read from Schema Registry (512 KiB).
const MAX_REGISTRY_RESPONSE_BYTES: usize = 512 * 1024;
/// Maximum validation error messages included in a single rejection.
const MAX_VALIDATION_ERRORS: usize = 10;

/// Subject naming strategy used when querying Schema Registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SubjectNameStrategy {
    /// `<topic>-value` (Confluent default).
    #[default]
    TopicName,
    /// `<event_type>`.
    RecordName,
    /// `<topic>-<event_type>`.
    TopicRecordName,
}

impl SubjectNameStrategy {
    /// Compute the Schema Registry subject name for a topic and event.
    #[must_use]
    pub fn subject_for(self, topic: &str, event: &SorobanEvent) -> String {
        match self {
            Self::TopicName => format!("{topic}-value"),
            Self::RecordName => event.event_type.clone(),
            Self::TopicRecordName => format!("{topic}-{}", event.event_type),
        }
    }
}

/// Configuration for the HTTP Schema Registry validation hook.
///
/// Implements a custom [`fmt::Debug`] that redacts `auth_password` so
/// credentials are never emitted to logs or error reports.
#[derive(Clone)]
pub struct SchemaRegistryConfig {
    /// Base URL of the Confluent-compatible Schema Registry.
    pub registry_url: String,
    /// Strategy for deriving the subject name from topic/event.
    pub subject_strategy: SubjectNameStrategy,
    /// Per-request HTTP timeout in milliseconds (clamped `100..=30_000`).
    pub timeout_ms: u64,
    /// Maximum retry attempts on transient 5xx / timeout errors (clamped `0..=5`).
    pub max_retries: u32,
    /// Maximum serialized Kafka event payload size in bytes (clamped `1024..=10_485_760`).
    pub max_payload_bytes: usize,
    /// When true, publish even if validation fails (default `false` = fail-closed).
    pub fail_open: bool,
    /// Optional HTTP Basic Auth username.
    pub auth_username: Option<String>,
    /// Optional HTTP Basic Auth password/API secret (redacted in `Debug`).
    pub auth_password: Option<String>,
    /// Schema cache TTL in seconds (clamped `1..=86_400`, default 300).
    pub cache_ttl_secs: u64,
}

impl fmt::Debug for SchemaRegistryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaRegistryConfig")
            .field("registry_url", &self.registry_url)
            .field("subject_strategy", &self.subject_strategy)
            .field("timeout_ms", &self.timeout_ms)
            .field("max_retries", &self.max_retries)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("fail_open", &self.fail_open)
            .field("auth_username", &self.auth_username.as_ref().map(|_| "[SET]"))
            .field(
                "auth_password",
                &self.auth_password.as_ref().map(|_| "[REDACTED]"),
            )
            .field("cache_ttl_secs", &self.cache_ttl_secs)
            .finish()
    }
}

impl SchemaRegistryConfig {
    /// Create a configuration with safe defaults for the given `registry_url`.
    #[must_use]
    pub fn new(registry_url: impl Into<String>) -> Self {
        Self {
            registry_url: registry_url.into(),
            subject_strategy: SubjectNameStrategy::TopicName,
            timeout_ms: 3_000,
            max_retries: 2,
            max_payload_bytes: 1_048_576,
            fail_open: false,
            auth_username: None,
            auth_password: None,
            cache_ttl_secs: 300,
        }
    }

    /// Validate that the registry URL is well-formed (`http` or `https` with host).
    pub fn validate(&self) -> Result<(), String> {
        let parsed = url::Url::parse(self.registry_url.trim())
            .map_err(|_| "invalid schema registry URL".to_string())?;
        match parsed.scheme() {
            "http" | "https" => {}
            _ => return Err("schema registry URL must use http or https".to_string()),
        }
        if parsed.host_str().is_none() {
            return Err("schema registry URL must include a host".to_string());
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(
                "schema registry URL must not embed credentials; use dedicated auth config"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// Successful schema validation metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaValidationOutcome {
    pub subject: String,
    pub schema_id: Option<u32>,
    pub version: Option<u32>,
    pub cache_hit: bool,
}

/// Errors produced by [`SchemaRegistryValidator`]. Never contains secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaValidationError {
    PayloadTooLarge { size: usize, max: usize },
    InvalidPayload(String),
    SchemaNotFound { subject: String },
    SchemaMismatch { subject: String, violations: Vec<String> },
    InvalidRegistrySchema { subject: String, reason: String },
    RegistryTimeout { subject: String, attempts: u32 },
    RegistryHttpError { subject: String, status: u16 },
    RegistryUnavailable { subject: String, reason: String },
}

impl fmt::Display for SchemaValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PayloadTooLarge { size, max } => {
                write!(f, "Kafka event payload size {size} exceeds max {max} bytes")
            }
            Self::InvalidPayload(msg) => write!(f, "invalid Kafka event JSON payload: {msg}"),
            Self::SchemaNotFound { subject } => {
                write!(f, "schema not found in registry for subject '{subject}'")
            }
            Self::SchemaMismatch { subject, violations } => {
                write!(
                    f,
                    "event failed schema validation for subject '{subject}': {}",
                    violations.join("; ")
                )
            }
            Self::InvalidRegistrySchema { subject, reason } => {
                write!(
                    f,
                    "registry returned invalid JSON schema for subject '{subject}': {reason}"
                )
            }
            Self::RegistryTimeout { subject, attempts } => {
                write!(
                    f,
                    "schema registry timed out for subject '{subject}' after {attempts} attempt(s)"
                )
            }
            Self::RegistryHttpError { subject, status } => {
                write!(
                    f,
                    "schema registry returned HTTP {status} for subject '{subject}'"
                )
            }
            Self::RegistryUnavailable { subject, reason } => {
                write!(
                    f,
                    "schema registry unavailable for subject '{subject}': {reason}"
                )
            }
        }
    }
}

impl std::error::Error for SchemaValidationError {}

/// Hook interface for validating Kafka events against a Schema Registry before
/// publishing.
#[async_trait]
pub trait SchemaRegistryValidator: Send + Sync {
    async fn validate(
        &self,
        topic: &str,
        event: &SorobanEvent,
        payload: &[u8],
    ) -> Result<SchemaValidationOutcome, SchemaValidationError>;
}

#[derive(Deserialize)]
struct ConfluentSchemaResponse {
    #[serde(default)]
    id: Option<u32>,
    #[serde(default)]
    version: Option<u32>,
    schema: String,
}

struct CachedSchema {
    compiled: Arc<JSONSchema>,
    schema_id: Option<u32>,
    version: Option<u32>,
    fetched_at: Instant,
}

/// Confluent-compatible HTTP Schema Registry validator with bounded retries,
/// bounded payload checks, and TTL-bounded compiled schema caching (issue #1784).
pub struct HttpSchemaRegistryValidator {
    config: SchemaRegistryConfig,
    client: reqwest::Client,
    cache: Mutex<HashMap<String, CachedSchema>>,
}

impl HttpSchemaRegistryValidator {
    /// Build a new HTTP Schema Registry validator from `config`.
    pub fn new(config: SchemaRegistryConfig) -> Result<Self, String> {
        config.validate()?;
        let timeout = Duration::from_millis(config.timeout_ms.clamp(100, 30_000));
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| format!("failed to build schema registry HTTP client: {e}"))?;
        Ok(Self {
            config,
            client,
            cache: Mutex::new(HashMap::new()),
        })
    }

    fn get_cached(&self, subject: &str) -> Option<(Arc<JSONSchema>, Option<u32>, Option<u32>)> {
        let ttl = Duration::from_secs(self.config.cache_ttl_secs.clamp(1, 86_400));
        let guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.get(subject)?;
        if entry.fetched_at.elapsed() <= ttl {
            Some((entry.compiled.clone(), entry.schema_id, entry.version))
        } else {
            None
        }
    }

    fn put_cached(
        &self,
        subject: String,
        compiled: Arc<JSONSchema>,
        schema_id: Option<u32>,
        version: Option<u32>,
    ) {
        let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() >= SCHEMA_CACHE_MAX_ENTRIES && !guard.contains_key(&subject) {
            // Evict the oldest entry to keep cache strictly bounded.
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.fetched_at)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
        }
        guard.insert(
            subject,
            CachedSchema {
                compiled,
                schema_id,
                version,
                fetched_at: Instant::now(),
            },
        );
    }

    async fn fetch_and_compile_schema(
        &self,
        subject: &str,
    ) -> Result<(Arc<JSONSchema>, Option<u32>, Option<u32>), SchemaValidationError> {
        let base = self.config.registry_url.trim().trim_end_matches('/');
        let endpoint = format!("{base}/subjects/{subject}/versions/latest");
        let max_retries = self.config.max_retries.clamp(0, 5);
        let total_attempts = max_retries.saturating_add(1);

        let mut last_err = SchemaValidationError::RegistryUnavailable {
            subject: subject.to_string(),
            reason: "no attempts executed".to_string(),
        };

        for attempt in 1..=total_attempts {
            let mut req = self
                .client
                .get(&endpoint)
                .header(reqwest::header::ACCEPT, "application/vnd.schemaregistry.v1+json, application/json");

            if let Some(ref user) = self.config.auth_username {
                req = req.basic_auth(user, self.config.auth_password.as_deref());
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status == reqwest::StatusCode::NOT_FOUND {
                        return Err(SchemaValidationError::SchemaNotFound {
                            subject: subject.to_string(),
                        });
                    }
                    if status.is_client_error() {
                        return Err(SchemaValidationError::RegistryHttpError {
                            subject: subject.to_string(),
                            status: status.as_u16(),
                        });
                    }
                    if status.is_server_error() {
                        last_err = SchemaValidationError::RegistryHttpError {
                            subject: subject.to_string(),
                            status: status.as_u16(),
                        };
                    } else {
                        let body = resp.bytes().await.map_err(|e| {
                            SchemaValidationError::RegistryUnavailable {
                                subject: subject.to_string(),
                                reason: format!("failed reading response body: {e}"),
                            }
                        })?;
                        if body.len() > MAX_REGISTRY_RESPONSE_BYTES {
                            return Err(SchemaValidationError::InvalidRegistrySchema {
                                subject: subject.to_string(),
                                reason: format!(
                                    "schema response exceeds {} bytes",
                                    MAX_REGISTRY_RESPONSE_BYTES
                                ),
                            });
                        }
                        let parsed: ConfluentSchemaResponse =
                            serde_json::from_slice(&body).map_err(|e| {
                                SchemaValidationError::InvalidRegistrySchema {
                                    subject: subject.to_string(),
                                    reason: format!("malformed registry response JSON: {e}"),
                                }
                            })?;
                        let schema_json: serde_json::Value =
                            serde_json::from_str(&parsed.schema).map_err(|e| {
                                SchemaValidationError::InvalidRegistrySchema {
                                    subject: subject.to_string(),
                                    reason: format!("schema field is not valid JSON: {e}"),
                                }
                            })?;
                        let compiled = JSONSchema::options()
                            .with_draft(Draft::Draft7)
                            .compile(&schema_json)
                            .map_err(|e| SchemaValidationError::InvalidRegistrySchema {
                                subject: subject.to_string(),
                                reason: e.to_string(),
                            })?;
                        return Ok((Arc::new(compiled), parsed.id, parsed.version));
                    }
                }
                Err(e) if e.is_timeout() => {
                    last_err = SchemaValidationError::RegistryTimeout {
                        subject: subject.to_string(),
                        attempts: attempt,
                    };
                }
                Err(e) => {
                    // Never include URL/credentials from reqwest error details.
                    let kind = if e.is_connect() {
                        "connection error"
                    } else {
                        "transport error"
                    };
                    last_err = SchemaValidationError::RegistryUnavailable {
                        subject: subject.to_string(),
                        reason: kind.to_string(),
                    };
                }
            }

            if attempt < total_attempts {
                let backoff_ms = (50u64.saturating_mul(1u64 << (attempt - 1))).min(2_000);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }

        Err(last_err)
    }
}

#[async_trait]
impl SchemaRegistryValidator for HttpSchemaRegistryValidator {
    async fn validate(
        &self,
        topic: &str,
        event: &SorobanEvent,
        payload: &[u8],
    ) -> Result<SchemaValidationOutcome, SchemaValidationError> {
        let max_bytes = self.config.max_payload_bytes.clamp(1_024, 10_485_760);
        if payload.len() > max_bytes {
            return Err(SchemaValidationError::PayloadTooLarge {
                size: payload.len(),
                max: max_bytes,
            });
        }

        let instance: serde_json::Value = serde_json::from_slice(payload)
            .map_err(|e| SchemaValidationError::InvalidPayload(e.to_string()))?;

        let subject = self.config.subject_strategy.subject_for(topic, event);
        let (compiled, schema_id, version, cache_hit) =
            if let Some((c, id, ver)) = self.get_cached(&subject) {
                (c, id, ver, true)
            } else {
                let (c, id, ver) = self.fetch_and_compile_schema(&subject).await?;
                self.put_cached(subject.clone(), c.clone(), id, ver);
                (c, id, ver, false)
            };

        if let Err(errors) = compiled.validate(&instance) {
            let violations: Vec<String> = errors
                .take(MAX_VALIDATION_ERRORS)
                .map(|e| e.to_string())
                .collect();
            return Err(SchemaValidationError::SchemaMismatch {
                subject,
                violations,
            });
        }

        Ok(SchemaValidationOutcome {
            subject,
            schema_id,
            version,
            cache_hit,
        })
    }
}

/// Decorator around any [`KafkaPublisher`] that enforces Schema Registry
/// validation before publishing events to Kafka (issue #1784).
pub struct ValidatingKafkaPublisher<P: KafkaPublisher> {
    inner: P,
    validator: Arc<dyn SchemaRegistryValidator>,
    fail_open: bool,
}

impl<P: KafkaPublisher> ValidatingKafkaPublisher<P> {
    /// Wrap `inner` with a [`SchemaRegistryValidator`] hook.
    pub fn new(
        inner: P,
        validator: Arc<dyn SchemaRegistryValidator>,
        fail_open: bool,
    ) -> Self {
        Self {
            inner,
            validator,
            fail_open,
        }
    }
}

#[async_trait]
impl<P: KafkaPublisher> KafkaPublisher for ValidatingKafkaPublisher<P> {
    async fn publish(&self, topic: &str, event: &SorobanEvent) -> Result<(), String> {
        let payload = serde_json::to_vec(event)
            .map_err(|e| format!("Failed to serialize event: {e}"))?;

        match self.validator.validate(topic, event, &payload).await {
            Ok(_outcome) => {
                metrics::counter!(
                    "soroban_pulse_kafka_schema_validation_total",
                    1,
                    "outcome" => "valid"
                );
                self.inner.publish(topic, event).await
            }
            Err(err) => {
                let label = match &err {
                    SchemaValidationError::PayloadTooLarge { .. } => "payload_too_large",
                    SchemaValidationError::SchemaMismatch { .. } => "schema_mismatch",
                    SchemaValidationError::SchemaNotFound { .. } => "schema_not_found",
                    SchemaValidationError::RegistryTimeout { .. } => "timeout",
                    _ => "registry_error",
                };
                metrics::counter!(
                    "soroban_pulse_kafka_schema_validation_total",
                    1,
                    "outcome" => label
                );
                if self.fail_open {
                    tracing::warn!(
                        topic = %topic,
                        contract_id = %event.contract_id,
                        error = %err,
                        "Kafka schema validation failed; publishing anyway due to fail_open=true"
                    );
                    self.inner.publish(topic, event).await
                } else {
                    Err(format!("Schema validation failed for topic '{topic}': {err}"))
                }
            }
        }
    }
}

// ── Real producer (only compiled when the kafka feature is active) ────────────

#[cfg(feature = "kafka")]
pub use real::RdKafkaProducer;

#[cfg(feature = "kafka")]
mod real {
    use super::*;
    use rdkafka::config::ClientConfig;
    use rdkafka::producer::{FutureProducer, FutureRecord};
    use std::time::Duration;

    pub struct RdKafkaProducer {
        inner: FutureProducer,
    }

    impl RdKafkaProducer {
        /// Build a producer from the application config.
        pub fn new(brokers: &str, batch_size: usize, linger_ms: u64) -> Result<Self, String> {
            let producer: FutureProducer = ClientConfig::new()
                .set("bootstrap.servers", brokers)
                .set("batch.size", batch_size.to_string())
                .set("linger.ms", linger_ms.to_string())
                // Async delivery: fire-and-forget with acks=1 for throughput.
                .set("acks", "1")
                .create()
                .map_err(|e| format!("Failed to create Kafka producer: {e}"))?;
            Ok(Self { inner: producer })
        }
    }

    #[async_trait]
    impl super::KafkaPublisher for RdKafkaProducer {
        async fn publish(&self, topic: &str, event: &SorobanEvent) -> Result<(), String> {
            let payload = serde_json::to_string(event)
                .map_err(|e| format!("Failed to serialize event: {e}"))?;
            let key = event.contract_id.as_str();

            self.inner
                .send(
                    FutureRecord::to(topic).key(key).payload(&payload),
                    Duration::from_secs(5),
                )
                .await
                .map(|_| ())
                .map_err(|(e, _)| format!("Kafka delivery failed: {e}"))
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
pub mod tests {
    use super::*;
    use serde_json::Value;
    use std::sync::{Arc, Mutex};

    /// Mock publisher that records every (topic, event) pair it receives.
    #[derive(Clone, Default)]
    pub struct MockKafkaPublisher {
        pub published: Arc<Mutex<Vec<(String, SorobanEvent)>>>,
        /// When set, every publish call returns this error.
        pub fail_with: Arc<Mutex<Option<String>>>,
    }

    #[async_trait]
    impl KafkaPublisher for MockKafkaPublisher {
        async fn publish(&self, topic: &str, event: &SorobanEvent) -> Result<(), String> {
            if let Some(ref msg) = *self.fail_with.lock().unwrap() {
                return Err(msg.clone());
            }
            self.published
                .lock()
                .unwrap()
                .push((topic.to_string(), event.clone()));
            Ok(())
        }
    }

    fn make_event(contract_id: &str) -> SorobanEvent {
        SorobanEvent {
            contract_id: contract_id.to_string(),
            event_type: "contract".to_string(),
            tx_hash: "abc123".to_string(),
            ledger: 42,
            ledger_closed_at: "2026-03-14T00:00:00Z".to_string(),
            value: Value::Null,
            topic: None,
        }
    }

    #[tokio::test]
    async fn mock_records_published_events() {
        let publisher = MockKafkaPublisher::default();
        let event = make_event("CABC");

        publisher.publish("events", &event).await.unwrap();

        let published = publisher.published.lock().unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].0, "events");
        assert_eq!(published[0].1.contract_id, "CABC");
    }

    #[tokio::test]
    async fn mock_uses_contract_id_as_key() {
        // The real producer uses contract_id as the Kafka message key.
        // Verify the mock stores the event with the correct contract_id so
        // downstream assertions can confirm key routing.
        let publisher = MockKafkaPublisher::default();
        let e1 = make_event("CONTRACT_A");
        let e2 = make_event("CONTRACT_B");

        publisher.publish("events", &e1).await.unwrap();
        publisher.publish("events", &e2).await.unwrap();

        let published = publisher.published.lock().unwrap();
        assert_eq!(published[0].1.contract_id, "CONTRACT_A");
        assert_eq!(published[1].1.contract_id, "CONTRACT_B");
    }

    #[tokio::test]
    async fn mock_returns_error_when_configured() {
        let publisher = MockKafkaPublisher::default();
        *publisher.fail_with.lock().unwrap() = Some("broker unavailable".to_string());

        let result = publisher.publish("events", &make_event("CABC")).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("broker unavailable"));
    }

    #[tokio::test]
    async fn failed_publish_does_not_record_event() {
        let publisher = MockKafkaPublisher::default();
        *publisher.fail_with.lock().unwrap() = Some("timeout".to_string());

        let _ = publisher.publish("events", &make_event("CABC")).await;
        assert!(publisher.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn multiple_events_same_topic_all_recorded() {
        let publisher = MockKafkaPublisher::default();
        for i in 0..5 {
            let event = make_event(&format!("CONTRACT_{i}"));
            publisher.publish("my-topic", &event).await.unwrap();
        }
        assert_eq!(publisher.published.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn partition_key_strategy_uses_contract_id() {
        let publisher = MockKafkaPublisher::default();

        let e1 = make_event("CONTRACT_A");
        let e2 = make_event("CONTRACT_B");
        let e3 = make_event("CONTRACT_A");  // Same contract as e1

        publisher.publish("events", &e1).await.unwrap();
        publisher.publish("events", &e2).await.unwrap();
        publisher.publish("events", &e3).await.unwrap();

        let published = publisher.published.lock().unwrap();
        assert_eq!(published.len(), 3);

        // All events with same contract should use same partition key
        assert_eq!(published[0].1.contract_id, published[2].1.contract_id);
        assert_ne!(published[0].1.contract_id, published[1].1.contract_id);
    }

    #[tokio::test]
    async fn topic_name_preserved_in_publication() {
        let publisher = MockKafkaPublisher::default();
        let event = make_event("CABC");

        publisher.publish("custom-topic", &event).await.unwrap();

        let published = publisher.published.lock().unwrap();
        assert_eq!(published[0].0, "custom-topic");
    }

    #[tokio::test]
    async fn error_state_persists_across_calls() {
        let publisher = MockKafkaPublisher::default();
        *publisher.fail_with.lock().unwrap() = Some("simulated failure".to_string());

        let e1 = publisher.publish("events", &make_event("C1")).await;
        let e2 = publisher.publish("events", &make_event("C2")).await;

        assert!(e1.is_err());
        assert!(e2.is_err());
        assert!(publisher.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn event_data_serialization() {
        use serde_json::Value;

        let publisher = MockKafkaPublisher::default();
        let event = SorobanEvent {
            contract_id: "CABC".to_string(),
            event_type: "contract".to_string(),
            tx_hash: "hash123".to_string(),
            ledger: 100,
            ledger_closed_at: "2026-03-14T00:00:00Z".to_string(),
            value: Value::Object({
                let mut map = serde_json::Map::new();
                map.insert("amount".to_string(), Value::String("1000".to_string()));
                map
            }),
            topic: Some(vec!["transfer".to_string()]),
        };

        publisher.publish("events", &event).await.unwrap();

        let published = publisher.published.lock().unwrap();
        assert_eq!(published[0].1.contract_id, "CABC");
        assert_eq!(published[0].1.ledger, 100);
    }

    // ── Issue #1784: Schema Registry validation hook integration tests ───────

    fn sample_event_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "required": ["contract_id", "event_type", "tx_hash", "ledger"],
            "properties": {
                "contract_id": { "type": "string", "minLength": 1 },
                "event_type": { "type": "string", "enum": ["contract", "system", "diagnostic"] },
                "tx_hash": { "type": "string" },
                "ledger": { "type": "integer", "minimum": 1 }
            }
        })
    }

    #[test]
    fn schema_registry_config_redacts_password_in_debug() {
        let mut cfg = SchemaRegistryConfig::new("https://registry.example.com:8081");
        cfg.auth_username = Some("kafka-user".to_string());
        cfg.auth_password = Some("super-secret-token-123".to_string());
        let debug_str = format!("{cfg:?}");
        assert!(!debug_str.contains("super-secret-token-123"));
        assert!(!debug_str.contains("kafka-user"));
        assert!(debug_str.contains("[REDACTED]"));
    }

    #[test]
    fn schema_registry_config_rejects_embedded_url_credentials() {
        let cfg = SchemaRegistryConfig::new("https://user:pass@registry.example.com:8081");
        assert!(cfg.validate().is_err());
        let bad_scheme = SchemaRegistryConfig::new("ftp://registry.example.com");
        assert!(bad_scheme.validate().is_err());
    }

    #[tokio::test]
    async fn schema_registry_mocked_success_validates_and_caches_schema() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let body = serde_json::json!({
            "id": 7,
            "version": 2,
            "schema": sample_event_schema().to_string(),
        });

        Mock::given(method("GET"))
            .and(path("/subjects/events-value/versions/latest"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .expect(1) // second call must hit cache!
            .mount(&server)
            .await;

        let validator = Arc::new(
            HttpSchemaRegistryValidator::new(SchemaRegistryConfig::new(server.uri())).unwrap(),
        );
        let mock_kafka = MockKafkaPublisher::default();
        let publisher = ValidatingKafkaPublisher::new(mock_kafka.clone(), validator, false);

        publisher.publish("events", &make_event("CABC")).await.unwrap();
        publisher.publish("events", &make_event("CDEF")).await.unwrap();

        assert_eq!(mock_kafka.published.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn schema_registry_mocked_mismatch_blocks_publish() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let body = serde_json::json!({
            "id": 8,
            "version": 1,
            "schema": sample_event_schema().to_string(),
        });

        Mock::given(method("GET"))
            .and(path("/subjects/events-value/versions/latest"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;

        let validator = Arc::new(
            HttpSchemaRegistryValidator::new(SchemaRegistryConfig::new(server.uri())).unwrap(),
        );
        let mock_kafka = MockKafkaPublisher::default();
        let publisher = ValidatingKafkaPublisher::new(mock_kafka.clone(), validator, false);

        let mut bad_event = make_event("CABC");
        bad_event.event_type = "invalid_type".to_string();

        let err = publisher.publish("events", &bad_event).await.unwrap_err();
        assert!(err.contains("Schema validation failed"));
        assert!(mock_kafka.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn schema_registry_mocked_timeout_respects_bounded_retries_and_fail_open() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/subjects/events-value/versions/latest"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(400)))
            .mount(&server)
            .await;

        let mut cfg = SchemaRegistryConfig::new(server.uri());
        cfg.timeout_ms = 100;
        cfg.max_retries = 1;

        // Fail-closed rejects on timeout.
        let validator_closed = Arc::new(HttpSchemaRegistryValidator::new(cfg.clone()).unwrap());
        let mock_closed = MockKafkaPublisher::default();
        let pub_closed = ValidatingKafkaPublisher::new(mock_closed.clone(), validator_closed, false);
        let err = pub_closed.publish("events", &make_event("CABC")).await.unwrap_err();
        assert!(err.contains("timed out"));
        assert!(mock_closed.published.lock().unwrap().is_empty());

        // Fail-open publishes despite timeout.
        let validator_open = Arc::new(HttpSchemaRegistryValidator::new(cfg).unwrap());
        let mock_open = MockKafkaPublisher::default();
        let pub_open = ValidatingKafkaPublisher::new(mock_open.clone(), validator_open, true);
        pub_open.publish("events", &make_event("CABC")).await.unwrap();
        assert_eq!(mock_open.published.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn schema_registry_mocked_500_and_404_failures() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/subjects/missing-value/versions/latest"))
            .respond_with(ResponseTemplate::new(404))
            .expect(1) // 404 must NOT be retried
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path("/subjects/broken-value/versions/latest"))
            .respond_with(ResponseTemplate::new(503))
            .expect(2) // initial + 1 retry
            .mount(&server)
            .await;

        let mut cfg = SchemaRegistryConfig::new(server.uri());
        cfg.max_retries = 1;
        let validator = Arc::new(HttpSchemaRegistryValidator::new(cfg).unwrap());
        let mock_kafka = MockKafkaPublisher::default();
        let publisher = ValidatingKafkaPublisher::new(mock_kafka.clone(), validator, false);

        let err_404 = publisher.publish("missing", &make_event("C1")).await.unwrap_err();
        assert!(err_404.contains("schema not found"));

        let err_503 = publisher.publish("broken", &make_event("C2")).await.unwrap_err();
        assert!(err_503.contains("HTTP 503"));
        assert!(mock_kafka.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn schema_registry_enforces_max_payload_bytes_before_network() {
        let mut cfg = SchemaRegistryConfig::new("http://127.0.0.1:9");
        cfg.max_payload_bytes = 1_024;
        let validator = Arc::new(HttpSchemaRegistryValidator::new(cfg).unwrap());
        let mock_kafka = MockKafkaPublisher::default();
        let publisher = ValidatingKafkaPublisher::new(mock_kafka.clone(), validator, false);

        let mut big = make_event("CABC");
        big.value = Value::String("x".repeat(2_048));
        let err = publisher.publish("events", &big).await.unwrap_err();
        assert!(err.contains("exceeds max"));
        assert!(mock_kafka.published.lock().unwrap().is_empty());
    }
}
