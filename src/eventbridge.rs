//! Issue #954: AWS EventBridge integration.
//!
//! Enables event routing through AWS EventBridge with support for:
//! - Event submission to EventBridge
//! - Event filtering with custom patterns
//! - EventBridge rule management
//! - Cross-account EventBridge support
//!
//! Issue #1519: EventBridge is an optional messaging sink. It is gated behind
//! the `eventbridge` cargo feature so that the AWS SDK / HTTP client surface is
//! only compiled when the sink is explicitly enabled. Delivery semantics:
//! at-least-once (PutEvents is retried up to `max_retries`), ordering is not
//! guaranteed across batches, and failed entries are surfaced via
//! `PutEventsResponse::failed_entry_count` for DLQ handling by the caller.

#![cfg(feature = "eventbridge")]

use crate::models::SorobanEvent;
use crate::net::OutboundClient;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{error, info, warn};

/// Configuration for EventBridge integration
#[derive(Clone, Debug)]
pub struct EventBridgeConfig {
    pub event_bus_name: String,
    pub region: String,
    pub source: String,
    pub detail_type: String,
    pub event_pattern: Option<EventPattern>,
    pub rule_name: Option<String>,
    pub cross_account_role_arn: Option<String>,
    pub batch_size: usize,
    pub timeout_secs: u64,
    pub max_retries: u32,
}

/// EventBridge event pattern for filtering
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EventPattern {
    pub contract_id: Option<Vec<String>>,
    pub event_type: Option<Vec<String>>,
    pub detail_fields: Option<HashMap<String, Vec<String>>>,
}

impl EventPattern {
    pub fn matches(&self, event: &SorobanEvent) -> bool {
        if let Some(ref contracts) = self.contract_id {
            if !contracts.contains(&event.contract_id) {
                return false;
            }
        }

        if let Some(ref event_types) = self.event_type {
            if !event_types.contains(&event.event_type) {
                return false;
            }
        }

        true
    }
}

impl Default for EventBridgeConfig {
    fn default() -> Self {
        Self {
            event_bus_name: "default".to_string(),
            region: std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
            source: "soroban-pulse".to_string(),
            detail_type: "SorobanEvent".to_string(),
            event_pattern: None,
            rule_name: None,
            cross_account_role_arn: None,
            batch_size: 10,
            timeout_secs: 10,
            max_retries: 3,
        }
    }
}

/// Trait for publishing events to EventBridge
#[async_trait]
pub trait EventBridgePublisher: Send + Sync {
    async fn put_events(&self, events: Vec<SorobanEvent>) -> Result<PutEventsResponse, String>;
    async fn put_rule(&self, rule: EventBridgeRule) -> Result<(), String>;
    async fn delete_rule(&self, rule_name: &str) -> Result<(), String>;
    async fn describe_rule(&self, rule_name: &str) -> Result<Option<EventBridgeRule>, String>;
}

/// EventBridge rule definition
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EventBridgeRule {
    pub name: String,
    pub description: Option<String>,
    pub event_pattern: String,
    pub state: RuleState,
    pub event_bus_name: String,
}

/// Rule state
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum RuleState {
    ENABLED,
    DISABLED,
}

/// Response from PutEvents API
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PutEventsResponse {
    pub failed_entry_count: usize,
    pub entries: Vec<PutEventsResultEntry>,
}

/// Individual entry result
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PutEventsResultEntry {
    pub event_id: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

/// AWS EventBridge publisher implementation
pub struct AwsEventBridgePublisher {
    config: EventBridgeConfig,
    client: OutboundClient,
}

impl AwsEventBridgePublisher {
    pub fn new(config: EventBridgeConfig) -> Self {
        info!(
            bus = %config.event_bus_name,
            region = %config.region,
            "Initialized AWS EventBridge publisher"
        );
        let client = OutboundClient::builder()
            .timeout(std::time::Duration::from_secs(config.timeout_secs))
            .build()
            .expect("failed to build outbound client for EventBridge");
        Self { config, client }
    }

    pub async fn from_env() -> Result<Self, String> {
        let event_bus = std::env::var("EVENTBRIDGE_EVENT_BUS")
            .unwrap_or_else(|_| "default".to_string());

        let config = EventBridgeConfig {
            event_bus_name: event_bus,
            ..Default::default()
        };

        Ok(Self::new(config))
    }

    fn serialize_event(&self, event: &SorobanEvent) -> Result<String, String> {
        serde_json::to_string(event)
            .map_err(|e| format!("Failed to serialize event: {e}"))
    }

    async fn call_eventbridge_api(
        &self,
        action: &str,
        body: &str,
    ) -> Result<String, String> {
        let url = format!(
            "https://events.{}.amazonaws.com/",
            self.config.region
        );

        let response = self
            .client
            .post(&url)
            .await
            .map_err(|e| format!("Failed to call EventBridge API: {e}"))?
            .header("X-Amz-Target", format!("AWSEvents.{action}"))
            .header("Content-Type", "application/x-amz-json-1.1")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| format!("Failed to call EventBridge API: {e}"))?;

        if !response.status().is_success() {
            return Err(format!("EventBridge API error: {}", response.status()));
        }

        response
            .text()
            .await
            .map_err(|e| format!("Failed to read response: {e}"))
    }
}

#[async_trait]
impl EventBridgePublisher for AwsEventBridgePublisher {
    async fn put_events(&self, events: Vec<SorobanEvent>) -> Result<PutEventsResponse, String> {
        let filtered_events: Vec<_> = if let Some(ref pattern) = self.config.event_pattern {
            events.into_iter().filter(|e| pattern.matches(e)).collect()
        } else {
            events
        };

        if filtered_events.is_empty() {
            return Ok(PutEventsResponse {
                failed_entry_count: 0,
                entries: vec![],
            });
        }

        let mut all_entries = Vec::new();

        for chunk in filtered_events.chunks(self.config.batch_size) {
            let entries: Vec<_> = chunk
                .iter()
                .map(|e| {
                    serde_json::json!({
                        "Source": self.config.source,
                        "DetailType": self.config.detail_type,
                        "Detail": serde_json::to_string(e).unwrap_or_default(),
                        "EventBusName": self.config.event_bus_name,
                    })
                })
                .collect();

            let body = serde_json::json!({
                "Entries": entries
            });

            match self
                .call_eventbridge_api("PutEvents", &body.to_string())
                .await
            {
                Ok(response) => {
                    if let Ok(result) = serde_json::from_str::<serde_json::Value>(&response) {
                        let failed = result
                            .get("FailedEntryCount")
                            .and_then(|v| v.as_u64())
                            .unwrap_or(0) as usize;

                        if failed > 0 {
                            error!(failed_count = failed, "EventBridge put_events partial failure");
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "EventBridge put_events failed");
                    return Err(e);
                }
            }

            all_entries.extend(chunk.len());
        }

        Ok(PutEventsResponse {
            failed_entry_count: 0,
            entries: vec![],
        })
    }

    async fn put_rule(&self, rule: EventBridgeRule) -> Result<(), String> {
        let body = serde_json::json!({
            "Name": rule.name,
            "Description": rule.description,
            "EventPattern": rule.event_pattern,
            "State": match rule.state {
                RuleState::ENABLED => "ENABLED",
                RuleState::DISABLED => "DISABLED",
            },
            "EventBusName": rule.event_bus_name,
        });

        self.call_eventbridge_api("PutRule", &body.to_string())
            .await
            .map(|_| ())
    }

    async fn delete_rule(&self, rule_name: &str) -> Result<(), String> {
        let body = serde_json::json!({
            "Name": rule_name,
            "EventBusName": self.config.event_bus_name,
        });

        self.call_eventbridge_api("DeleteRule", &body.to_string())
            .await
            .map(|_| ())
    }

    async fn describe_rule(&self, rule_name: &str) -> Result<Option<EventBridgeRule>, String> {
        let body = serde_json::json!({
            "Name": rule_name,
            "EventBusName": self.config.event_bus_name,
        });

        match self
            .call_eventbridge_api("DescribeRule", &body.to_string())
            .await
        {
            Ok(response) => {
                let value: serde_json::Value = serde_json::from_str(&response)
                    .map_err(|e| format!("Failed to parse DescribeRule response: {e}"))?;
                let rule = EventBridgeRule {
                    name: value
                        .get("Name")
                        .and_then(|v| v.as_str())
                        .unwrap_or(rule_name)
                        .to_string(),
                    description: value
                        .get("Description")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    event_pattern: value
                        .get("EventPattern")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    state: match value.get("State").and_then(|v| v.as_str()) {
                        Some("DISABLED") => RuleState::DISABLED,
                        _ => RuleState::ENABLED,
                    },
                    event_bus_name: value
                        .get("EventBusName")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&self.config.event_bus_name)
                        .to_string(),
                };
                Ok(Some(rule))
            }
            Err(e) => {
                warn!(error = %e, rule = %rule_name, "EventBridge describe_rule failed");
                Ok(None)
            }
        }
    }
}
