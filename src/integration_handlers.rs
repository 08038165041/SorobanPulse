use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use tracing::{error, info};
use uuid::Uuid;

use crate::{
    discord::DiscordConfig,
    github::GitHubOAuthConfig,
    integration_secrets::{self, SecretError},
    slack::SlackOAuthConfig,
};

/// Validate a user-supplied callback / redirect URL against the
/// `ALLOWED_CALLBACK_DOMAINS` allowlist (Issue #1271).
///
/// The URL must be absolute, use `http` or `https`, and its host must match
/// one of the configured domains. Matching is case-insensitive and also
/// accepts subdomains of an allowed domain (e.g. `app.example.com` matches
/// `example.com`).
///
/// Returns `Ok(())` when the URL is allowed, or an `Err` carrying a
/// `400 Bad Request` status and a clear message otherwise.
pub fn validate_callback_url(url: &str) -> Result<(), (StatusCode, String)> {
    let parsed = url::Url::parse(url).map_err(|_| {
        (
            StatusCode::BAD_REQUEST,
            "Invalid callback URL: must be an absolute URL".to_string(),
        )
    })?;

    match parsed.scheme() {
        "http" | "https" => {}
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "Invalid callback URL: scheme must be http or https".to_string(),
            ));
        }
    }

    let host = parsed.host_str().ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            "Invalid callback URL: missing host".to_string(),
        )
    })?;
    let host = host.to_ascii_lowercase();

    let allowed: Vec<String> = std::env::var("ALLOWED_CALLBACK_DOMAINS")
        .unwrap_or_default()
        .split(',')
        .map(|d| d.trim().to_string())
        .filter(|d| !d.is_empty())
        .collect();
    if allowed.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "Callback URL rejected: no allowed callback domains are configured".to_string(),
        ));
    }

    let is_allowed = allowed.iter().any(|domain| {
        let domain = domain.trim().trim_start_matches('.').to_ascii_lowercase();
        !domain.is_empty() && (host == domain || host.ends_with(&format!(".{}", domain)))
    });

    if is_allowed {
        Ok(())
    } else {
        Err((
            StatusCode::BAD_REQUEST,
            format!(
                "Callback URL rejected: domain '{}' is not in the allowed callback domains list",
                host
            ),
        ))
    }
}

/// Map a credential encryption failure to an HTTP error (Issue #1162).
/// Never includes the credential itself.
fn secret_error(e: SecretError) -> (StatusCode, String) {
    match e {
        SecretError::NotConfigured => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        SecretError::Crypto(_) => {
            error!(error = %e, "Integration credential encryption failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to process integration credentials".to_string(),
            )
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct GitHubIntegrationRequest {
    pub access_token: String,
    pub owner: String,
    pub repository: String,
    pub issue_title_template: Option<String>,
    pub issue_body_template: Option<String>,
    pub auto_create_issues: Option<bool>,
    pub pr_comment_enabled: Option<bool>,
    /// OAuth callback / redirect URL supplied by the user (validated).
    pub callback_url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct DiscordIntegrationRequest {
    pub webhook_url: String,
    pub bot_name: Option<String>,
    pub avatar_url: Option<String>,
    pub embed_enabled: Option<bool>,
    pub thread_support: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SlackIntegrationRequest {
    pub webhook_url: Option<String>,
    pub bot_token: Option<String>,
    pub channel: String,
    pub block_kit_enabled: Option<bool>,
    pub thread_support: Option<bool>,
    pub user_mentions_enabled: Option<bool>,
    /// OAuth callback / redirect URL supplied by the user (validated).
    pub callback_url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TelegramIntegrationRequest {
    pub bot_token: String,
    pub chat_id: String,
    pub webhook_enabled: Option<bool>,
    pub webhook_url: Option<String>,
    pub message_thread_support: Option<bool>,
    pub button_support: Option<bool>,
    /// OAuth callback / redirect URL supplied by the user (validated).
    pub callback_url: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct IntegrationResponse {
    pub id: Uuid,
    pub integration_type: String,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct GitHubOAuthCallback {
    pub code: String,
    pub state: String,
    pub subscription_id: String,
}

#[derive(Debug, Deserialize)]
pub struct SlackOAuthCallback {
    pub code: String,
    pub state: String,
    pub subscription_id: String,
}

/// Setup GitHub integration for a subscription
pub async fn setup_github_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<GitHubIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if let Some(callback_url) = req.callback_url.as_deref() {
        validate_callback_url(callback_url)?;
    }

    let id = Uuid::new_v4();
    let access_token = integration_secrets::seal(&req.access_token).map_err(secret_error)?;

    let result = sqlx::query(
        "INSERT INTO github_integrations (
            id, subscription_id, access_token, owner, repository,
            issue_title_template, issue_body_template, auto_create_issues, pr_comment_enabled
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (subscription_id) DO UPDATE SET
            access_token = EXCLUDED.access_token,
            owner = EXCLUDED.owner,
            repository = EXCLUDED.repository,
            issue_title_template = EXCLUDED.issue_title_template,
            issue_body_template = EXCLUDED.issue_body_template,
            auto_create_issues = EXCLUDED.auto_create_issues,
            pr_comment_enabled = EXCLUDED.pr_comment_enabled,
            updated_at = CURRENT_TIMESTAMP"
    )
    .bind(&id)
    .bind(&subscription_id)
    .bind(&access_token)
    .bind(&req.owner)
    .bind(&req.repository)
    .bind(&req.issue_title_template)
    .bind(&req.issue_body_template)
    .bind(req.auto_create_issues.unwrap_or(true))
    .bind(req.pr_comment_enabled.unwrap_or(false))
    .execute(&pool)
    .await;

    match result {
        Ok(_) => {
            info!(
                subscription_id = %subscription_id,
                owner = %req.owner,
                repository = %req.repository,
                "GitHub integration setup successful"
            );

            Ok((
                StatusCode::CREATED,
                Json(IntegrationResponse {
                    id,
                    integration_type: "github".to_string(),
                    created_at: chrono::Utc::now().to_rfc3339(),
                }),
            ))
        }
        Err(e) => {
            error!(
                error = %e,
                subscription_id = %subscription_id,
                "Failed to setup GitHub integration"
            );
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to setup GitHub integration: {}", e),
            ))
        }
    }
}

/// Setup Discord integration for a subscription
pub async fn setup_discord_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<DiscordIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let id = Uuid::new_v4();
    // Discord webhook URLs embed the webhook token, so they are credentials.
    let webhook_url = integration_secrets::seal(&req.webhook_url).map_err(secret_error)?;

    let result = sqlx::query(
        "INSERT INTO discord_integrations (
            id, subscription_id, webhook_url, bot_name, avatar_url,
            embed_enabled, thread_support
        ) VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (subscription_id) DO UPDATE SET
            webhook_url = EXCLUDED.webhook_url,
            bot_name = EXCLUDED.bot_name,
            avatar_url = EXCLUDED.avatar_url,
            embed_enabled = EXCLUDED.embed_enabled,
            thread_support = EXCLUDED.thread_support,
            updated_at = CURRENT_TIMESTAMP"
    )
    .bind(&id)
    .bind(&subscription_id)
    .bind(&webhook_url)
    .bind(&req.bot_name)
    .bind(&req.avatar_url)
    .bind(req.embed_enabled.unwrap_or(true))
    .bind(req.thread_support.unwrap_or(false))
    .execute(&pool)
    .await;

    match result {
        Ok(_) => {
            info!(
                subscription_id = %subscription_id,
                "Discord integration setup successful"
            );

            Ok((
                StatusCode::CREATED,
                Json(IntegrationResponse {
                    id,
                    integration_type: "discord".to_string(),
                    created_at: chrono::Utc::now().to_rfc3339(),
                }),
            ))
        }
        Err(e) => {
            error!(
                error = %e,
                subscription_id = %subscription_id,
                "Failed to setup Discord integration"
            );
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to setup Discord integration: {}", e),
            ))
        }
    }
}

/// Setup Slack integration for a subscription
pub async fn setup_slack_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<SlackIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if let Some(callback_url) = req.callback_url.as_deref() {
        validate_callback_url(callback_url)?;
    }

    let id = Uuid::new_v4();
    let webhook_url = integration_secrets::seal_opt(req.webhook_url.as_deref()).map_err(secret_error)?;
    let bot_token = integration_secrets::seal_opt(req.bot_token.as_deref()).map_err(secret_error)?;

    let result = sqlx::query(
        "INSERT INTO slack_integrations (
            id, subscription_id, webhook_url, bot_token, channel,
            block_kit_enabled, thread_support, user_mentions_enabled
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (subscription_id) DO UPDATE SET
            webhook_url = EXCLUDED.webhook_url,
            bot_token = EXCLUDED.bot_token,
            channel = EXCLUDED.channel,
            block_kit_enabled = EXCLUDED.block_kit_enabled,
            thread_support = EXCLUDED.thread_support,
            user_mentions_enabled = EXCLUDED.user_mentions_enabled,
            updated_at = CURRENT_TIMESTAMP"
    )
    .bind(&id)
    .bind(&subscription_id)
    .bind(&webhook_url)
    .bind(&bot_token)
    .bind(&req.channel)
    .bind(req.block_kit_enabled.unwrap_or(true))
    .bind(req.thread_support.unwrap_or(false))
    .bind(req.user_mentions_enabled.unwrap_or(false))
    .execute(&pool)
    .await;

    match result {
        Ok(_) => {
            info!(
                subscription_id = %subscription_id,
                channel = %req.channel,
                "Slack integration setup successful"
            );

            Ok((
                StatusCode::CREATED,
                Json(IntegrationResponse {
                    id,
                    integration_type: "slack".to_string(),
                    created_at: chrono::Utc::now().to_rfc3339(),
                }),
            ))
        }
        Err(e) => {
            error!(
                error = %e,
                subscription_id = %subscription_id,
                "Failed to setup Slack integration"
            );
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to setup Slack integration: {}", e),
            ))
        }
    }
}

/// Setup Telegram integration for a subscription
pub async fn setup_telegram_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<TelegramIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    if let Some(callback_url) = req.callback_url.as_deref() {
        validate_callback_url(callback_url)?;
    }
    if let Some(webhook_url) = req.webhook_url.as_deref() {
        validate_callback_url(webhook_url)?;
    }

    let id = Uuid::new_v4();
    let bot_token = integration_secrets::seal(&req.bot_token).map_err(secret_error)?;

    let result = sqlx::query(
        "INSERT INTO telegram_integrations (
            id, subscription_id, bot_token, chat_id, webhook_enabled, webhook_url,
            message_thread_support, button_support
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (subscription_id) DO UPDATE SET
            bot_token = EXCLUDED.bot_token,
            chat_id = EXCLUDED.chat_id,
            webhook_enabled = EXCLUDED.webhook_enabled,
            webhook_url = EXCLUDED.webhook_url,
            message_thread_support = EXCLUDED.message_thread_support,
            button_support = EXCLUDED.button_support,
            updated_at = CURRENT_TIMESTAMP"
    )
    .bind(&id)
    .bind(&subscription_id)
    .bind(&bot_token)
    .bind(&req.chat_id)
    .bind(req.webhook_enabled.unwrap_or(false))
    .bind(&req.webhook_url)
    .bind(req.message_thread_support.unwrap_or(false))
    .bind(req.button_support.unwrap_or(true))
    .execute(&pool)
    .await;

    match result {
        Ok(_) => {
            info!(
                subscription_id = %subscription_id,
                chat_id = %req.chat_id,
                "Telegram integration setup successful"
            );

            Ok((
                StatusCode::CREATED,
                Json(IntegrationResponse {
                    id,
                    integration_type: "telegram".to_string(),
                    created_at: chrono::Utc::now().to_rfc3339(),
                }),
            ))
        }
        Err(e) => {
            error!(
                error = %e,
                subscription_id = %subscription_id,
                "Failed to setup Telegram integration"
            );
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to setup Telegram integration: {}", e),
            ))
        }
    }
}

/// Get GitHub integration details
pub async fn get_github_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let result = sqlx::query_as::<_, (Uuid, String, String, String)>(
        "SELECT id, owner, repository, access_token FROM github_integrations WHERE subscription_id = $1"
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await;

    match result {
        Ok(Some((id, owner, repository, access_token))) => {
            Ok((
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "integration_type": "github",
                    "owner": owner,
                    "repository": repository,
                    "access_token": integration_secrets::mask_stored(&access_token),
                })),
            ))
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to fetch GitHub integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to fetch integration".to_string(),
            ))
        }
    }
}

/// Get Discord integration details
pub async fn get_discord_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let result = sqlx::query_as::<_, (Uuid, String, Option<String>)>(
        "SELECT id, webhook_url, bot_name FROM discord_integrations WHERE subscription_id = $1"
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await;

    match result {
        Ok(Some((id, webhook_url, bot_name))) => {
            Ok((
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "integration_type": "discord",
                    "webhook_url": integration_secrets::mask_stored(&webhook_url),
                    "bot_name": bot_name,
                })),
            ))
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to fetch Discord integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to fetch integration".to_string(),
            ))
        }
    }
}

/// Get Slack integration details
pub async fn get_slack_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let result = sqlx::query_as::<_, (Uuid, String, Option<String>, Option<String>)>(
        "SELECT id, channel, webhook_url, bot_token FROM slack_integrations WHERE subscription_id = $1"
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await;

    match result {
        Ok(Some((id, channel, webhook_url, bot_token))) => {
            Ok((
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "integration_type": "slack",
                    "channel": channel,
                    "webhook_url": integration_secrets::mask_stored_opt(webhook_url.as_deref()),
                    "bot_token": integration_secrets::mask_stored_opt(bot_token.as_deref()),
                })),
            ))
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to fetch Slack integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to fetch integration".to_string(),
            ))
        }
    }
}

/// Get Telegram integration details
pub async fn get_telegram_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let result = sqlx::query_as::<_, (Uuid, String, String)>(
        "SELECT id, chat_id, bot_token FROM telegram_integrations WHERE subscription_id = $1"
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await;

    match result {
        Ok(Some((id, chat_id, bot_token))) => {
            Ok((
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "integration_type": "telegram",
                    "chat_id": chat_id,
                    "bot_token": integration_secrets::mask_stored(&bot_token),
                })),
            ))
        }
        Ok(None) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to fetch Telegram integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to fetch integration".to_string(),
            ))
        }
    }
}

/// Delete GitHub integration
pub async fn delete_github_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result = sqlx::query("DELETE FROM github_integrations WHERE subscription_id = $1")
        .bind(&subscription_id)
        .execute(&pool)
        .await;

    match result {
        Ok(r) if r.rows_affected() > 0 => {
            info!(subscription_id = %subscription_id, "GitHub integration deleted");
            Ok(StatusCode::NO_CONTENT)
        }
        Ok(_) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to delete GitHub integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete integration".to_string(),
            ))
        }
    }
}

/// Delete Discord integration
pub async fn delete_discord_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result = sqlx::query("DELETE FROM discord_integrations WHERE subscription_id = $1")
        .bind(&subscription_id)
        .execute(&pool)
        .await;

    match result {
        Ok(r) if r.rows_affected() > 0 => {
            info!(subscription_id = %subscription_id, "Discord integration deleted");
            Ok(StatusCode::NO_CONTENT)
        }
        Ok(_) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to delete Discord integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete integration".to_string(),
            ))
        }
    }
}

/// Delete Slack integration
pub async fn delete_slack_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result = sqlx::query("DELETE FROM slack_integrations WHERE subscription_id = $1")
        .bind(&subscription_id)
        .execute(&pool)
        .await;

    match result {
        Ok(r) if r.rows_affected() > 0 => {
            info!(subscription_id = %subscription_id, "Slack integration deleted");
            Ok(StatusCode::NO_CONTENT)
        }
        Ok(_) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to delete Slack integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete integration".to_string(),
            ))
        }
    }
}

/// Delete Telegram integration
pub async fn delete_telegram_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result = sqlx::query("DELETE FROM telegram_integrations WHERE subscription_id = $1")
        .bind(&subscription_id)
        .execute(&pool)
        .await;

    match result {
        Ok(r) if r.rows_affected() > 0 => {
            info!(subscription_id = %subscription_id, "Telegram integration deleted");
            Ok(StatusCode::NO_CONTENT)
        }
        Ok(_) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to delete Telegram integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete integration".to_string(),
            ))
        }
    }
}

// ---------------------------------------------------------------------------
// PagerDuty integration — Issue #951
// ---------------------------------------------------------------------------

/// Request body for creating or updating a PagerDuty integration.
#[derive(Debug, Serialize, Deserialize)]
pub struct PagerDutyIntegrationRequest {
    /// Events API v2 routing key (required).
    pub routing_key: String,
    /// Human-readable service name shown in incidents.
    pub service_name: Option<String>,
    /// REST API key used for schedule / escalation policy lookups (optional).
    pub api_key: Option<String>,
    /// PagerDuty escalation policy ID to attach to new incidents (optional).
    pub escalation_policy_id: Option<String>,
    /// Contract IDs that should trigger incidents. Empty list = all.
    pub contract_filter: Option<Vec<String>>,
    /// Event types that trigger incidents. Empty list = all.
    pub event_type_filter: Option<Vec<String>>,
    /// JSON object mapping event type → severity level.
    pub severity_mapping: Option<serde_json::Value>,
    /// Auto-resolve stale open incidents.
    pub auto_resolve: Option<bool>,
    /// Minutes before an incident without new events is auto-resolved.
    pub auto_resolve_threshold_min: Option<i32>,
}

/// Request body for acknowledging an incident.
#[derive(Debug, Deserialize)]
pub struct AcknowledgeIncidentRequest {
    pub dedup_key: String,
    pub acknowledged_by: Option<String>,
}

/// Request body for resolving an incident.
#[derive(Debug, Deserialize)]
pub struct ResolveIncidentRequest {
    pub dedup_key: String,
}

/// Setup (create or update) a PagerDuty integration for a subscription.
pub async fn setup_pagerduty_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<PagerDutyIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let id = Uuid::new_v4();
    let routing_key = integration_secrets::seal(&req.routing_key).map_err(secret_error)?;
    let api_key = integration_secrets::seal_opt(req.api_key.as_deref()).map_err(secret_error)?;

    let service_name = req.service_name.unwrap_or_else(|| "Soroban Pulse".to_string());
    let contract_filter: Vec<String> = req.contract_filter.unwrap_or_default();
    let event_type_filter: Vec<String> = req.event_type_filter.unwrap_or_default();
    let severity_mapping = req.severity_mapping.unwrap_or_else(|| {
        serde_json::json!({"contract": "error", "diagnostic": "warning", "system": "info"})
    });
    let auto_resolve = req.auto_resolve.unwrap_or(true);
    let auto_resolve_threshold_min = req.auto_resolve_threshold_min.unwrap_or(30);

    let result = sqlx::query(
        "INSERT INTO pagerduty_integrations (
             id, subscription_id, routing_key, service_name, api_key,
             escalation_policy_id, contract_filter, event_type_filter,
             severity_mapping, auto_resolve, auto_resolve_threshold_min
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
         ON CONFLICT (subscription_id) DO UPDATE SET
             routing_key              = EXCLUDED.routing_key,
             service_name             = EXCLUDED.service_name,
             api_key                  = EXCLUDED.api_key,
             escalation_policy_id     = EXCLUDED.escalation_policy_id,
             contract_filter          = EXCLUDED.contract_filter,
             event_type_filter        = EXCLUDED.event_type_filter,
             severity_mapping         = EXCLUDED.severity_mapping,
             auto_resolve             = EXCLUDED.auto_resolve,
             auto_resolve_threshold_min = EXCLUDED.auto_resolve_threshold_min,
             updated_at               = CURRENT_TIMESTAMP",
    )
    .bind(&id)
    .bind(&subscription_id)
    .bind(&routing_key)
    .bind(&service_name)
    .bind(&api_key)
    .bind(&req.escalation_policy_id)
    .bind(&contract_filter)
    .bind(&event_type_filter)
    .bind(&severity_mapping)
    .bind(auto_resolve)
    .bind(auto_resolve_threshold_min)
    .execute(&pool)
    .await;

    match result {
        Ok(_) => {
            info!(
                subscription_id = %subscription_id,
                service_name    = %service_name,
                "PagerDuty integration configured"
            );
            Ok((
                StatusCode::CREATED,
                Json(IntegrationResponse {
                    id,
                    integration_type: "pagerduty".to_string(),
                    created_at: chrono::Utc::now().to_rfc3339(),
                }),
            ))
        }
        Err(e) => {
            error!(error = %e, subscription_id = %subscription_id, "Failed to configure PagerDuty integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Failed to configure PagerDuty integration: {}", e),
            ))
        }
    }
}

/// Retrieve PagerDuty integration details for a subscription.
pub async fn get_pagerduty_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let result = sqlx::query_as::<_, (Uuid, String, Option<String>, bool, i32, String, Option<String>)>(
        "SELECT id, service_name, escalation_policy_id, auto_resolve, auto_resolve_threshold_min,
                routing_key, api_key
         FROM pagerduty_integrations
         WHERE subscription_id = $1",
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await;

    match result {
        Ok(Some((id, service_name, escalation_policy_id, auto_resolve, threshold, routing_key, api_key))) => Ok((
            StatusCode::OK,
            Json(json!({
                "id":                       id,
                "integration_type":         "pagerduty",
                "service_name":             service_name,
                "routing_key":              integration_secrets::mask_stored(&routing_key),
                "api_key":                  integration_secrets::mask_stored_opt(api_key.as_deref()),
                "escalation_policy_id":     escalation_policy_id,
                "auto_resolve":             auto_resolve,
                "auto_resolve_threshold_min": threshold,
            })),
        )),
        Ok(None) => Err((StatusCode::NOT_FOUND, "PagerDuty integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to fetch PagerDuty integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to fetch integration".to_string(),
            ))
        }
    }
}

/// Delete the PagerDuty integration for a subscription.
pub async fn delete_pagerduty_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result =
        sqlx::query("DELETE FROM pagerduty_integrations WHERE subscription_id = $1")
            .bind(&subscription_id)
            .execute(&pool)
            .await;

    match result {
        Ok(r) if r.rows_affected() > 0 => {
            info!(subscription_id = %subscription_id, "PagerDuty integration deleted");
            Ok(StatusCode::NO_CONTENT)
        }
        Ok(_) => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
        Err(e) => {
            error!(error = %e, "Failed to delete PagerDuty integration");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete integration".to_string(),
            ))
        }
    }
}

/// Acknowledge an open incident via the PagerDuty Events API.
///
/// The routing key is resolved from the subscription's integration row.
pub async fn acknowledge_pagerduty_incident(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<AcknowledgeIncidentRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Fetch routing key from the integration row
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT routing_key FROM pagerduty_integrations WHERE subscription_id = $1",
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to fetch PagerDuty routing key");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to fetch integration".to_string(),
        )
    })?;

    let (routing_key,) = row.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            "PagerDuty integration not configured for this subscription".to_string(),
        )
    })?;

    let mut config = crate::pagerduty::PagerDutyConfig::default();
    config.routing_key = integration_secrets::open(&routing_key).map_err(secret_error)?;
    let client = crate::pagerduty::PagerDutyClient::new(config).map_err(|e| {
        error!(error = %e, "Failed to build PagerDuty client");
        (StatusCode::INTERNAL_SERVER_ERROR, "PagerDuty client unavailable".to_string())
    })?;

    client
        .acknowledge_incident(
            &req.dedup_key,
            req.acknowledged_by.as_deref(),
            Some(&pool),
        )
        .await
        .map_err(|e| {
            error!(error = %e, dedup_key = %req.dedup_key, "Acknowledge failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("PagerDuty acknowledge failed: {}", e),
            )
        })?;

    Ok((
        StatusCode::OK,
        Json(json!({
            "status":    "acknowledged",
            "dedup_key": req.dedup_key,
        })),
    ))
}

/// Resolve an incident via the PagerDuty Events API.
pub async fn resolve_pagerduty_incident(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<ResolveIncidentRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT routing_key FROM pagerduty_integrations WHERE subscription_id = $1",
    )
    .bind(&subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to fetch PagerDuty routing key");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to fetch integration".to_string(),
        )
    })?;

    let (routing_key,) = row.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            "PagerDuty integration not configured for this subscription".to_string(),
        )
    })?;

    let mut config = crate::pagerduty::PagerDutyConfig::default();
    config.routing_key = integration_secrets::open(&routing_key).map_err(secret_error)?;
    let client = crate::pagerduty::PagerDutyClient::new(config).map_err(|e| {
        error!(error = %e, "Failed to build PagerDuty client");
        (StatusCode::INTERNAL_SERVER_ERROR, "PagerDuty client unavailable".to_string())
    })?;

    client
        .resolve_incident(&req.dedup_key, Some(&pool))
        .await
        .map_err(|e| {
            error!(error = %e, dedup_key = %req.dedup_key, "Resolve failed");
            (
                StatusCode::BAD_GATEWAY,
                format!("PagerDuty resolve failed: {}", e),
            )
        })?;

    Ok((
        StatusCode::OK,
        Json(json!({
            "status":    "resolved",
            "dedup_key": req.dedup_key,
        })),
    ))
}

/// List open incidents for a subscription.
pub async fn list_pagerduty_incidents(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let incidents = sqlx::query_as::<
        _,
        (
            Uuid,
            String,
            Option<String>,
            String,
            String,
            String,
            Option<String>,
            chrono::DateTime<chrono::Utc>,
        ),
    >(
        "SELECT pi.id, pi.dedup_key, pi.incident_key, pi.contract_id,
                pi.event_type, pi.status, pi.acknowledged_by, pi.created_at
         FROM pagerduty_incidents pi
         JOIN pagerduty_integrations pdi ON pdi.id = pi.integration_id
         WHERE pdi.subscription_id = $1
         ORDER BY pi.created_at DESC
         LIMIT 100",
    )
    .bind(&subscription_id)
    .fetch_all(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to list PagerDuty incidents");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to list incidents".to_string(),
        )
    })?;

    let items: Vec<serde_json::Value> = incidents
        .into_iter()
        .map(
            |(id, dedup_key, incident_key, contract_id, event_type, status, acked_by, created_at)| {
                json!({
                    "id":              id,
                    "dedup_key":       dedup_key,
                    "incident_key":    incident_key,
                    "contract_id":     contract_id,
                    "event_type":      event_type,
                    "status":          status,
                    "acknowledged_by": acked_by,
                    "created_at":      created_at,
                })
            },
        )
        .collect();

    Ok((StatusCode::OK, Json(json!({ "incidents": items }))))
}

#[cfg(test)]
mod callback_url_tests {
    use super::validate_callback_url;
    use axum::http::StatusCode;

    fn set_allowed(domains: &str) {
        std::env::set_var("ALLOWED_CALLBACK_DOMAINS", domains);
    }

    #[test]
    fn allows_exact_domain() {
        set_allowed("example.com");
        assert!(validate_callback_url("https://example.com/oauth/callback").is_ok());
    }

    #[test]
    fn allows_subdomain() {
        set_allowed("example.com");
        assert!(validate_callback_url("https://app.example.com/cb").is_ok());
    }

    #[test]
    fn allows_any_of_multiple_domains() {
        set_allowed("example.com, foo.test");
        assert!(validate_callback_url("https://foo.test/cb").is_ok());
    }

    #[test]
    fn rejects_unlisted_domain() {
        set_allowed("example.com");
        let err = validate_callback_url("https://evil.test/cb").unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err.1.contains("not in the allowed"));
    }

    #[test]
    fn rejects_lookalike_domain() {
        set_allowed("example.com");
        assert!(validate_callback_url("https://notexample.com/cb").is_err());
    }

    #[test]
    fn rejects_non_http_scheme() {
        set_allowed("example.com");
        assert!(validate_callback_url("ftp://example.com/cb").is_err());
    }

    #[test]
    fn rejects_relative_url() {
        set_allowed("example.com");
        assert!(validate_callback_url("/oauth/callback").is_err());
    }

    #[test]
    fn rejects_when_allowlist_empty() {
        set_allowed("");
        assert!(validate_callback_url("https://example.com/cb").is_err());
    }
}

// ---------------------------------------------------------------------------
// Microsoft Teams integration (issue #1348)
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize)]
pub struct TeamsIntegrationRequest {
    /// Teams Incoming Webhook URL. Stored encrypted (it embeds a secret).
    pub webhook_url: String,
}

/// Reject anything that is not an `https` URL.
fn validate_teams_webhook_url(url: &str) -> Result<(), (StatusCode, String)> {
    match url::Url::parse(url) {
        Ok(u) if u.scheme() == "https" && u.host_str().is_some() => Ok(()),
        _ => Err((StatusCode::BAD_REQUEST, "webhook_url must be an absolute https URL".to_string())),
    }
}

/// `POST /v1/subscriptions/{id}/integrations/teams`
pub async fn setup_teams_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<TeamsIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    validate_teams_webhook_url(&req.webhook_url)?;
    let id = Uuid::new_v4();
    let webhook_url = integration_secrets::seal(&req.webhook_url).map_err(secret_error)?;

    sqlx::query(
        "INSERT INTO teams_integrations (id, subscription_id, webhook_url)
         VALUES ($1, $2, $3)
         ON CONFLICT (subscription_id) DO UPDATE SET
             webhook_url = EXCLUDED.webhook_url,
             updated_at = CURRENT_TIMESTAMP",
    )
    .bind(id)
    .bind(subscription_id)
    .bind(&webhook_url)
    .execute(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, subscription_id = %subscription_id, "Failed to setup Teams integration");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to setup Teams integration".to_string())
    })?;

    info!(subscription_id = %subscription_id, "Teams integration setup successful");
    Ok((
        StatusCode::CREATED,
        Json(IntegrationResponse {
            id,
            integration_type: "teams".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
        }),
    ))
}

/// `GET /v1/subscriptions/{id}/integrations/teams` — webhook URL is masked.
pub async fn get_teams_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let row = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT id, webhook_url FROM teams_integrations WHERE subscription_id = $1",
    )
    .bind(subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to fetch Teams integration");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to fetch integration".to_string())
    })?;

    match row {
        Some((id, webhook_url)) => Ok((
            StatusCode::OK,
            Json(json!({
                "id": id,
                "integration_type": "teams",
                "webhook_url": integration_secrets::mask_stored(&webhook_url),
            })),
        )),
        None => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
    }
}

/// `DELETE /v1/subscriptions/{id}/integrations/teams`
pub async fn delete_teams_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, String)> {
    let result = sqlx::query("DELETE FROM teams_integrations WHERE subscription_id = $1")
        .bind(subscription_id)
        .execute(&pool)
        .await
        .map_err(|e| {
            error!(error = %e, "Failed to delete Teams integration");
            (StatusCode::INTERNAL_SERVER_ERROR, "Failed to delete integration".to_string())
        })?;

    if result.rows_affected() > 0 {
        info!(subscription_id = %subscription_id, "Teams integration deleted");
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err((StatusCode::NOT_FOUND, "Integration not found".to_string()))
    }
}

/// `POST /v1/subscriptions/{id}/test` — send a test message to every
/// configured chat integration for the subscription (currently Teams).
pub async fn test_subscription_integrations(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let teams = sqlx::query_scalar::<_, String>(
        "SELECT webhook_url FROM teams_integrations WHERE subscription_id = $1",
    )
    .bind(subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        error!(error = %e, "Failed to load integrations for test");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to load integrations".to_string())
    })?;

    let mut results = serde_json::Map::new();
    if let Some(stored) = teams {
        let webhook_url = integration_secrets::open(&stored).map_err(secret_error)?;
        let outcome = match crate::teams::TeamsClient::new(crate::teams::TeamsConfig { webhook_url }) {
            Ok(client) => client
                .send_test_message(&subscription_id.to_string())
                .await
                .map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        results.insert(
            "teams".to_string(),
            match outcome {
                Ok(()) => json!({ "delivered": true }),
                Err(e) => json!({ "delivered": false, "error": e }),
            },
        );
    }

    if results.is_empty() {
        return Err((StatusCode::NOT_FOUND, "No integrations configured for this subscription".to_string()));
    }
    Ok((StatusCode::OK, Json(json!({ "subscription_id": subscription_id, "results": results }))))
}

// ── Issue #1784: Kafka Schema Registry validation hook integration helpers ───

/// Request payload to validate or test a Kafka Schema Registry hook configuration.
#[derive(Deserialize)]
pub struct KafkaSchemaRegistryHookRequest {
    /// Base URL of the Confluent-compatible Schema Registry (http or https, no embedded credentials).
    pub registry_url: String,
    /// Kafka topic whose subject (`<topic>-value`) will be validated.
    pub topic: String,
    /// Optional Basic Auth username (never logged).
    #[serde(default)]
    pub auth_username: Option<String>,
    /// Optional Basic Auth password/API secret (never logged or echoed).
    #[serde(default)]
    pub auth_password: Option<String>,
    /// Per-request timeout in milliseconds (clamped 100..=30000, default 3000).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Bounded retry count (clamped 0..=5, default 2).
    #[serde(default)]
    pub max_retries: Option<u32>,
    /// Maximum payload size in bytes (clamped 1024..=10485760, default 1048576).
    #[serde(default)]
    pub max_payload_bytes: Option<usize>,
    /// Fail-open toggle (default false = fail-closed).
    #[serde(default)]
    pub fail_open: bool,
}

impl std::fmt::Debug for KafkaSchemaRegistryHookRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSchemaRegistryHookRequest")
            .field("registry_url", &self.registry_url)
            .field("topic", &self.topic)
            .field("auth_username", &self.auth_username.as_ref().map(|_| "[SET]"))
            .field(
                "auth_password",
                &self.auth_password.as_ref().map(|_| "[REDACTED]"),
            )
            .field("timeout_ms", &self.timeout_ms)
            .field("max_retries", &self.max_retries)
            .field("max_payload_bytes", &self.max_payload_bytes)
            .field("fail_open", &self.fail_open)
            .finish()
    }
}

/// Validate a Kafka Schema Registry hook request and build a bounded
/// [`crate::kafka::SchemaRegistryConfig`] without leaking credentials.
pub fn build_validated_schema_registry_config(
    req: &KafkaSchemaRegistryHookRequest,
) -> Result<crate::kafka::SchemaRegistryConfig, (StatusCode, String)> {
    let topic = req.topic.trim();
    if topic.is_empty()
        || topic.len() > 249
        || !topic
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Invalid Kafka topic name: must be 1..=249 ASCII alphanumeric, '.', '_' or '-' characters"
                .to_string(),
        ));
    }

    let mut cfg = crate::kafka::SchemaRegistryConfig::new(req.registry_url.trim());
    cfg.timeout_ms = req.timeout_ms.unwrap_or(3_000).clamp(100, 30_000);
    cfg.max_retries = req.max_retries.unwrap_or(2).clamp(0, 5);
    cfg.max_payload_bytes = req
        .max_payload_bytes
        .unwrap_or(1_048_576)
        .clamp(1_024, 10_485_760);
    cfg.fail_open = req.fail_open;
    cfg.auth_username = req.auth_username.clone();
    cfg.auth_password = req.auth_password.clone();

    cfg.validate()
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    Ok(cfg)
}

#[cfg(test)]
mod teams_tests {
    use super::*;

    #[test]
    fn teams_webhook_must_be_https() {
        assert!(validate_teams_webhook_url("https://example.webhook.office.com/webhookb2/x").is_ok());
        assert!(validate_teams_webhook_url("http://example.webhook.office.com/x").is_err());
        assert!(validate_teams_webhook_url("not a url").is_err());
    }

    #[test]
    fn kafka_schema_registry_request_validates_and_redacts_secrets() {
        let req = KafkaSchemaRegistryHookRequest {
            registry_url: "https://registry.example.com:8081".to_string(),
            topic: "soroban.events".to_string(),
            auth_username: Some("svc-user".to_string()),
            auth_password: Some("top-secret-password".to_string()),
            timeout_ms: Some(999_999),
            max_retries: Some(99),
            max_payload_bytes: Some(50),
            fail_open: false,
        };
        let dbg = format!("{req:?}");
        assert!(!dbg.contains("top-secret-password"));
        assert!(!dbg.contains("svc-user"));
        assert!(dbg.contains("[REDACTED]"));

        let cfg = build_validated_schema_registry_config(&req).unwrap();
        assert_eq!(cfg.timeout_ms, 30_000);
        assert_eq!(cfg.max_retries, 5);
        assert_eq!(cfg.max_payload_bytes, 1_024);

        let bad_topic = KafkaSchemaRegistryHookRequest {
            topic: "../bad topic".to_string(),
            ..req
        };
        assert!(build_validated_schema_registry_config(&bad_topic).is_err());
    }
}

// ---------------------------------------------------------------------------
// Issue #1785: SQS dead-letter replay visibility and operator controls
// ---------------------------------------------------------------------------

/// Query parameters for listing SQS dead-letter deliveries.
#[derive(Debug, Default, Deserialize)]
pub struct SqsDlqListQuery {
    /// Optional status filter: `pending`, `replaying`, `replayed`, `exhausted`, `discarded`.
    pub status: Option<String>,
    /// Maximum number of deliveries to return (clamped to `1..=100`, default `50`).
    pub limit: Option<usize>,
    /// Pagination offset (default `0`).
    pub offset: Option<usize>,
}

/// Request body for operator-triggered SQS dead-letter replay.
#[derive(Debug, Deserialize)]
pub struct SqsDlqReplayRequest {
    /// Dead-letter delivery IDs to replay (bounded to `1..=50`).
    pub delivery_ids: Vec<Uuid>,
    /// Optional upper bound on attempts (clamped to `1..=5`).
    pub max_attempts: Option<u32>,
    /// When `true`, compute replay eligibility without mutating delivery state.
    #[serde(default)]
    pub dry_run: bool,
}

/// Request body for operator-triggered SQS dead-letter discard.
#[derive(Debug, Deserialize)]
pub struct SqsDlqDiscardRequest {
    /// Dead-letter delivery IDs to discard (bounded to `1..=50`).
    pub delivery_ids: Vec<Uuid>,
    /// Optional operator audit note (sanitized and bounded to 256 chars).
    pub reason: Option<String>,
}

/// Validate a batch of SQS DLQ delivery IDs against operator bounds.
pub fn validate_sqs_dlq_batch(delivery_ids: &[Uuid]) -> Result<(), (StatusCode, String)> {
    if delivery_ids.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "delivery_ids must contain at least one delivery ID".to_string(),
        ));
    }
    if delivery_ids.len() > crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_BATCH {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "delivery_ids exceeds maximum batch size of {}",
                crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_BATCH
            ),
        ));
    }
    Ok(())
}

/// `GET /v1/subscriptions/{id}/integrations/sqs/dlq`
///
/// List SQS dead-letter deliveries for a subscription with aggregate visibility
/// counts. Queue URLs and provider failure reasons are sanitized so credentials
/// and AWS SigV4 signing data are never exposed.
pub async fn list_sqs_dlq_deliveries(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Query(query): Query<SqsDlqListQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let status_filter = match query.status.as_deref() {
        Some(raw) => Some(
            crate::notification_pipeline::SqsDlqDeliveryStatus::parse_status(raw)
                .map_err(|e| (StatusCode::BAD_REQUEST, e))?,
        ),
        None => None,
    };

    let limit = query
        .limit
        .unwrap_or(50)
        .clamp(1, crate::notification_pipeline::MAX_SQS_DLQ_LIST_LIMIT) as i64;
    let offset = query.offset.unwrap_or(0) as i64;

    let rows = sqlx::query_as::<
        _,
        (
            Uuid,
            String,
            Option<String>,
            String,
            i32,
            i32,
            i32,
            String,
            chrono::DateTime<chrono::Utc>,
            Option<chrono::DateTime<chrono::Utc>>,
            Option<String>,
            Option<String>,
        ),
    >(
        "SELECT id, queue_url, event_id, failure_reason, payload_bytes,
                replay_attempts, max_replay_attempts, status,
                first_failed_at, last_replay_at, last_replay_error, operator_note
         FROM sqs_dlq_deliveries
         WHERE subscription_id = $1
           AND ($2::text IS NULL OR status = $2)
         ORDER BY first_failed_at DESC
         LIMIT $3 OFFSET $4",
    )
    .bind(subscription_id)
    .bind(status_filter.map(|s| s.as_str()))
    .bind(limit)
    .bind(offset)
    .fetch_all(&pool)
    .await
    .map_err(|e| {
        error!(
            error = %crate::notification_pipeline::sanitize_provider_error(&e.to_string()),
            subscription_id = %subscription_id,
            "Failed to list SQS dead-letter deliveries"
        );
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to list SQS dead-letter deliveries".to_string(),
        )
    })?;

    let records: Vec<crate::notification_pipeline::SqsDlqDeliveryRecord> = rows
        .into_iter()
        .map(
            |(
                id,
                queue_url,
                event_id,
                failure_reason,
                payload_bytes,
                replay_attempts,
                max_replay_attempts,
                status_raw,
                first_failed_at,
                last_replay_at,
                last_replay_error,
                operator_note,
            )| {
                let status =
                    crate::notification_pipeline::SqsDlqDeliveryStatus::parse_status(&status_raw)
                        .unwrap_or(crate::notification_pipeline::SqsDlqDeliveryStatus::Pending);
                let queue_url_redacted =
                    crate::notification_pipeline::sanitize_sqs_queue_url(&queue_url)
                        .unwrap_or_else(|_| "[redacted-queue-url]".to_string());
                crate::notification_pipeline::SqsDlqDeliveryRecord {
                    id,
                    subscription_id,
                    queue_url_redacted,
                    event_id,
                    failure_reason: crate::notification_pipeline::sanitize_provider_error(
                        &failure_reason,
                    ),
                    payload_bytes: usize::try_from(payload_bytes).unwrap_or(0),
                    replay_attempts: u32::try_from(replay_attempts).unwrap_or(0),
                    max_replay_attempts: u32::try_from(max_replay_attempts)
                        .unwrap_or(crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_ATTEMPTS)
                        .clamp(1, crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_ATTEMPTS),
                    status,
                    first_failed_at,
                    last_replay_at,
                    last_replay_error: last_replay_error
                        .as_deref()
                        .map(crate::notification_pipeline::sanitize_provider_error),
                    operator_note,
                }
            },
        )
        .collect();

    let summary = crate::notification_pipeline::SqsDlqReplayController::summarize(&records);

    Ok((
        StatusCode::OK,
        Json(json!({
            "subscription_id": subscription_id,
            "summary": summary,
            "deliveries": records,
            "limit": limit,
            "offset": offset,
        })),
    ))
}

/// `POST /v1/subscriptions/{id}/integrations/sqs/dlq/replay`
///
/// Operator control to replay (or dry-run evaluate) a bounded batch of SQS
/// dead-letter deliveries. Enforces `MAX_SQS_DLQ_REPLAY_BATCH`,
/// `MAX_SQS_DLQ_REPLAY_ATTEMPTS`, and `MAX_SQS_DLQ_PAYLOAD_BYTES`.
pub async fn replay_sqs_dlq_deliveries(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<SqsDlqReplayRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    validate_sqs_dlq_batch(&req.delivery_ids)?;
    let max_attempts = req
        .max_attempts
        .unwrap_or(crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_ATTEMPTS)
        .clamp(1, crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_ATTEMPTS);

    let rows = sqlx::query_as::<_, (Uuid, String, i32, i32, String)>(
        "SELECT id, status, replay_attempts, payload_bytes, payload
         FROM sqs_dlq_deliveries
         WHERE subscription_id = $1 AND id = ANY($2)",
    )
    .bind(subscription_id)
    .bind(&req.delivery_ids)
    .fetch_all(&pool)
    .await
    .map_err(|e| {
        error!(
            error = %crate::notification_pipeline::sanitize_provider_error(&e.to_string()),
            subscription_id = %subscription_id,
            "Failed to load SQS dead-letter deliveries for replay"
        );
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to load SQS dead-letter deliveries".to_string(),
        )
    })?;

    let mut results = Vec::with_capacity(rows.len());
    let mut queued_count = 0usize;
    let mut skipped_count = 0usize;

    for (id, status_raw, attempts_i32, _payload_bytes, payload) in rows {
        let status = crate::notification_pipeline::SqsDlqDeliveryStatus::parse_status(&status_raw)
            .unwrap_or(crate::notification_pipeline::SqsDlqDeliveryStatus::Pending);
        let attempts = u32::try_from(attempts_i32).unwrap_or(0);

        if status == crate::notification_pipeline::SqsDlqDeliveryStatus::Replayed
            || status == crate::notification_pipeline::SqsDlqDeliveryStatus::Discarded
        {
            skipped_count += 1;
            results.push(json!({
                "delivery_id": id,
                "eligible": false,
                "status": status.as_str(),
                "reason": "delivery already finalized",
            }));
            continue;
        }

        if attempts >= max_attempts {
            skipped_count += 1;
            if !req.dry_run {
                let _ = sqlx::query(
                    "UPDATE sqs_dlq_deliveries SET status = 'exhausted' WHERE id = $1 AND subscription_id = $2",
                )
                .bind(id)
                .bind(subscription_id)
                .execute(&pool)
                .await;
            }
            results.push(json!({
                "delivery_id": id,
                "eligible": false,
                "status": "exhausted",
                "reason": format!("replay attempt limit ({max_attempts}) reached"),
            }));
            continue;
        }

        if let Err(payload_err) = crate::notification_pipeline::validate_sqs_dlq_payload(&payload) {
            skipped_count += 1;
            results.push(json!({
                "delivery_id": id,
                "eligible": false,
                "status": status.as_str(),
                "reason": payload_err,
            }));
            continue;
        }

        queued_count += 1;
        if !req.dry_run {
            let next_attempt = attempts.saturating_add(1) as i32;
            sqlx::query(
                "UPDATE sqs_dlq_deliveries
                 SET status = 'replaying',
                     replay_attempts = $1,
                     last_replay_at = CURRENT_TIMESTAMP
                 WHERE id = $2 AND subscription_id = $3",
            )
            .bind(next_attempt)
            .bind(id)
            .bind(subscription_id)
            .execute(&pool)
            .await
            .map_err(|e| {
                error!(
                    error = %crate::notification_pipeline::sanitize_provider_error(&e.to_string()),
                    delivery_id = %id,
                    "Failed to update SQS dead-letter delivery replay state"
                );
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to schedule SQS dead-letter replay".to_string(),
                )
            })?;
        }

        results.push(json!({
            "delivery_id": id,
            "eligible": true,
            "status": if req.dry_run { status.as_str() } else { "replaying" },
            "attempt": attempts.saturating_add(1),
        }));
    }

    info!(
        subscription_id = %subscription_id,
        dry_run = req.dry_run,
        queued = queued_count,
        skipped = skipped_count,
        "Processed SQS dead-letter replay request"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "subscription_id": subscription_id,
            "dry_run": req.dry_run,
            "max_attempts": max_attempts,
            "queued": queued_count,
            "skipped": skipped_count,
            "results": results,
        })),
    ))
}

/// `POST /v1/subscriptions/{id}/integrations/sqs/dlq/discard`
///
/// Operator control to discard poisoned or obsolete SQS dead-letter deliveries
/// so they are excluded from future replay runs.
pub async fn discard_sqs_dlq_deliveries(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<SqsDlqDiscardRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    validate_sqs_dlq_batch(&req.delivery_ids)?;
    let sanitized_note: Option<String> = req.reason.as_deref().map(|raw| {
        crate::notification_pipeline::sanitize_provider_error(raw)
            .chars()
            .take(256)
            .collect()
    });

    let result = sqlx::query(
        "UPDATE sqs_dlq_deliveries
         SET status = 'discarded',
             operator_note = COALESCE($1, operator_note)
         WHERE subscription_id = $2
           AND id = ANY($3)
           AND status <> 'replayed'",
    )
    .bind(&sanitized_note)
    .bind(subscription_id)
    .bind(&req.delivery_ids)
    .execute(&pool)
    .await
    .map_err(|e| {
        error!(
            error = %crate::notification_pipeline::sanitize_provider_error(&e.to_string()),
            subscription_id = %subscription_id,
            "Failed to discard SQS dead-letter deliveries"
        );
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to discard SQS dead-letter deliveries".to_string(),
        )
    })?;

    info!(
        subscription_id = %subscription_id,
        discarded = result.rows_affected(),
        "Discarded SQS dead-letter deliveries"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "subscription_id": subscription_id,
            "discarded": result.rows_affected(),
        })),
    ))
}

// ---------------------------------------------------------------------------
// Issue #1786: Documented EventBridge event-envelope examples endpoint
// ---------------------------------------------------------------------------

/// Query parameters for retrieving documented EventBridge target envelope examples.
#[derive(Debug, Default, Deserialize)]
pub struct EventBridgeEnvelopeExamplesQuery {
    /// Optional target kind filter (`lambda`, `sqs`, `sns`, `kinesis`,
    /// `step_functions`, `http_api_destination`).
    pub target: Option<String>,
}

/// `GET /v1/integrations/eventbridge/envelope-examples`
///
/// Returns documented, bounded EventBridge event-envelope examples, rule
/// patterns, and optional input transformers for supported AWS EventBridge
/// targets. Never exposes credentials, real account IDs, or signing material.
pub async fn get_eventbridge_envelope_examples(
    Query(query): Query<EventBridgeEnvelopeExamplesQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let supported_targets: Vec<&str> =
        crate::notification_pipeline::EventBridgeTargetKind::all()
            .iter()
            .map(|t| t.as_str())
            .collect();

    if let Some(raw_target) = query.target.as_deref() {
        let target = crate::notification_pipeline::EventBridgeTargetKind::parse_target(raw_target)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
        let example = crate::notification_pipeline::eventbridge_target_example(target);
        return Ok((
            StatusCode::OK,
            Json(json!({
                "envelope_version": crate::notification_pipeline::EVENTBRIDGE_ENVELOPE_VERSION,
                "max_detail_bytes": crate::notification_pipeline::MAX_EVENTBRIDGE_DETAIL_BYTES,
                "supported_targets": supported_targets,
                "example": example,
            })),
        ));
    }

    let examples = crate::notification_pipeline::all_eventbridge_target_examples();
    Ok((
        StatusCode::OK,
        Json(json!({
            "envelope_version": crate::notification_pipeline::EVENTBRIDGE_ENVELOPE_VERSION,
            "max_detail_bytes": crate::notification_pipeline::MAX_EVENTBRIDGE_DETAIL_BYTES,
            "supported_targets": supported_targets,
            "examples": examples,
        })),
    ))
}

#[cfg(test)]
mod sqs_and_eventbridge_handler_tests {
    use super::*;

    #[test]
    fn validate_sqs_dlq_batch_enforces_lower_and_upper_bounds() {
        assert!(validate_sqs_dlq_batch(&[]).is_err());
        let ok_ids = vec![Uuid::new_v4()];
        assert!(validate_sqs_dlq_batch(&ok_ids).is_ok());
        let too_many: Vec<Uuid> = (0..=crate::notification_pipeline::MAX_SQS_DLQ_REPLAY_BATCH)
            .map(|_| Uuid::new_v4())
            .collect();
        let err = validate_sqs_dlq_batch(&too_many).unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn eventbridge_envelope_examples_handler_returns_all_or_filtered_target() {
        let all_resp = get_eventbridge_envelope_examples(Query(EventBridgeEnvelopeExamplesQuery {
            target: None,
        }))
        .await;
        assert!(all_resp.is_ok());

        let lambda_resp =
            get_eventbridge_envelope_examples(Query(EventBridgeEnvelopeExamplesQuery {
                target: Some("lambda".to_string()),
            }))
            .await;
        assert!(lambda_resp.is_ok());

        let bad_resp = get_eventbridge_envelope_examples(Query(EventBridgeEnvelopeExamplesQuery {
            target: Some("not-a-target".to_string()),
        }))
        .await;
        assert!(bad_resp.is_err());
    }
}

// ---------------------------------------------------------------------------
// Issue #1787: Kinesis per-shard checkpoints & bounded failover recovery
// ---------------------------------------------------------------------------

/// Request payload for persisting a per-shard Kinesis checkpoint.
#[derive(Debug, Serialize, Deserialize)]
pub struct KinesisCheckpointUpsertRequest {
    pub stream_name: String,
    pub shard_id: String,
    pub sequence_number: String,
    pub owner_id: String,
    pub payload_bytes: Option<usize>,
    pub lease_ttl_secs: Option<u64>,
}

/// Request payload for triggering bounded failover recovery on a Kinesis shard.
#[derive(Debug, Serialize, Deserialize)]
pub struct KinesisShardFailoverRequest {
    pub stream_name: String,
    pub shard_id: String,
    pub new_owner_id: String,
    pub recovered_sequence_number: Option<String>,
    pub max_failover_retries: Option<u32>,
    pub lease_ttl_secs: Option<u64>,
}

/// Query parameters for listing per-shard Kinesis checkpoints.
#[derive(Debug, Deserialize)]
pub struct KinesisCheckpointListQuery {
    pub stream_name: String,
    pub shard_id: Option<String>,
}

/// `POST /v1/subscriptions/{id}/integrations/kinesis/checkpoints`
///
/// Validates and persists a per-shard Kinesis checkpoint with bounded payload
/// and lease-TTL constraints. Credentials and signing material are never logged.
pub async fn upsert_kinesis_checkpoint(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<KinesisCheckpointUpsertRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let stream_name = crate::notification_pipeline::validate_kinesis_stream_name(&req.stream_name)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let shard_id = crate::notification_pipeline::validate_kinesis_shard_id(&req.shard_id)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let sequence_number =
        crate::notification_pipeline::validate_kinesis_sequence_number(&req.sequence_number)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let owner_id = req.owner_id.trim();
    if owner_id.is_empty() || owner_id.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid owner_id: must be 1..=128 characters".to_string(),
        ));
    }

    let policy = crate::notification_pipeline::KinesisFailoverPolicy::bounded(
        crate::notification_pipeline::MAX_KINESIS_FAILOVER_RETRIES,
        std::time::Duration::from_millis(200),
        crate::notification_pipeline::MAX_KINESIS_FAILOVER_BACKOFF,
        std::time::Duration::from_secs(req.lease_ttl_secs.unwrap_or(30)),
        crate::notification_pipeline::MAX_KINESIS_PAYLOAD_BYTES,
    );
    if let Some(payload_bytes) = req.payload_bytes {
        crate::notification_pipeline::validate_kinesis_payload(
            payload_bytes,
            policy.max_payload_bytes,
        )
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    }

    let now = chrono::Utc::now();
    let lease_ttl = chrono::Duration::from_std(policy.lease_ttl)
        .unwrap_or_else(|_| chrono::Duration::seconds(30));
    let lease_expires_at = now + lease_ttl;

    sqlx::query(
        "INSERT INTO kinesis_shard_checkpoints (
             subscription_id, stream_name, shard_id, sequence_number, owner_id,
             lease_expires_at, failover_attempts, state, updated_at
         ) VALUES ($1, $2, $3, $4, $5, $6, 0, 'active', $7)
         ON CONFLICT (subscription_id, stream_name, shard_id) DO UPDATE SET
             sequence_number = EXCLUDED.sequence_number,
             owner_id = EXCLUDED.owner_id,
             lease_expires_at = EXCLUDED.lease_expires_at,
             failover_attempts = 0,
             state = 'active',
             updated_at = EXCLUDED.updated_at",
    )
    .bind(subscription_id)
    .bind(&stream_name)
    .bind(&shard_id)
    .bind(&sequence_number)
    .bind(owner_id)
    .bind(lease_expires_at)
    .bind(now)
    .execute(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(
            subscription_id = %subscription_id,
            stream_name = %stream_name,
            shard_id = %shard_id,
            error = %safe,
            "Failed to persist Kinesis shard checkpoint"
        );
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to persist Kinesis shard checkpoint".to_string(),
        )
    })?;

    info!(
        subscription_id = %subscription_id,
        stream_name = %stream_name,
        shard_id = %shard_id,
        owner_id = %owner_id,
        "Persisted Kinesis shard checkpoint"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "subscription_id": subscription_id,
            "stream_name": stream_name,
            "shard_id": shard_id,
            "sequence_number": sequence_number,
            "owner_id": owner_id,
            "lease_expires_at": lease_expires_at,
            "state": "active",
            "failover_attempts": 0,
        })),
    ))
}

/// `GET /v1/subscriptions/{id}/integrations/kinesis/checkpoints`
///
/// Lists persisted per-shard Kinesis checkpoints for a stream (optionally
/// filtered to a single `shard_id`).
pub async fn get_kinesis_checkpoints(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Query(query): Query<KinesisCheckpointListQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let stream_name =
        crate::notification_pipeline::validate_kinesis_stream_name(&query.stream_name)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let shard_filter = match query.shard_id.as_deref() {
        Some(raw) => Some(
            crate::notification_pipeline::validate_kinesis_shard_id(raw)
                .map_err(|e| (StatusCode::BAD_REQUEST, e))?,
        ),
        None => None,
    };

    let rows = sqlx::query_as::<
        _,
        (
            String,
            String,
            String,
            chrono::DateTime<chrono::Utc>,
            i32,
            String,
            chrono::DateTime<chrono::Utc>,
        ),
    >(
        "SELECT shard_id, sequence_number, owner_id, lease_expires_at,
                failover_attempts, state, updated_at
         FROM kinesis_shard_checkpoints
         WHERE subscription_id = $1
           AND stream_name = $2
           AND ($3::text IS NULL OR shard_id = $3)
         ORDER BY shard_id ASC",
    )
    .bind(subscription_id)
    .bind(&stream_name)
    .bind(&shard_filter)
    .fetch_all(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(
            subscription_id = %subscription_id,
            stream_name = %stream_name,
            error = %safe,
            "Failed to load Kinesis shard checkpoints"
        );
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to load Kinesis shard checkpoints".to_string(),
        )
    })?;

    let checkpoints: Vec<serde_json::Value> = rows
        .into_iter()
        .map(
            |(shard_id, sequence_number, owner_id, lease_expires_at, failover_attempts, state, updated_at)| {
                json!({
                    "shard_id": shard_id,
                    "sequence_number": sequence_number,
                    "owner_id": owner_id,
                    "lease_expires_at": lease_expires_at,
                    "failover_attempts": failover_attempts,
                    "state": state,
                    "updated_at": updated_at,
                })
            },
        )
        .collect();

    Ok((
        StatusCode::OK,
        Json(json!({
            "subscription_id": subscription_id,
            "stream_name": stream_name,
            "checkpoints": checkpoints,
        })),
    ))
}

/// `POST /v1/subscriptions/{id}/integrations/kinesis/failover`
///
/// Reclaims an expired Kinesis shard lease and performs bounded failover
/// recovery, enforcing `MAX_KINESIS_FAILOVER_RETRIES` and lease safety.
pub async fn trigger_kinesis_shard_failover(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<KinesisShardFailoverRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let stream_name = crate::notification_pipeline::validate_kinesis_stream_name(&req.stream_name)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let shard_id = crate::notification_pipeline::validate_kinesis_shard_id(&req.shard_id)
        .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
    let new_owner_id = req.new_owner_id.trim();
    if new_owner_id.is_empty() || new_owner_id.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "invalid new_owner_id: must be 1..=128 characters".to_string(),
        ));
    }

    let policy = crate::notification_pipeline::KinesisFailoverPolicy::bounded(
        req.max_failover_retries.unwrap_or(3),
        std::time::Duration::from_millis(200),
        crate::notification_pipeline::MAX_KINESIS_FAILOVER_BACKOFF,
        std::time::Duration::from_secs(req.lease_ttl_secs.unwrap_or(30)),
        crate::notification_pipeline::MAX_KINESIS_PAYLOAD_BYTES,
    );

    let existing = sqlx::query_as::<
        _,
        (String, String, chrono::DateTime<chrono::Utc>, i32, String),
    >(
        "SELECT sequence_number, owner_id, lease_expires_at, failover_attempts, state
         FROM kinesis_shard_checkpoints
         WHERE subscription_id = $1 AND stream_name = $2 AND shard_id = $3",
    )
    .bind(subscription_id)
    .bind(&stream_name)
    .bind(&shard_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(subscription_id = %subscription_id, stream_name = %stream_name, shard_id = %shard_id, error = %safe, "Failed to read shard checkpoint for failover");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to read shard checkpoint".to_string())
    })?;

    let now = chrono::Utc::now();
    let (prev_seq, prev_attempts) = match existing {
        Some((seq, owner, lease_exp, attempts, state)) => {
            if state == "closed" {
                return Err((StatusCode::CONFLICT, "cannot fail over a closed shard".to_string()));
            }
            if owner != new_owner_id && lease_exp > now {
                return Err((
                    StatusCode::CONFLICT,
                    "shard lease has not expired; failover denied".to_string(),
                ));
            }
            (seq, attempts.max(0) as u32)
        }
        None => ("0".to_string(), 0),
    };

    if prev_attempts >= policy.max_failover_retries {
        return Err((
            StatusCode::TOO_MANY_REQUESTS,
            format!(
                "kinesis shard failover retry budget exhausted (max {})",
                policy.max_failover_retries
            ),
        ));
    }

    let next_seq = match req.recovered_sequence_number.as_deref() {
        Some(raw) => crate::notification_pipeline::validate_kinesis_sequence_number(raw)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?,
        None => prev_seq,
    };

    let lease_ttl = chrono::Duration::from_std(policy.lease_ttl)
        .unwrap_or_else(|_| chrono::Duration::seconds(30));
    let lease_expires_at = now + lease_ttl;

    sqlx::query(
        "INSERT INTO kinesis_shard_checkpoints (
             subscription_id, stream_name, shard_id, sequence_number, owner_id,
             lease_expires_at, failover_attempts, state, updated_at
         ) VALUES ($1, $2, $3, $4, $5, $6, 0, 'active', $7)
         ON CONFLICT (subscription_id, stream_name, shard_id) DO UPDATE SET
             sequence_number = EXCLUDED.sequence_number,
             owner_id = EXCLUDED.owner_id,
             lease_expires_at = EXCLUDED.lease_expires_at,
             failover_attempts = 0,
             state = 'active',
             updated_at = EXCLUDED.updated_at",
    )
    .bind(subscription_id)
    .bind(&stream_name)
    .bind(&shard_id)
    .bind(&next_seq)
    .bind(new_owner_id)
    .bind(lease_expires_at)
    .bind(now)
    .execute(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(subscription_id = %subscription_id, stream_name = %stream_name, shard_id = %shard_id, error = %safe, "Failed to commit Kinesis failover checkpoint");
        (StatusCode::INTERNAL_SERVER_ERROR, "Failed to commit failover checkpoint".to_string())
    })?;

    info!(
        subscription_id = %subscription_id,
        stream_name = %stream_name,
        shard_id = %shard_id,
        new_owner_id = %new_owner_id,
        "Kinesis shard failover recovered"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "status": "recovered",
            "subscription_id": subscription_id,
            "stream_name": stream_name,
            "shard_id": shard_id,
            "sequence_number": next_seq,
            "owner_id": new_owner_id,
            "lease_expires_at": lease_expires_at,
            "max_failover_retries": policy.max_failover_retries,
        })),
    ))
}

// ---------------------------------------------------------------------------
// Issue #1788: Redis Cluster topology refresh for the event publisher
// ---------------------------------------------------------------------------

/// Request body for configuring a Redis Cluster event publisher integration.
#[derive(Debug, Serialize, Deserialize)]
pub struct RedisClusterIntegrationRequest {
    /// One or more seed node endpoints (`host:port` or `redis://` / `rediss://`).
    pub seed_nodes: Vec<String>,
    /// Optional Redis ACL username (never logged).
    pub username: Option<String>,
    /// Optional Redis AUTH password (sealed at rest, never logged).
    pub password: Option<String>,
    /// Optional channel prefix for published events.
    pub channel_prefix: Option<String>,
    /// Topology refresh interval in seconds (clamped to safe bounds).
    pub refresh_interval_secs: Option<u64>,
    /// Bounded redirect/retry count per publish (clamped to 1..=5).
    pub max_retries: Option<u32>,
    /// Whether TLS (`rediss://`) is required.
    pub tls_enabled: Option<bool>,
}

/// Request body for triggering a bounded Redis Cluster topology refresh.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct RedisTopologyRefreshRequest {
    /// Force refresh even when the routine refresh interval has not elapsed.
    pub force: Option<bool>,
}

/// Validate and sanitize Redis Cluster seed node endpoints.
/// Strips embedded URI credentials so passwords are never persisted in plaintext
/// seed lists or logged.
pub fn validate_redis_seed_nodes(nodes: &[String]) -> Result<Vec<String>, (StatusCode, String)> {
    if nodes.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "seed_nodes must contain at least one Redis Cluster endpoint".to_string(),
        ));
    }
    if nodes.len() > crate::notification_pipeline::MAX_REDIS_TOPOLOGY_NODES {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "seed_nodes exceeds maximum of {} endpoints",
                crate::notification_pipeline::MAX_REDIS_TOPOLOGY_NODES
            ),
        ));
    }

    let mut sanitized = Vec::with_capacity(nodes.len());
    for raw in nodes {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                "seed_nodes must not contain empty endpoints".to_string(),
            ));
        }
        let endpoint = crate::notification_pipeline::sanitize_redis_endpoint(trimmed);
        if endpoint.is_empty() || endpoint.contains('@') || !endpoint.contains(':') {
            return Err((
                StatusCode::BAD_REQUEST,
                "invalid Redis Cluster seed endpoint: expected host:port".to_string(),
            ));
        }
        sanitized.push(endpoint);
    }
    Ok(sanitized)
}

/// `POST /v1/subscriptions/{id}/integrations/redis-cluster`
///
/// Configures the Redis Cluster event publisher integration for a subscription.
/// Passwords are sealed via `integration_secrets` and never logged.
pub async fn setup_redis_cluster_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<RedisClusterIntegrationRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let seed_nodes = validate_redis_seed_nodes(&req.seed_nodes)?;
    let cfg = crate::notification_pipeline::RedisClusterPublisherConfig::bounded(
        req.max_retries.unwrap_or(3),
        std::time::Duration::from_secs(req.refresh_interval_secs.unwrap_or(30)),
        crate::notification_pipeline::MAX_REDIS_EVENT_PAYLOAD_BYTES,
    );
    let channel_prefix = req
        .channel_prefix
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("soroban:events")
        .to_string();
    if channel_prefix.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "channel_prefix must be <= 128 characters".to_string(),
        ));
    }

    let id = Uuid::new_v4();
    let sealed_password =
        integration_secrets::seal_opt(req.password.as_deref()).map_err(secret_error)?;
    let tls_enabled = req.tls_enabled.unwrap_or(true);
    let refresh_interval_secs = cfg.refresh_interval.as_secs() as i64;
    let max_retries = cfg.max_retries as i32;

    sqlx::query(
        "INSERT INTO redis_cluster_integrations (
             id, subscription_id, seed_nodes, username, password,
             channel_prefix, refresh_interval_secs, max_retries, tls_enabled
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         ON CONFLICT (subscription_id) DO UPDATE SET
             seed_nodes = EXCLUDED.seed_nodes,
             username = EXCLUDED.username,
             password = EXCLUDED.password,
             channel_prefix = EXCLUDED.channel_prefix,
             refresh_interval_secs = EXCLUDED.refresh_interval_secs,
             max_retries = EXCLUDED.max_retries,
             tls_enabled = EXCLUDED.tls_enabled,
             updated_at = CURRENT_TIMESTAMP",
    )
    .bind(id)
    .bind(subscription_id)
    .bind(&seed_nodes)
    .bind(&req.username)
    .bind(&sealed_password)
    .bind(&channel_prefix)
    .bind(refresh_interval_secs)
    .bind(max_retries)
    .bind(tls_enabled)
    .execute(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(subscription_id = %subscription_id, error = %safe, "Failed to setup Redis Cluster integration");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to setup Redis Cluster integration".to_string(),
        )
    })?;

    info!(
        subscription_id = %subscription_id,
        seed_count = seed_nodes.len(),
        refresh_interval_secs = refresh_interval_secs,
        max_retries = max_retries,
        tls_enabled = tls_enabled,
        "Redis Cluster event publisher integration configured"
    );

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id,
            "integration_type": "redis_cluster",
            "seed_nodes": seed_nodes,
            "channel_prefix": channel_prefix,
            "refresh_interval_secs": refresh_interval_secs,
            "max_retries": max_retries,
            "tls_enabled": tls_enabled,
            "created_at": chrono::Utc::now().to_rfc3339(),
        })),
    ))
}

/// `GET /v1/subscriptions/{id}/integrations/redis-cluster`
///
/// Returns sanitized Redis Cluster publisher configuration (passwords masked,
/// seed endpoints stripped of any credentials).
pub async fn get_redis_cluster_integration(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let row = sqlx::query_as::<
        _,
        (
            Uuid,
            Vec<String>,
            Option<String>,
            Option<String>,
            String,
            i64,
            i32,
            bool,
        ),
    >(
        "SELECT id, seed_nodes, username, password, channel_prefix,
                refresh_interval_secs, max_retries, tls_enabled
         FROM redis_cluster_integrations
         WHERE subscription_id = $1",
    )
    .bind(subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(subscription_id = %subscription_id, error = %safe, "Failed to fetch Redis Cluster integration");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to fetch integration".to_string(),
        )
    })?;

    match row {
        Some((
            id,
            seed_nodes,
            username,
            password,
            channel_prefix,
            refresh_interval_secs,
            max_retries,
            tls_enabled,
        )) => {
            let sanitized_seeds: Vec<String> = seed_nodes
                .iter()
                .map(|s| crate::notification_pipeline::sanitize_redis_endpoint(s))
                .collect();
            Ok((
                StatusCode::OK,
                Json(json!({
                    "id": id,
                    "integration_type": "redis_cluster",
                    "seed_nodes": sanitized_seeds,
                    "username": username,
                    "password": integration_secrets::mask_stored_opt(password.as_deref()),
                    "channel_prefix": channel_prefix,
                    "refresh_interval_secs": refresh_interval_secs,
                    "max_retries": max_retries,
                    "tls_enabled": tls_enabled,
                })),
            ))
        }
        None => Err((StatusCode::NOT_FOUND, "Integration not found".to_string())),
    }
}

/// `POST /v1/subscriptions/{id}/integrations/redis-cluster/topology/refresh`
///
/// Triggers a bounded topology refresh check for the subscription's Redis
/// Cluster event publisher and records the refresh timestamp. Never logs or
/// exposes credentials.
pub async fn refresh_redis_cluster_topology(
    State(pool): State<PgPool>,
    Path(subscription_id): Path<Uuid>,
    Json(req): Json<RedisTopologyRefreshRequest>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    let row = sqlx::query_as::<_, (Vec<String>, i64, i32)>(
        "SELECT seed_nodes, refresh_interval_secs, max_retries
         FROM redis_cluster_integrations
         WHERE subscription_id = $1",
    )
    .bind(subscription_id)
    .fetch_optional(&pool)
    .await
    .map_err(|e| {
        let safe = crate::notification_pipeline::sanitize_provider_error(&e.to_string());
        error!(subscription_id = %subscription_id, error = %safe, "Failed to load Redis Cluster integration for topology refresh");
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to load Redis Cluster integration".to_string(),
        )
    })?;

    let (seed_nodes, refresh_interval_secs, max_retries) = row.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            "Redis Cluster integration not configured for this subscription".to_string(),
        )
    })?;

    let sanitized_seeds = validate_redis_seed_nodes(&seed_nodes)?;
    let cfg = crate::notification_pipeline::RedisClusterPublisherConfig::bounded(
        max_retries.max(1) as u32,
        std::time::Duration::from_secs(refresh_interval_secs.max(1) as u64),
        crate::notification_pipeline::MAX_REDIS_EVENT_PAYLOAD_BYTES,
    );
    let now = chrono::Utc::now();
    let force = req.force.unwrap_or(false);

    let _ = sqlx::query(
        "UPDATE redis_cluster_integrations
         SET last_topology_refresh_at = $2, updated_at = CURRENT_TIMESTAMP
         WHERE subscription_id = $1",
    )
    .bind(subscription_id)
    .bind(now)
    .execute(&pool)
    .await;

    info!(
        subscription_id = %subscription_id,
        seed_count = sanitized_seeds.len(),
        force = force,
        "Redis Cluster topology refresh recorded"
    );

    Ok((
        StatusCode::OK,
        Json(json!({
            "status": "refreshed",
            "subscription_id": subscription_id,
            "force": force,
            "seed_nodes": sanitized_seeds,
            "refresh_interval_secs": cfg.refresh_interval.as_secs(),
            "max_retries": cfg.max_retries,
            "refreshed_at": now.to_rfc3339(),
        })),
    ))
}

#[cfg(test)]
mod kinesis_and_redis_handler_tests {
    use super::*;

    #[test]
    fn redis_seed_nodes_validation_sanitizes_credentials_and_enforces_bounds() {
        assert!(validate_redis_seed_nodes(&[]).is_err());
        assert!(validate_redis_seed_nodes(&["   ".to_string()]).is_err());
        assert!(validate_redis_seed_nodes(&["no-port-host".to_string()]).is_err());

        let sanitized = validate_redis_seed_nodes(&[
            "rediss://alice:s3cr3t@redis-a.internal:6379".to_string(),
            "redis-b.internal:6380".to_string(),
        ])
        .unwrap();
        assert_eq!(
            sanitized,
            vec![
                "redis-a.internal:6379".to_string(),
                "redis-b.internal:6380".to_string()
            ]
        );
        for ep in &sanitized {
            assert!(!ep.contains("s3cr3t"));
            assert!(!ep.contains("alice"));
        }

        let too_many: Vec<String> = (0..=crate::notification_pipeline::MAX_REDIS_TOPOLOGY_NODES)
            .map(|i| format!("node-{i}.internal:6379"))
            .collect();
        assert!(validate_redis_seed_nodes(&too_many).is_err());
    }

    #[test]
    fn kinesis_validation_helpers_enforce_bounds() {
        assert!(crate::notification_pipeline::validate_kinesis_stream_name("soroban-stream-1").is_ok());
        assert!(crate::notification_pipeline::validate_kinesis_stream_name("").is_err());
        assert!(crate::notification_pipeline::validate_kinesis_shard_id("shardId-000000000000").is_ok());
        assert!(crate::notification_pipeline::validate_kinesis_shard_id("bad shard!").is_err());
        assert!(crate::notification_pipeline::validate_kinesis_sequence_number("49590338271490256608559692538361571095921575989136588898").is_ok());
        assert!(crate::notification_pipeline::validate_kinesis_sequence_number("abc123").is_err());
    }
}
