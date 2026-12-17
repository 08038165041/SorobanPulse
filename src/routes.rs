use axum::{
    extract::State,
    http::StatusCode,
    middleware,
    response::IntoResponse,
    routing::{delete, get, post, put},
    Json, Router,
};
use serde_json::json;
use std::sync::Arc;
use tower_http::{
    cors::{Any, CorsLayer},
    trace::TraceLayer,
};
use utoipa::{
    openapi::security::{ApiKey, ApiKeyValue, Http, HttpAuthScheme, SecurityScheme},
    Modify, OpenApi,
};
use utoipa_swagger_ui::SwaggerUi;

use crate::{
    config::Config,
    dashboard,
    handlers::{
        admin, analytics, api_keys, audit, auth, billing, bulk, campaigns, contacts, custom_fields,
        domains, emails, events, exports, forms, health, imports, lists, meta, segments, senders,
        sequences, settings, sms, stats, templates, unsubscribe, webhooks,
    },
    middleware::auth as auth_middleware,
    models::AppState,
};

/// OpenAPI documentation for the API.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Email Service API",
        version = "1.0.0",
        description = "A comprehensive email service API for managing contacts, campaigns, templates, and more.\n\n## Authentication\n\nMost endpoints are protected. The following paths are always public and never require authentication:\n\n- `/health`\n- `/healthz/*`\n- `/unsubscribe`\n- `/v1/meta`\n- All dashboard paths (see `crate::dashboard::is_dashboard_path`)\n\nAll other routes require an API key when authentication is enabled. Two kinds of keys are accepted:\n\n- **Environment keys** configured via the `API_KEY` environment variable (comma-separated list). These are static keys with full access.\n- **DB-backed scoped keys** (issue #1258) prefixed with `sp_`, stored in the database and carrying explicit scopes. A `sp_` key is only accepted for routes whose required scope it holds.\n\nKeys may be supplied either as an `X-API-Key` header (`ApiKeyHeader`) or as a `Bearer` token (`BearerAuth`). Missing or invalid credentials return `401 Unauthorized`; a valid key lacking the required scope returns `403 Forbidden`.\n\n### Administrative endpoints\n\nRoutes under `/v1/admin/*` require an admin scope. When the `ADMIN_API_KEY` environment variable is set, requests must present that key (or a DB-backed key with the admin scope). When `ADMIN_API_KEY` is **unset**, `admin_auth_middleware` is a no-op and admin routes are **not** protected by an admin key (fail-open). Operators should always set `ADMIN_API_KEY` in production.\n\n### Rate limiting\n\nRate limiting is applied per client. The effective limit depends on deployment configuration; trusted-proxy handling for deriving the client IP is not yet implemented, so limits are not guaranteed to be per-IP behind a proxy."
    ),
    modifiers(&SecurityAddon),
    tags(
        (name = "Health", description = "Health check endpoints"),
        (name = "Auth", description = "Authentication endpoints"),
        (name = "Contacts", description = "Contact management"),
        (name = "Lists", description = "List management"),
        (name = "Campaigns", description = "Campaign management"),
        (name = "Templates", description = "Template management"),
        (name = "Sequences", description = "Email sequence management"),
        (name = "Forms", description = "Form management"),
        (name = "Segments", description = "Segment management"),
        (name = "Custom Fields", description = "Custom field management"),
        (name = "Senders", description = "Sender management"),
        (name = "Domains", description = "Domain management"),
        (name = "Webhooks", description = "Webhook management"),
        (name = "Events", description = "Event tracking"),
        (name = "Analytics", description = "Analytics and reporting"),
        (name = "Stats", description = "Statistics"),
        (name = "Bulk", description = "Bulk operations"),
        (name = "Imports", description = "Data imports"),
        (name = "Exports", description = "Data exports"),
        (name = "API Keys", description = "API key management"),
        (name = "Audit", description = "Audit logs"),
        (name = "Billing", description = "Billing and subscriptions"),
        (name = "Settings", description = "Application settings"),
        (name = "SMS", description = "SMS messaging"),
        (name = "Admin", description = "Administrative endpoints"),
        (name = "Meta", description = "API metadata")
    ),
    paths(
        health::health_check,
        health::healthz,
        health::healthz_ready,
        health::healthz_live,
        auth::login,
        auth::register,
        auth::refresh_token,
        auth::logout,
        contacts::list_contacts,
        contacts::get_contact,
        contacts::create_contact,
        contacts::update_contact,
        contacts::delete_contact,
        lists::list_lists,
        lists::get_list,
        lists::create_list,
        lists::update_list,
        lists::delete_list,
        campaigns::list_campaigns,
        campaigns::get_campaign,
        campaigns::create_campaign,
        campaigns::update_campaign,
        campaigns::delete_campaign,
        campaigns::send_campaign,
        templates::list_templates,
        templates::get_template,
        templates::create_template,
        templates::update_template,
        templates::delete_template,
        sequences::list_sequences,
        sequences::get_sequence,
        sequences::create_sequence,
        sequences::update_sequence,
        sequences::delete_sequence,
        forms::list_forms,
        forms::get_form,
        forms::create_form,
        forms::update_form,
        forms::delete_form,
        segments::list_segments,
        segments::get_segment,
        segments::create_segment,
        segments::update_segment,
        segments::delete_segment,
        custom_fields::list_custom_fields,
        custom_fields::get_custom_field,
        custom_fields::create_custom_field,
        custom_fields::update_custom_field,
        custom_fields::delete_custom_field,
        senders::list_senders,
        senders::get_sender,
        senders::create_sender,
        senders::update_sender,
        senders::delete_sender,
        domains::list_domains,
        domains::get_domain,
        domains::create_domain,
        domains::update_domain,
        domains::delete_domain,
        webhooks::list_webhooks,
        webhooks::get_webhook,
        webhooks::create_webhook,
        webhooks::update_webhook,
        webhooks::delete_webhook,
        events::list_events,
        events::get_event,
        analytics::get_analytics,
        stats::get_stats,
        bulk::bulk_create_contacts,
        bulk::bulk_delete_contacts,
        imports::import_contacts,
        exports::export_contacts,
        api_keys::list_api_keys,
        api_keys::create_api_key,
        api_keys::delete_api_key,
        audit::list_audit_logs,
        billing::get_billing,
        settings::get_settings,
        settings::update_settings,
        sms::send_sms,
        admin::list_users,
        admin::get_user,
        admin::update_user,
        admin::delete_user,
        admin::get_system_stats,
        meta::get_meta,
        unsubscribe::unsubscribe
    ),
    components(schemas(
        crate::models::Contact,
        crate::models::List,
        crate::models::Campaign,
        crate::models::Template,
        crate::models::Sequence,
        crate::models::Form,
        crate::models::Segment,
        crate::models::CustomField,
        crate::models::Sender,
        crate::models::Domain,
        crate::models::Webhook,
        crate::models::Event,
        crate::models::ApiKey,
        crate::models::AuditLog,
        crate::models::User,
        crate::models::Settings,
        crate::models::SmsMessage,
        crate::models::Meta
    ))
)]
pub struct ApiDoc;

/// Adds the API key and bearer security schemes to the OpenAPI document.
struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "ApiKeyHeader",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::new("X-API-Key"))),
        );
        components.add_security_scheme(
            "BearerAuth",
            SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
        );
    }
}

/// Builds the application router with all routes and middleware.
pub fn build_router(state: Arc<AppState>, config: &Config) -> Router {
    let api_routes = Router::new()
        // Health
        .route("/health", get(health::health_check))
        .route("/healthz", get(health::healthz))
        .route("/healthz/ready", get(health::healthz_ready))
        .route("/healthz/live", get(health::healthz_live))
        // Auth
        .route("/v1/auth/login", post(auth::login))
        .route("/v1/auth/register", post(auth::register))
        .route("/v1/auth/refresh", post(auth::refresh_token))
        .route("/v1/auth/logout", post(auth::logout))
        // Contacts
        .route("/v1/contacts", get(contacts::list_contacts).post(contacts::create_contact))
        .route(
            "/v1/contacts/:id",
            get(contacts::get_contact)
                .put(contacts::update_contact)
                .delete(contacts::delete_contact),
        )
        // Lists
        .route("/v1/lists", get(lists::list_lists).post(lists::create_list))
        .route(
            "/v1/lists/:id",
            get(lists::get_list)
                .put(lists::update_list)
                .delete(lists::delete_list),
        )
        // Campaigns
        .route("/v1/campaigns", get(campaigns::list_campaigns).post(campaigns::create_campaign))
        .route(
            "/v1/campaigns/:id",
            get(campaigns::get_campaign)
                .put(campaigns::update_campaign)
                .delete(campaigns::delete_campaign),
        )
        .route("/v1/campaigns/:id/send", post(campaigns::send_campaign))
        // Templates
        .route("/v1/templates", get(templates::list_templates).post(templates::create_template))
        .route(
            "/v1/templates/:id",
            get(templates::get_template)
                .put(templates::update_template)
                .delete(templates::delete_template),
        )
        // Sequences
        .route("/v1/sequences", get(sequences::list_sequences).post(sequences::create_sequence))
        .route(
            "/v1/sequences/:id",
            get(sequences::get_sequence)
                .put(sequences::update_sequence)
                .delete(sequences::delete_sequence),
        )
        // Forms
        .route("/v1/forms", get(forms::list_forms).post(forms::create_form))
        .route(
            "/v1/forms/:id",
            get(forms::get_form)
                .put(forms::update_form)
                .delete(forms::delete_form),
        )
        // Segments
        .route("/v1/segments", get(segments::list_segments).post(segments::create_segment))
        .route(
            "/v1/segments/:id",
            get(segments::get_segment)
                .put(segments::update_segment)
                .delete(segments::delete_segment),
        )
        // Custom Fields
        .route(
            "/v1/custom-fields",
            get(custom_fields::list_custom_fields).post(custom_fields::create_custom_field),
        )
        .route(
            "/v1/custom-fields/:id",
            get(custom_fields::get_custom_field)
                .put(custom_fields::update_custom_field)
                .delete(custom_fields::delete_custom_field),
        )
        // Senders
        .route("/v1/senders", get(senders::list_senders).post(senders::create_sender))
        .route(
            "/v1/senders/:id",
            get(senders::get_sender)
                .put(senders::update_sender)
                .delete(senders::delete_sender),
        )
        // Domains
        .route("/v1/domains", get(domains::list_domains).post(domains::create_domain))
        .route(
            "/v1/domains/:id",
            get(domains::get_domain)
                .put(domains::update_domain)
                .delete(domains::delete_domain),
        )
        // Webhooks
        .route("/v1/webhooks", get(webhooks::list_webhooks).post(webhooks::create_webhook))
        .route(
            "/v1/webhooks/:id",
            get(webhooks::get_webhook)
                .put(webhooks::update_webhook)
                .delete(webhooks::delete_webhook),
        )
        // Events
        .route("/v1/events", get(events::list_events))
        .route("/v1/events/:id", get(events::get_event))
        // Analytics & Stats
        .route("/v1/analytics", get(analytics::get_analytics))
        .route("/v1/stats", get(stats::get_stats))
        // Bulk
        .route("/v1/bulk/contacts", post(bulk::bulk_create_contacts))
        .route("/v1/bulk/contacts/delete", post(bulk::bulk_delete_contacts))
        // Imports & Exports
        .route("/v1/imports/contacts", post(imports::import_contacts))
        .route("/v1/exports/contacts", get(exports::export_contacts))
        // API Keys
        .route("/v1/api-keys", get(api_keys::list_api_keys).post(api_keys::create_api_key))
        .route("/v1/api-keys/:id", delete(api_keys::delete_api_key))
        // Audit
        .route("/v1/audit-logs", get(audit::list_audit_logs))
        // Billing
        .route("/v1/billing", get(billing::get_billing))
        // Settings
        .route("/v1/settings", get(settings::get_settings).put(settings::update_settings))
        // SMS
        .route("/v1/sms/send", post(sms::send_sms))
        // Meta
        .route("/v1/meta", get(meta::get_meta))
        // Unsubscribe
        .route("/unsubscribe", get(unsubscribe::unsubscribe))
        // Admin
        .route("/v1/admin/users", get(admin::list_users))
        .route(
            "/v1/admin/users/:id",
            get(admin::get_user)
                .put(admin::update_user)
                .delete(admin::delete_user),
        )
        .route("/v1/admin/stats", get(admin::get_system_stats))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware::auth_middleware,
        ))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware::admin_auth_middleware,
        ));

    let mut router = Router::new()
        .merge(api_routes)
        .merge(dashboard::router(state.clone()))
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
        .with_state(state)
        .layer(TraceLayer::new_for_http())
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        );

    if config.enable_rate_limit {
        router = router.layer(middleware::from_fn_with_state(
            state.clone(),
            crate::middleware::rate_limit::rate_limit_middleware,
        ));
    }

    router
}

/// Returns a JSON error response.
pub fn error_response(status: StatusCode, message: &str) -> impl IntoResponse {
    (status, Json(json!({ "error": message })))
}
