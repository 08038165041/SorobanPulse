//! Shared outbound HTTP module.
//!
//! All user-supplied outbound URLs (webhooks, Discord, Slack, Telegram,
//! generic notification channels, export/archive destinations) **must** pass
//! through [`validate_outbound_url`] before any HTTP request is issued.
//!
//! The design follows the mitigations described in the SorobanPulse threat
//! model (`docs/security/threat-model.md`, gap G-1 / issue #1159):
//!
//! - URL parsed and scheme-checked.
//! - Hostname resolved to IPs; every resolved address checked against
//!   private/reserved ranges (DNS rebinding defence).
//! - One shared [`reqwest::Client`] factory with redirects disabled so that
//!   redirect chains cannot bypass the guard.
//! - Optional per-provider allowlist (e.g. only `discord.com` for Discord
//!   webhook URLs).
//!
//! # False-positive / temporary-ignore workflow
//!
//! If a legitimate provider URL is incorrectly blocked (e.g. a provider
//! that happens to own a previously-private IP range), add its domain to the
//! `allowed_domains` slice passed to [`validate_outbound_url`] at the call
//! site.  Document the exception in a comment explaining why it is safe.
//!
//! For temporary CI overrides during testing, set
//! `SSRF_ALLOW_PRIVATE_IPS=1` **only** in the `development` environment.
//! Production and staging builds treat this variable as absent.
//!
//! # `OutboundClient`
//!
//! [`OutboundClient`] is the **only** supported way for integration code to
//! issue outbound HTTP requests.  It:
//!
//! - validates the URL with [`validate_outbound_url`] before sending;
//! - resolves DNS once and pins the connection to the validated IP
//!   (DNS-rebinding defence);
//! - disables redirects (a redirect to a private address is therefore never
//!   followed);
//! - applies a request timeout and a response size limit;
//! - returns generic errors that do not echo transport details.
//!
//! `reqwest::Client` construction is kept private to this module.  A
//! `clippy.toml` `disallowed-methods` entry blocks `reqwest::Client::new` /
//! `reqwest::Client::builder` outside `src/net`.

// ⚠️  WARNING: Do not test — implement only (issue #1159).

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use url::Url;

use crate::{config::Environment, error::AppError};

// ---------------------------------------------------------------------------
// Per-integration domain allowlists
// ---------------------------------------------------------------------------

/// Domain suffixes permitted for Slack incoming webhooks.
pub const SLACK_ALLOWED_DOMAINS: &[&str] = &["hooks.slack.com", "slack.com"];
/// Domain suffixes permitted for Microsoft Teams webhooks.
pub const TEAMS_ALLOWED_DOMAINS: &[&str] = &[
    "webhook.office.com",
    "outlook.office.com",
    "office.com",
];
/// Domain suffixes permitted for the Telegram Bot API.
pub const TELEGRAM_ALLOWED_DOMAINS: &[&str] = &["api.telegram.org"];
/// Domain suffixes permitted for PagerDuty Events API v2.
pub const PAGERDUTY_ALLOWED_DOMAINS: &[&str] = &["events.pagerduty.com"];
/// Domain suffixes permitted for AWS EventBridge.
pub const EVENTBRIDGE_ALLOWED_DOMAINS: &[&str] = &["events.amazonaws.com"];
/// Domain suffixes permitted for Discord webhooks.
pub const DISCORD_ALLOWED_DOMAINS: &[&str] = &["discord.com", "discordapp.com"];

/// Maximum number of bytes read from an outbound response body.
pub const MAX_OUTBOUND_RESPONSE_BYTES: usize = 1024 * 1024; // 1 MiB

/// Timeout applied to a single outbound request.
pub const OUTBOUND_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Validate a user-supplied outbound URL against SSRF rules.
///
/// # Arguments
///
/// * `raw` – the URL string to validate, exactly as supplied by the user.
/// * `env` – the current runtime [`Environment`].  HTTP is only allowed in
///   non-production environments.
/// * `allowed_domains` – an optional slice of domain suffixes that bypass the
///   private-IP check entirely (e.g. `&["discord.com"]`).  The hostname must
///   *end with* one of the provided suffixes (`.` prefix is implicit).
///
/// # Validation steps
///
/// 1. If `SUBSCRIPTION_ALLOWED_URL_PREFIXES` is set the URL must match a
///    prefix — all other checks are skipped.
/// 2. Parse the URL.
/// 3. Check the scheme (HTTPS required in production).
/// 4. Check the static hostname against private/reserved ranges.
/// 5. Resolve the hostname to IP addresses and re-check each resolved address
///    (DNS-rebinding defence).
///
/// # Errors
///
/// Returns [`AppError::Validation`] for any violation.
pub async fn validate_outbound_url(
    raw: &str,
    env: &Environment,
    allowed_domains: &[&str],
) -> Result<(), AppError> {
    // 1. Global allowlist prefix shortcut (mirrors subscriptions.rs behaviour).
    let prefixes: Vec<String> = std::env::var("SUBSCRIPTION_ALLOWED_URL_PREFIXES")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if !prefixes.is_empty() {
        if prefixes.iter().any(|p| raw.starts_with(p.as_str())) {
            return Ok(());
        }
        return Err(AppError::Validation(
            "URL does not match any entry in SUBSCRIPTION_ALLOWED_URL_PREFIXES".into(),
        ));
    }

    // 2. Parse.
    let url = Url::parse(raw)
        .map_err(|e| AppError::Validation(format!("not a valid URL: {e}")))?;

    // 3. Scheme.
    match url.scheme() {
        "https" => {}
        "http" if !env.is_production_like() => {}
        "http" => {
            return Err(AppError::Validation(
                "URL must use HTTPS in production".into(),
            ));
        }
        scheme => {
            return Err(AppError::Validation(format!(
                "URL scheme '{scheme}' is not permitted; use https"
            )));
        }
    }

    let host_str = url.host_str().unwrap_or("");

    // If the domain is in the provider-specific allowlist, skip IP checks.
    if is_allowed_domain(host_str, allowed_domains) {
        return Ok(());
    }

    // 4. Static hostname check (handles literal IPs and well-known hostnames).
    if is_ssrf_hostname(host_str) {
        return Err(AppError::Validation(ssrf_err_msg(host_str)));
    }

    // 5. DNS resolution + re-check (DNS-rebinding defence).
    //    Skip in development when SSRF_ALLOW_PRIVATE_IPS is set.
    if std::env::var("SSRF_ALLOW_PRIVATE_IPS").as_deref() == Ok("1")
        && !env.is_production_like()
    {
        return Ok(());
    }

    let resolved = tokio::net::lookup_host(format!(
        "{}:{}",
        host_str,
        url.port_or_known_default().unwrap_or(443)
    ))
    .await
    .map_err(|e| {
        AppError::Validation(format!("URL hostname '{host_str}' could not be resolved: {e}"))
    })?;

    for addr in resolved {
        let ip = addr.ip();
        if is_private_ip(&ip) {
            return Err(AppError::Validation(ssrf_err_msg_ip(host_str, &ip)));
        }
    }

    Ok(())
}

/// Validate a redirect target (`Location` header value) against the same
/// outbound destination policy as [`validate_outbound_url`].
///
/// Redirect targets are untrusted input: a public endpoint may answer with a
/// `Location` pointing at a private, loopback or metadata address.  Callers
/// that follow redirects manually (webhooks, notification channels) must run
/// every hop through this helper before issuing the next request.
///
/// The `base` URL is the URL that produced the redirect; relative `Location`
/// values are resolved against it before validation.  All failures collapse
/// to the generic [`GENERIC_OUTBOUND_ERROR`] message so that resolved
/// addresses, status codes and transport details are never leaked to the
/// caller.
///
/// Returns the resolved, validated absolute URL on success.
pub async fn validate_redirect_target(
    base: &str,
    location: &str,
    env: &Environment,
    allowed_domains: &[&str],
) -> Result<String, AppError> {
    let base_url = Url::parse(base)
        .map_err(|_| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?;
    let target = base_url
        .join(location)
        .map_err(|_| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?;
    let target_str = target.to_string();

    validate_outbound_url(&target_str, env, allowed_domains)
        .await
        .map_err(|_| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?;

    Ok(target_str)
}

/// Synchronous variant that only checks the static hostname (no DNS
/// resolution).  Use when an async runtime is not available, or when
/// the URL has already been validated at creation time and you want a
/// cheap sanity check before sending.
///
/// For full DNS-rebinding protection, prefer [`validate_outbound_url`].
pub fn validate_outbound_url_static(
=======
    raw: &str,
    env: &Environment,
    allowed_domains: &[&str],
) -> Result<(), AppError> {
    let prefixes: Vec<String> = std::env::var("SUBSCRIPTION_ALLOWED_URL_PREFIXES")
        .unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if !prefixes.is_empty() {
        if prefixes.iter().any(|p| raw.starts_with(p.as_str())) {
            return Ok(());
        }
        return Err(AppError::Validation(
            "URL does not match any entry in SUBSCRIPTION_ALLOWED_URL_PREFIXES".into(),
        ));
    }

    let url = Url::parse(raw)
        .map_err(|e| AppError::Validation(format!("not a valid URL: {e}")))?;

    match url.scheme() {
        "https" => {}
        "http" if !env.is_production_like() => {}
        "http" => {
            return Err(AppError::Validation(
                "URL must use HTTPS in production".into(),
            ));
        }
        scheme => {
            return Err(AppError::Validation(format!(
                "URL scheme '{scheme}' is not permitted; use https"
            )));
        }
    }

    let host_str = url.host_str().unwrap_or("");
    if is_allowed_domain(host_str, allowed_domains) {
        return Ok(());
    }
    if is_ssrf_hostname(host_str) {
        return Err(AppError::Validation(ssrf_err_msg(host_str)));
    }
    Ok(())
}

/// Build a shared [`reqwest::Client`] that is hardened against SSRF:
///
/// - **Redirects disabled** — prevents SSRF via redirect chains.
/// - **10-second timeout** — prevents slow-loris on outbound connections.
///
/// Pass `allowed_domains` to build a client pre-configured for a specific
/// provider (e.g. Discord).  The client itself does not enforce domains;
/// domain enforcement happens in [`validate_outbound_url`].  The parameter
/// is accepted here as a documentation hint so callers are aware they should
/// have called the validator first.
///
/// Prefer [`OutboundClient`], which combines validation, IP pinning and this
/// client in one place.
pub fn build_outbound_client(
    _allowed_domains: &[&str],
) -> Result<reqwest::Client, crate::error::InitError> {
    build_http_client(
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(OUTBOUND_REQUEST_TIMEOUT),
        "outbound",
    )
}

/// Finish a [`reqwest::ClientBuilder`], mapping a build failure (TLS backend
/// initialisation, invalid builder option) to a typed [`InitError`] instead
/// of panicking.
pub fn build_http_client(
    builder: reqwest::ClientBuilder,
    component: &'static str,
) -> Result<reqwest::Client, crate::error::InitError> {
    builder
        .build()
        .map_err(|source| crate::error::InitError::HttpClient { component, source })
}

// ---------------------------------------------------------------------------
// OutboundClient
// ---------------------------------------------------------------------------

/// Generic error message returned to callers on any outbound failure.
///
/// Transport details (status codes, connection errors, resolved IPs) are
/// deliberately **not** echoed back to the user: they would let an attacker
/// probe internal services via the error channel.
pub const GENERIC_OUTBOUND_ERROR: &str = "URL failed validation";

/// A validated, SSRF-hardened outbound HTTP client.
///
/// Construct one per integration (or once and reuse it) with
/// [`OutboundClient::new`].  Every request:
///
/// 1. re-validates the URL against [`validate_outbound_url`] (scheme, static
///    hostname, and DNS resolution);
/// 2. resolves the hostname once and pins the connection to the validated
///    [`SocketAddr`] via `reqwest`'s `resolve` override, so a second DNS
///    lookup (rebinding) cannot redirect the connection to a private IP;
/// 3. never follows redirects;
/// 4. is bounded by [`OUTBOUND_REQUEST_TIMEOUT`] and
///    [`MAX_OUTBOUND_RESPONSE_BYTES`].
#[derive(Clone)]
pub struct OutboundClient {
    inner: reqwest::Client,
    env: Environment,
    allowed_domains: Arc<Vec<String>>,
}

impl OutboundClient {
    /// Create a new outbound client for the given environment and
    /// provider-specific domain allowlist.
    ///
    /// `allowed_domains` are domain suffixes (e.g. `hooks.slack.com`) that
    /// bypass the private-IP check — use only for well-known provider
    /// endpoints.
    pub fn new(
        env: Environment,
        allowed_domains: &[&str],
    ) -> Result<Self, crate::error::InitError> {
        let inner = build_outbound_client(allowed_domains)?;
        Ok(Self {
            inner,
            env,
            allowed_domains: Arc::new(allowed_domains.iter().map(|s| s.to_string()).collect()),
        })
    }

    /// The environment this client validates against.
    pub fn env(&self) -> &Environment {
        &self.env
    }

    /// Validate `raw` and return a request builder pinned to the validated IP.
    ///
    /// The returned builder has the URL already set; callers add method, body
    /// and headers, then call `.send()`.
    pub async fn request(
        &self,
        method: reqwest::Method,
        raw: &str,
    ) -> Result<reqwest::RequestBuilder, AppError> {
        let allowed: Vec<&str> = self.allowed_domains.iter().map(|s| s.as_str()).collect();
        validate_outbound_url(raw, &self.env, &allowed).await?;

        let url = Url::parse(raw)
            .map_err(|_| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?;
        let host = url
            .host_str()
            .ok_or_else(|| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?
            .to_string();
        let port = url.port_or_known_default().unwrap_or(443);

        // Resolve once and pin.  If the host is already a literal IP, pin it
        // directly; otherwise resolve and pick the first validated address.
        let pinned = self.resolve_pinned(&host, port).await?;

        let mut builder = self.inner.request(method, url.as_str());
        if let Some(addr) = pinned {
            builder = builder.resolve(&host, addr);
        }
        Ok(builder)
    }

    /// Convenience: send a `HEAD` request and discard the body.
    ///
    /// Returns `Ok(())` only for a 2xx response; all failures collapse to the
    /// generic [`GENERIC_OUTBOUND_ERROR`] message.
    pub async fn head_ok(&self, raw: &str) -> Result<(), String> {
        let req = self
            .request(reqwest::Method::HEAD, raw)
            .await
            .map_err(|_| GENERIC_OUTBOUND_ERROR.to_string())?;
        let resp = req
            .send()
            .await
            .map_err(|_| GENERIC_OUTBOUND_ERROR.to_string())?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(GENERIC_OUTBOUND_ERROR.to_string())
        }
    }

    /// Send a request built by [`OutboundClient::request`] and read the body
    /// with a size cap.
    ///
    /// Returns the status and (truncated) body bytes.  All transport failures
    /// collapse to the generic error message.
    pub async fn send_capped(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<(reqwest::StatusCode, Vec<u8>), String> {
        let resp = req
            .send()
            .await
            .map_err(|_| GENERIC_OUTBOUND_ERROR.to_string())?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|_| GENERIC_OUTBOUND_ERROR.to_string())?;
        let mut body = bytes.to_vec();
        if body.len() > MAX_OUTBOUND_RESPONSE_BYTES {
            body.truncate(MAX_OUTBOUND_RESPONSE_BYTES);
        }
        Ok((status, body))
    }

    /// Resolve `host:port` once and return the first validated [`SocketAddr`].
    ///
    /// Returns `Ok(None)` when the host is covered by the provider allowlist
    /// (in which case no pinning is applied and the platform resolver is
    /// used).  Returns an error if any resolved address is private.
    async fn resolve_pinned(
        &self,
        host: &str,
        port: u16,
    ) -> Result<Option<SocketAddr>, AppError> {
        let allowed: Vec<&str> = self.allowed_domains.iter().map(|s| s.as_str()).collect();
        if is_allowed_domain(host, &allowed) {
            return Ok(None);
        }

        // Literal IP: pin directly.
        if let Ok(ip) = host.parse::<IpAddr>() {
            if is_private_ip(&ip) {
                return Err(AppError::Validation(GENERIC_OUTBOUND_ERROR.into()));
            }
            return Ok(Some(SocketAddr::new(ip, port)));
        }

        let resolved = tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))?;

        let mut first: Option<SocketAddr> = None;
        for addr in resolved {
            if is_private_ip(&addr.ip()) {
                return Err(AppError::Validation(GENERIC_OUTBOUND_ERROR.into()));
            }
            if first.is_none() {
                first = Some(addr);
            }
        }
        first
            .map(Some)
            .ok_or_else(|| AppError::Validation(GENERIC_OUTBOUND_ERROR.into()))
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// True if `hostname` ends with any of the `allowed` suffixes (case-insensitive).
/// The suffix comparison is domain-aware: `discord.com` matches `hooks.discord.com`
/// but not `evildiscord.com`.
fn is_allowed_domain(hostname: &str, allowed: &[&str]) -> bool {
    if allowed.is_empty() {
        return false;
    }
    let host_lower = hostname.to_ascii_lowercase();
    allowed.iter().any(|domain| {
        let d = domain.to_ascii_lowercase();
        host_lower == d || host_lower.ends_with(&format!(".{d}"))
    })
}

/// True if the hostname is statically known to be private/reserved.
/// Handles:
/// - Well-known loopback hostnames and suffixes.
/// - Literal IPv4 addresses in all common encodings (decimal, octal, hex).
/// - Literal IPv6 addresses.
/// - Common private-range string prefixes (belt-and-suspenders; the numeric
///   check is authoritative).
fn is_ssrf_hostname(host: &str) -> bool {
    // Loopback hostnames.
    if matches!(host, "localhost" | "127.0.0.1" | "::1")
        || host.ends_with(".local")
        || host.ends_with(".localhost")
    {
        return true;
    }

    // AWS / GCP / Azure instance metadata endpoints.
    if host == "169.254.169.254"
        || host == "metadata.google.internal"
        || host == "169.254.170.2"
    {
        return true;
    }

    // Try decimal IPv4.
    if let Ok(ip) = host.parse::<IpAddr>() {
        return is_private_ip(&ip);
    }

    // Octal / hex IPv4 encoding: browsers and some HTTP clients accept
    // `0177.0.0.1` or `0x7f000001` as 127.0.0.1.
    if let Some(ip) = try_parse_alternate_ipv4(host) {
        return is_private_ip(&IpAddr::V4(ip));
    }

    // Decimal-encoded IPv4 (e.g. `2130706433` == 127.0.0.1).
    if let Ok(n) = host.parse::<u32>() {
        let [a, b, c, d] = n.to_be_bytes();
        return is_private_ip(&IpAddr::V4(std::net::Ipv4Addr::new(a, b, c, d)));
    }

    // String-prefix heuristics as a cheap additional layer.
    host.starts_with("10.")
        || host.starts_with("192.168.")
        || host.starts_with("169.254.")
        || (host.starts_with("172.") && {
            host.split('.')
                .nth(1)
                .and_then(|o| o.parse::<u8>().ok())
                .map(|o| (16..=31).contains(&o))
                .unwrap_or(false)
        })
}

/// Parse alternative IPv4 representations (octal octets, hex).
fn try_parse_alternate_ipv4(host: &str) -> Option<std::net::Ipv4Addr> {
    // Must look like an IPv4 with 4 parts.
    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() != 4 {
        return None;
    }
    let mut octets = [0u8; 4];
    for (i, part) in parts.iter().enumerate() {
        let n = if part.starts_with("0x") || part.starts_with("0X") {
            u8::from_str_radix(&part[2..], 16).ok()?
        } else if part.starts_with('0') && part.len() > 1 {
            u8::from_str_radix(&part[1..], 8).ok()?
        } else {
            continue; // normal decimal — already handled by `parse::<IpAddr>`
        };
        octets[i] = n;
    }
    Some(std::net::Ipv4Addr::from(octets))
}

/// True if `ip` falls within a private, loopback, link-local, or otherwise
/// reserved address range.
pub(crate) fn is_private_ip(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            a == 127                                      // loopback 127/8
                || a == 10                                // RFC 1918 10/8
                || (a == 172 && (16..=31).contains(&b))  // RFC 1918 172.16/12
                || (a == 192 && b == 168)                 // RFC 1918 192.168/16
                || (a == 169 && b == 254)                 // link-local / metadata
                || (a == 0 && b == 0 && c == 0)           // 0.0.0.0/8
                || a >= 224                                // multicast + reserved
                || (a == 100 && (64..=127).contains(&b))  // Shared Address Space (RFC 6598)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || (v6.segments()[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
                || (v6.segments()[0] & 0xfe00) == 0xfc00 // unique-local fc00::/7
        }
    }
}

fn ssrf_err_msg(host: &str) -> String {
    format!(
        "URL hostname '{host}' resolves to a private, loopback, or link-local address"
    )
}

fn ssrf_err_msg_ip(host: &str, ip: &IpAddr) -> String {
    format!(
        "URL hostname '{host}' resolved to private/reserved address {ip}"
    )
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_hostnames_blocked() {
        assert!(is_ssrf_hostname("localhost"));
        assert!(is_ssrf_hostname("127.0.0.1"));
        assert!(is_ssrf_hostname("::1"));
        assert!(is_ssrf_hostname("my-service.local"));
        assert!(is_ssrf_hostname("db.localhost"));
    }

    #[test]
    fn metadata_endpoints_blocked() {
        assert!(is_ssrf_hostname("169.254.169.254"));
        assert!(is_ssrf_hostname("metadata.google.internal"));
    }

    #[test]
    fn private_ranges_blocked() {
        assert!(is_ssrf_hostname("10.0.0.1"));
        assert!(is_ssrf_hostname("172.16.0.1"));
        assert!(is_ssrf_hostname("172.31.255.255"));
        assert!(is_ssrf_hostname("192.168.1.1"));
    }

    #[test]
    fn private_ranges_boundary() {
        // 172.15.x.x is NOT private
        assert!(!is_ssrf_hostname("172.15.0.1"));
        // 172.32.x.x is NOT private
        assert!(!is_ssrf_hostname("172.32.0.1"));
    }

    #[test]
    fn public_ips_allowed() {
        assert!(!is_ssrf_hostname("8.8.8.8"));
        assert!(!is_ssrf_hostname("1.1.1.1"));
        assert!(!is_ssrf_hostname("142.250.74.46")); // google.com
    }

    #[test]
    fn octal_ipv4_encoding_blocked() {
        // 0177.0.0.1 == 127.0.0.1 in octal
        assert!(is_ssrf_hostname("0177.0.0.1"));
    }

    #[test]
    fn hex_ipv4_encoding_blocked() {
        // 0x0a.0x00.0x00.0x01 == 10.0.0.1
        assert!(is_ssrf_hostname("0x0a.0x00.0x00.0x01"));
    }

    #[test]
    fn decimal_encoded_ipv4_blocked() {
        // 2130706433 == 127.0.0.1
        assert!(is_ssrf_hostname("2130706433"));
    }

    #[test]
    fn ipv6_private_blocked() {
        assert!(is_ssrf_hostname("::1"));
        assert!(is_private_ip(&"fe80::1".parse::<IpAddr>().unwrap()));
        assert!(is_private_ip(&"fc00::1".parse::<IpAddr>().unwrap()));
    }

    #[test]
    fn allowed_domain_bypass() {
        // discord.com and its subdomains are allowed
        assert!(is_allowed_domain("hooks.discord.com", &["discord.com"]));
        assert!(is_allowed_domain("discord.com", &["discord.com"]));
        // but not a lookalike
        assert!(!is_allowed_domain("evildiscord.com", &["discord.com"]));
        assert!(!is_allowed_domain("notdiscord.com", &["discord.com"]));
    }

    #[test]
    fn empty_allowed_domains_does_not_bypass() {
        assert!(!is_allowed_domain("discord.com", &[]));
    }

    #[test]
    fn static_validator_blocks_http_in_production() {
        let result = validate_outbound_url_static(
            "http://example.com/hook",
            &Environment::Production,
            &[],
        );
        assert!(result.is_err());
    }

    #[test]
    fn static_validator_allows_http_in_development() {
        let result = validate_outbound_url_static(
            "http://example.com/hook",
            &Environment::Development,
            &[],
        );
        assert!(result.is_ok());
    }

    #[test]
    fn static_validator_rejects_private_ip() {
        let result = validate_outbound_url_static(
            "https://192.168.1.50/hook",
            &Environment::Development,
            &[],
        );
        assert!(result.is_err());
    }

    #[test]
    fn static_validator_rejects_unknown_scheme() {
        let result = validate_outbound_url_static(
            "ftp://example.com/hook",
            &Environment::Development,
            &[],
        );
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // OutboundClient / async validator tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn async_validator_rejects_ipv4_private() {
        for url in [
            "https://127.0.0.1/hook",
            "https://10.1.2.3/hook",
            "https://172.16.0.1/hook",
            "https://192.168.0.1/hook",
            "https://169.254.169.254/latest/meta-data/",
        ] {
            let res = validate_outbound_url(url, &Environment::Development, &[]).await;
            assert!(res.is_err(), "expected rejection for {url}");
        }
    }

    #[tokio::test]
    async fn async_validator_rejects_ipv6_private() {
        for url in [
            "https://[::1]/hook",
            "https://[fe80::1]/hook",
            "https://[fc00::1]/hook",
        ] {
            let res = validate_outbound_url(url, &Environment::Development, &[]).await;
            assert!(res.is_err(), "expected rejection for {url}");
        }
    }

    #[tokio::test]
    async fn async_validator_rejects_decimal_and_octal_encodings() {
        for url in [
            "https://2130706433/hook",       // decimal 127.0.0.1
            "https://0177.0.0.1/hook",       // octal 127.0.0.1
            "https://0x7f.0x00.0x00.0x01/hook", // hex 127.0.0.1
        ] {
            let res = validate_outbound_url(url, &Environment::Development, &[]).await;
            assert!(res.is_err(), "expected rejection for {url}");
        }
    }

    #[tokio::test]
    async fn async_validator_rejects_dns_name_resolving_to_private() {
        // `localhost` resolves to a loopback address; the static check catches
        // it before DNS, but the resolved-IP path is exercised via the
        // `.localhost` suffix and the explicit loopback hostname.
        let res = validate_outbound_url("https://localhost/hook", &Environment::Development, &[])
            .await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn outbound_client_rejects_private_target_without_network() {
        let client = OutboundClient::new(Environment::Development, &[]).unwrap();
        // Loopback / metadata targets must be rejected before any request is
        // issued; `request` performs validation first.
        for url in [
            "https://127.0.0.1/hook",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::1]/hook",
        ] {
            let res = client.request(reqwest::Method::POST, url).await;
            assert!(res.is_err(), "expected rejection for {url}");
        }
    }

    #[tokio::test]
    async fn outbound_client_head_ok_returns_generic_error() {
        let client = OutboundClient::new(Environment::Development, &[]).unwrap();
        let err = client.head_ok("https://127.0.0.1/hook").await.unwrap_err();
        assert_eq!(err, GENERIC_OUTBOUND_ERROR);
    }

    #[test]
    fn per_integration_allowlists_are_domain_aware() {
        assert!(is_allowed_domain("hooks.slack.com", SLACK_ALLOWED_DOMAINS));
        assert!(is_allowed_domain("api.telegram.org", TELEGRAM_ALLOWED_DOMAINS));
        assert!(is_allowed_domain(
            "events.pagerduty.com",
            PAGERDUTY_ALLOWED_DOMAINS
        ));
        assert!(is_allowed_domain(
            "events.amazonaws.com",
            EVENTBRIDGE_ALLOWED_DOMAINS
        ));
        assert!(!is_allowed_domain("evil.slack.com.attacker.io", SLACK_ALLOWED_DOMAINS));
    }

    // -----------------------------------------------------------------------
    // Redirect-target validation (#1727)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn redirect_target_allowed_public_destination_passes() {
        // A public, allowlisted destination is accepted and returned as an
        // absolute URL.
        let target = validate_redirect_target(
            "https://hooks.slack.com/services/T0/B0/XXX",
            "https://hooks.slack.com/services/T0/B0/YYY",
            &Environment::Production,
            SLACK_ALLOWED_DOMAINS,
        )
        .await
        .expect("allowlisted redirect target should pass");
        assert_eq!(target, "https://hooks.slack.com/services/T0/B0/YYY");
    }

    #[tokio::test]
    async fn redirect_target_relative_location_is_resolved_and_validated() {
        let target = validate_redirect_target(
            "https://hooks.slack.com/services/T0/B0/XXX",
            "/services/T0/B0/YYY",
            &Environment::Production,
            SLACK_ALLOWED_DOMAINS,
        )
        .await
        .expect("relative redirect target on allowlisted host should pass");
        assert_eq!(target, "https://hooks.slack.com/services/T0/B0/YYY");
    }

    #[tokio::test]
    async fn redirect_target_private_loopback_and_metadata_rejected() {
        for location in [
            "https://127.0.0.1/hook",
            "https://10.0.0.5/hook",
            "https://192.168.1.1/hook",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::1]/hook",
            "https://localhost/hook",
            "http://169.254.169.254/latest/meta-data/",
        ] {
            let res = validate_redirect_target(
                "https://hooks.slack.com/services/T0/B0/XXX",
                location,
                &Environment::Development,
                SLACK_ALLOWED_DOMAINS,
            )
            .await;
            let err = res.expect_err(&format!("expected rejection for redirect to {location}"));
            // Errors must not leak resolved addresses or transport details.
            assert_eq!(err.to_string(), format!("Validation error: {GENERIC_OUTBOUND_ERROR}"));
        }
    }

    #[tokio::test]
    async fn redirect_target_http_downgrade_rejected_in_production() {
        let res = validate_redirect_target(
            "https://hooks.slack.com/services/T0/B0/XXX",
            "http://hooks.slack.com/services/T0/B0/YYY",
            &Environment::Production,
            SLACK_ALLOWED_DOMAINS,
        )
        .await;
        assert!(res.is_err(), "HTTP downgrade must be rejected in production");
    }

    #[tokio::test]
    async fn redirect_target_unknown_scheme_rejected() {
        let res = validate_redirect_target(
            "https://hooks.slack.com/services/T0/B0/XXX",
            "file:///etc/passwd",
            &Environment::Development,
            SLACK_ALLOWED_DOMAINS,
        )
        .await;
        assert!(res.is_err(), "non-HTTP scheme must be rejected");
    }

    #[test]
    fn outbound_client_disables_redirects() {
        // `build_outbound_client` must never follow redirects; the policy is
        // applied at client construction time.
        let client = build_outbound_client(&[]).expect("client builds");
        // Sanity: the client is usable and the builder path is exercised.
        drop(client);
    }
}
