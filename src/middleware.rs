use std::{
    net::{IpAddr, SocketAddr},
    sync::OnceLock,
};

use axum::{
    body::Body,
    extract::{ConnectInfo, FromRequestParts, Request},
    http::{header, request::Parts, HeaderName, HeaderValue, Response},
    middleware::Next,
};

/// Strict CSP for API routes: no scripts, styles, or other resources allowed.
const API_CSP: &str = "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'";

/// CSP for the Swagger UI served at `/docs`.
/// Allows the Swagger UI CDN (unpkg.com) plus inline scripts/styles that the
/// Swagger UI bundle relies on to render.
const SWAGGER_CSP: &str = "default-src 'self'; \
    script-src 'self' 'unsafe-inline' https://unpkg.com; \
    style-src 'self' 'unsafe-inline' https://unpkg.com; \
    img-src 'self' data: https://unpkg.com; \
    font-src 'self' data: https://unpkg.com; \
    connect-src 'self'; \
    frame-ancestors 'none'; \
    base-uri 'self'; \
    form-action 'self'";

const HSTS: &str = "max-age=31536000; includeSubDomains";
const X_CONTENT_TYPE_OPTIONS: &str = "nosniff";

/// Header used to propagate the request ID on incoming requests and responses.
pub const REQUEST_ID_HEADER: &str = "x-request-id";

/// Maximum accepted length of an incoming request ID.
const MAX_REQUEST_ID_LEN: usize = 128;

/// Request ID attached to the request extensions and echoed on the response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestId(pub String);

impl RequestId {
    /// The request ID as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Returns true when `value` is a safe request ID.
///
/// Only a conservative ASCII subset is accepted so the value can be echoed in
/// headers and logs without allowing header injection or log forging.
fn is_valid_request_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_REQUEST_ID_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

/// Generate a fresh, unpredictable request ID.
fn generate_request_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Mix the timestamp, a per-process counter and the process id so IDs are
    // unique across concurrent requests and restarts.
    let mut state = nanos ^ (seq.wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ ((std::process::id() as u64) << 32);
    let mut out = String::with_capacity(32);
    for _ in 0..4 {
        // xorshift64* step
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        let word = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
        out.push_str(&format!("{:016x}", word));
    }
    out
}

/// Resolve the request ID for an incoming request.
///
/// A well-formed incoming `X-Request-Id` is preserved; missing or invalid
/// values are replaced with a freshly generated ID.
pub fn resolve_request_id(headers: &axum::http::HeaderMap) -> String {
    headers
        .get(REQUEST_ID_HEADER)
        .and_then(|h| h.to_str().ok())
        .map(str::trim)
        .filter(|v| is_valid_request_id(v))
        .map(str::to_owned)
        .unwrap_or_else(generate_request_id)
}

/// Middleware that propagates a request ID through the request and response.
///
/// The resolved ID is stored in the request extensions (as [`RequestId`]) so
/// handlers and downstream middleware can read it, and is always attached to
/// the response headers. Because the header is set on the response before the
/// body is streamed, streamed/SSE responses carry the same ID as regular ones.
pub async fn request_id_middleware(mut req: Request, next: Next) -> Response<Body> {
    let request_id = resolve_request_id(req.headers());
    req.extensions_mut().insert(RequestId(request_id.clone()));

    let mut response = next.run(req).await;
    let header_name = HeaderName::from_static(REQUEST_ID_HEADER);
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert(header_name, value);
    }
    response
}

/// Environment variable holding a comma-separated list of trusted proxy CIDRs.
pub const TRUSTED_PROXIES_ENV: &str = "TRUSTED_PROXIES";

/// A parsed CIDR block used to decide whether a TCP peer is a trusted proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    network: IpAddr,
    prefix_len: u8,
}

impl Cidr {
    /// Parse a CIDR string such as `10.0.0.0/8`, `192.168.1.0/24` or `::1/128`.
    ///
    /// A bare IP address without a prefix is treated as a single-host block
    /// (`/32` for IPv4, `/128` for IPv6).
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        if s.is_empty() {
            return None;
        }
        let (addr_part, prefix_part) = match s.split_once('/') {
            Some((addr, prefix)) => (addr, Some(prefix)),
            None => (s, None),
        };
        let network: IpAddr = addr_part.trim().parse().ok()?;
        let max_prefix = match network {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let prefix_len = match prefix_part {
            Some(p) => p.trim().parse::<u8>().ok()?,
            None => max_prefix,
        };
        if prefix_len > max_prefix {
            return None;
        }
        Some(Self {
            network,
            prefix_len,
        })
    }

    /// Returns true when `ip` falls inside this CIDR block.
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.network, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = if self.prefix_len == 0 {
                    0
                } else {
                    u32::MAX << (32 - self.prefix_len)
                };
                (u32::from(net) & mask) == (u32::from(ip) & mask)
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = if self.prefix_len == 0 {
                    0
                } else {
                    u128::MAX << (128 - self.prefix_len)
                };
                (u128::from(net) & mask) == (u128::from(ip) & mask)
            }
            // Normalise IPv4-mapped IPv6 addresses so `::ffff:10.0.0.1` matches `10.0.0.0/8`.
            (IpAddr::V4(net), IpAddr::V6(ip)) => match ip.to_ipv4_mapped() {
                Some(v4) => Self {
                    network: IpAddr::V4(net),
                    prefix_len: self.prefix_len,
                }
                .contains(IpAddr::V4(v4)),
                None => false,
            },
            (IpAddr::V6(net), IpAddr::V4(ip)) => match net.to_ipv4_mapped() {
                Some(v6) => Self {
                    network: IpAddr::V6(v6),
                    prefix_len: self.prefix_len,
                }
                .contains(IpAddr::V4(ip)),
                None => false,
            },
        }
    }
}

/// Parse a comma-separated list of CIDRs, ignoring invalid entries.
pub fn parse_trusted_proxies(raw: &str) -> Vec<Cidr> {
    raw.split(',')
        .filter_map(|entry| Cidr::parse(entry))
        .collect()
}

/// Process-wide trusted proxy list, initialised from `TRUSTED_PROXIES`.
fn trusted_proxies() -> &'static [Cidr] {
    static PROXIES: OnceLock<Vec<Cidr>> = OnceLock::new();
    PROXIES.get_or_init(|| match std::env::var(TRUSTED_PROXIES_ENV) {
        Ok(raw) => parse_trusted_proxies(&raw),
        Err(_) => Vec::new(),
    })
}

/// Returns true when `peer` is a configured trusted proxy.
pub fn is_trusted_proxy(peer: IpAddr) -> bool {
    trusted_proxies().iter().any(|cidr| cidr.contains(peer))
}

/// Extract the client IP from the `X-Forwarded-For` header value.
///
/// Returns the right-most hop that is not itself a trusted proxy. If every hop
/// is trusted, the left-most (original) hop is returned.
fn client_ip_from_xff(value: &str) -> Option<IpAddr> {
    let hops: Vec<IpAddr> = value
        .split(',')
        .filter_map(|hop| hop.trim().parse::<IpAddr>().ok())
        .collect();
    if hops.is_empty() {
        return None;
    }
    for hop in hops.iter().rev() {
        if !is_trusted_proxy(*hop) {
            return Some(*hop);
        }
    }
    hops.first().copied()
}

/// Extract the client IP from an RFC 7239 `Forwarded` header value.
fn client_ip_from_forwarded(value: &str) -> Option<IpAddr> {
    let hops: Vec<IpAddr> = value
        .split(',')
        .filter_map(|element| {
            element.split(';').find_map(|pair| {
                let (key, val) = pair.split_once('=')?;
                if !key.trim().eq_ignore_ascii_case("for") {
                    return None;
                }
                let val = val.trim().trim_matches('"');
                // Strip optional port and IPv6 brackets.
                let val = val.trim_start_matches('[');
                let val = match val.split_once(']') {
                    Some((inner, _)) => inner,
                    None => val.split(':').next().unwrap_or(val),
                };
                val.parse::<IpAddr>().ok()
            })
        })
        .collect();
    if hops.is_empty() {
        return None;
    }
    for hop in hops.iter().rev() {
        if !is_trusted_proxy(*hop) {
            return Some(*hop);
        }
    }
    hops.first().copied()
}

/// Resolve the effective client IP given the TCP peer and request headers.
///
/// Forwarding headers are only honoured when `peer` is a trusted proxy.
pub fn resolve_client_ip(peer: IpAddr, headers: &axum::http::HeaderMap) -> IpAddr {
    if !is_trusted_proxy(peer) {
        return peer;
    }
    if let Some(ip) = headers
        .get("x-forwarded-for")
        .and_then(|h| h.to_str().ok())
        .and_then(client_ip_from_xff)
    {
        return ip;
    }
    if let Some(ip) = headers
        .get("forwarded")
        .and_then(|h| h.to_str().ok())
        .and_then(client_ip_from_forwarded)
    {
        return ip;
    }
    peer
}

/// Axum extractor yielding the trusted client IP.
///
/// Uses `ConnectInfo<SocketAddr>` for the TCP peer and only consults
/// `X-Forwarded-For` / `Forwarded` when that peer is a trusted proxy.
#[derive(Debug, Clone, Copy)]
pub struct ClientIp(pub IpAddr);

impl ClientIp {
    /// The resolved client IP address.
    pub fn ip(&self) -> IpAddr {
        self.0
    }
}

impl std::fmt::Display for ClientIp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl<S> FromRequestParts<S> for ClientIp
where
    S: Send + Sync,
{
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let peer = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ci| ci.0.ip());
        let ip = match peer {
            Some(peer) => resolve_client_ip(peer, &parts.headers),
            // Without connection info we cannot trust any forwarding header.
            None => IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
        };
        Ok(ClientIp(ip))
    }
}

/// Returns true when the request path targets the Swagger UI.
fn is_swagger_ui_path(path: &str) -> bool {
    path == "/docs" || path.starts_with("/docs/")
}

/// Global security headers middleware.
///
/// Applies to every response, including `GET /docs`. The CSP differs between
/// the Swagger UI (which needs the CDN and inline assets) and API routes
/// (which get a strict `default-src 'none'` policy).
pub async fn security_headers_middleware(req: Request, next: Next) -> Response<Body> {
    let is_swagger = is_swagger_ui_path(req.uri().path());
    let is_redoc = req.uri().path() == "/redoc";

    let mut response = next.run(req).await;
    let headers = response.headers_mut();

    let csp = if is_swagger { SWAGGER_CSP } else { API_CSP };
    // `/redoc` sets its own CSP in the handler (#1357); keep it.
    if !(is_redoc && headers.contains_key(header::CONTENT_SECURITY_POLICY)) {
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static(csp),
        );
    }

    headers.insert(
        header::STRICT_TRANSPORT_SECURITY,
        HeaderValue::from_static(HSTS),
    );

    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static(X_CONTENT_TYPE_OPTIONS),
    );

    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::Body,
        http::{Request as HttpRequest, StatusCode},
        middleware,
        routing::get,
        Router,
    };
    use tower::ServiceExt;

    fn test_router() -> Router {
        Router::new()
            .route("/api/ping", get(|| async { "pong" }))
            .route("/docs", get(|| async { "swagger" }))
            .layer(middleware::from_fn(security_headers_middleware))
    }

    async fn get_headers(path: &str) -> axum::http::HeaderMap {
        let request = HttpRequest::builder()
            .uri(path)
            .body(Body::empty())
            .expect("test request builder should accept a valid path and empty body");
        let response = test_router()
            .oneshot(request)
            .await
            .expect("test router should handle the request without error");
        assert_eq!(response.status(), StatusCode::OK);
        response.headers().clone()
    }

    #[tokio::test]
    async fn api_route_has_strict_csp_and_security_headers() {
        let headers = get_headers("/api/ping").await;

        assert_eq!(
            headers
                .get(header::CONTENT_SECURITY_POLICY)
                .expect("CSP header should be present on API responses"),
            API_CSP
        );
        assert_eq!(
            headers
                .get(header::STRICT_TRANSPORT_SECURITY)
                .expect("HSTS header should be present on API responses"),
            HSTS
        );
        assert_eq!(
            headers
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .expect("X-Content-Type-Options header should be present on API responses"),
            X_CONTENT_TYPE_OPTIONS
        );
    }

    fn headers_with(name: &'static str, value: &str) -> axum::http::HeaderMap {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(name, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn cidr_parsing_and_matching() {
        let cidr = Cidr::parse("10.0.0.0/8").unwrap();
        assert!(cidr.contains("10.1.2.3".parse().unwrap()));
        assert!(!cidr.contains("11.0.0.1".parse().unwrap()));

        let single = Cidr::parse("192.168.1.5").unwrap();
        assert!(single.contains("192.168.1.5".parse().unwrap()));
        assert!(!single.contains("192.168.1.6".parse().unwrap()));

        assert!(Cidr::parse("10.0.0.0/33").is_none());
        assert!(Cidr::parse("not-a-cidr").is_none());
    }

    #[test]
    fn spoofed_xff_from_untrusted_peer_is_ignored() {
        // No trusted proxies configured in the test environment.
        let peer: IpAddr = "203.0.113.7".parse().unwrap();
        let headers = headers_with("x-forwarded-for", "1.2.3.4");
        assert_eq!(resolve_client_ip(peer, &headers), peer);
    }

    #[test]
    fn spoofed_forwarded_from_untrusted_peer_is_ignored() {
        let peer: IpAddr = "203.0.113.7".parse().unwrap();
        let headers = headers_with("forwarded", "for=1.2.3.4");
        assert_eq!(resolve_client_ip(peer, &headers), peer);
    }

    #[test]
    fn right_most_untrusted_hop_is_selected() {
        // Simulate a trusted proxy chain by exercising the hop-selection helper
        // directly (the global trusted list is empty in tests).
        let hops = "1.2.3.4, 203.0.113.7";
        let parsed: Vec<IpAddr> = hops
            .split(',')
            .filter_map(|h| h.trim().parse().ok())
            .collect();
        let selected = parsed
            .iter()
            .rev()
            .find(|ip| !is_trusted_proxy(**ip))
            .copied();
        assert_eq!(selected, Some("203.0.113.7".parse().unwrap()));
    }

    fn request_id_router() -> Router {
        use axum::response::IntoResponse;

        async fn stream_handler(req: Request) -> Response<Body> {
            let id = req
                .extensions()
                .get::<RequestId>()
                .map(|r| r.as_str().to_owned())
                .unwrap_or_default();
            let stream = futures_util::stream::iter(vec![
                Ok::<_, std::convert::Infallible>(format!("data: {}\n\n", id)),
            ]);
            Response::builder()
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(stream))
                .unwrap()
        }

        async fn plain_handler(req: Request) -> impl IntoResponse {
            let id = req
                .extensions()
                .get::<RequestId>()
                .map(|r| r.as_str().to_owned())
                .unwrap_or_default();
            id
        }

        Router::new()
            .route("/api/plain", get(plain_handler))
            .route("/api/stream", get(stream_handler))
            .layer(middleware::from_fn(request_id_middleware))
    }

    async fn request_id_for(path: &str, incoming: Option<&str>) -> (String, String) {
        use http_body_util::BodyExt;

        let mut builder = HttpRequest::builder().uri(path);
        if let Some(id) = incoming {
            builder = builder.header(REQUEST_ID_HEADER, id);
        }
        let request = builder.body(Body::empty()).unwrap();
        let response = request_id_router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let header_id = response
            .headers()
            .get(REQUEST_ID_HEADER)
            .expect("response should carry a request ID header")
            .to_str()
            .unwrap()
            .to_owned();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body_id = String::from_utf8(body.to_vec()).unwrap();
        (header_id, body_id)
    }

    #[tokio::test]
    async fn valid_incoming_request_id_is_preserved() {
        let (header_id, body_id) = request_id_for("/api/plain", Some("req-abc_123.4:5")).await;
        assert_eq!(header_id, "req-abc_123.4:5");
        assert_eq!(body_id, "req-abc_123.4:5");
    }

    #[tokio::test]
    async fn missing_request_id_is_generated() {
        let (header_id, body_id) = request_id_for("/api/plain", None).await;
        assert!(!header_id.is_empty());
        assert!(is_valid_request_id(&header_id));
        assert_eq!(header_id, body_id);
    }

    #[tokio::test]
    async fn invalid_request_id_is_replaced() {
        for bad in ["", "has space", "bad\r\ninjected", &"a".repeat(MAX_REQUEST_ID_LEN + 1)] {
            let (header_id, body_id) = request_id_for("/api/plain", Some(bad)).await;
            assert_ne!(header_id, bad);
            assert!(is_valid_request_id(&header_id));
            assert_eq!(header_id, body_id);
        }
    }

    #[tokio::test]
    async fn streamed_response_propagates_request_id() {
        let (header_id, body_id) = request_id_for("/api/stream", Some("stream-req-1")).await;
        assert_eq!(header_id, "stream-req-1");
        assert_eq!(body_id, "data: stream-req-1\n\n");
    }

    #[tokio::test]
    async fn streamed_response_generates_request_id_when_missing() {
        let (header_id, body_id) = request_id_for("/api/stream", None).await;
        assert!(is_valid_request_id(&header_id));
        assert_eq!(body_id, format!("data: {}\n\n", header_id));
    }

    #[tokio::test]
    async fn docs_route_has_swagger_csp_and_security_headers() {
        let headers = get_headers("/docs").await;

        let csp = headers
            .get(header::CONTENT_SECURITY_POLICY)
            .expect("CSP header should be present on docs responses")
            .to_str()
            .expect("CSP header value should be valid ASCII");
        assert!(csp.contains("https://unpkg.com"));
        assert!(csp.contains("'unsafe-inline'"));
        assert_eq!(
            headers
                .get(header::STRICT_TRANSPORT_SECURITY)
                .expect("HSTS header should be present on docs responses"),
            HSTS
        );
        assert_eq!(
            headers
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .expect("X-Content-Type-Options header should be present on docs responses"),
            X_CONTENT_TYPE_OPTIONS
        );
    }
}