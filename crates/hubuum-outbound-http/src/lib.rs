//! Hardened outbound HTTP primitives shared by Hubuum integrations.
//!
//! This crate owns the reusable security boundary for outbound calls: HTTPS-only
//! URL validation, embedded credential rejection, DNS resolution with IP
//! screening, resolver pinning, redirect refusal, response body caps, timeout
//! application, and sensitive response-header redaction.
//!
//! It intentionally does not own Hubuum-specific concerns such as auth secret
//! resolution, task/result persistence, API error types, permissions, template
//! rendering, or global app configuration. Callers pass concrete request
//! settings in explicitly and map `OutboundHttpError` into their public error
//! surface.
//!
//! The `dangerous_*` request toggles exist for tightly scoped test/internal
//! callers and should not be enabled from production paths.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use ipnet::IpNet;
use opentelemetry::global;
use opentelemetry::propagation::Injector;
use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tracing::{Instrument, Span, info_span, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

const MAX_CACHED_CLIENTS: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ClientCacheKey {
    host: String,
    addresses: Vec<SocketAddr>,
    accept_invalid_certs: bool,
}

struct CachedClient {
    client: reqwest::Client,
    last_used: u64,
}

static CLIENT_CACHE: LazyLock<Mutex<HashMap<ClientCacheKey, CachedClient>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static CLIENT_CACHE_CLOCK: AtomicU64 = AtomicU64::new(0);
static TRACE_PROPAGATION_ENABLED: AtomicBool = AtomicBool::new(false);

pub fn set_trace_propagation_enabled(enabled: bool) {
    TRACE_PROPAGATION_ENABLED.store(enabled, Ordering::Relaxed);
}

#[derive(Debug)]
pub enum OutboundHttpError {
    InvalidUrl,
    NonHttpsUrl,
    EmbeddedCredentials,
    MissingHost,
    MissingKnownPort,
    DnsResolution { host: String },
    EmptyDnsResolution { host: String },
    DisallowedAddress { host: String, address: IpAddr },
    ClientBuild,
    DispatchCancelled,
    ResponseRead,
    InvalidResponseBody { status: u16 },
    Timeout,
    Connect,
    Request,
    InvalidHeaderName { name: String },
    TransportControlledHeader { name: String },
    InvalidHeaderValue { name: String },
}

impl OutboundHttpError {
    pub fn is_dns_failure(&self) -> bool {
        matches!(
            self,
            Self::DnsResolution { .. } | Self::EmptyDnsResolution { .. }
        )
    }
}

impl fmt::Display for OutboundHttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl => write!(f, "outbound URL is invalid"),
            Self::NonHttpsUrl => write!(f, "outbound URLs must use https"),
            Self::EmbeddedCredentials => {
                write!(f, "outbound URLs must not contain embedded credentials")
            }
            Self::MissingHost => write!(f, "outbound URL is missing a host"),
            Self::MissingKnownPort => write!(f, "outbound URL is missing a known port"),
            Self::DnsResolution { host } => write!(f, "failed to resolve outbound host '{host}'"),
            Self::EmptyDnsResolution { host } => {
                write!(f, "outbound host '{host}' did not resolve to any address")
            }
            Self::DisallowedAddress { host, address } => write!(
                f,
                "outbound host '{host}' resolves to a disallowed address ({address})"
            ),
            Self::DispatchCancelled => write!(f, "outbound request cancelled before dispatch"),
            Self::ClientBuild => write!(f, "HTTP client initialization failed"),
            Self::InvalidResponseBody { .. } => write!(f, "invalid outbound response body"),
            Self::ResponseRead => write!(f, "failed reading outbound response"),
            Self::Timeout => write!(f, "outbound call timed out"),
            Self::Connect => write!(f, "outbound connection failed"),
            Self::Request => write!(f, "outbound call failed"),
            Self::InvalidHeaderName { name } => write!(f, "invalid outbound header name: {name}"),
            Self::TransportControlledHeader { name } => {
                write!(
                    f,
                    "outbound header is controlled by the HTTP transport: {name}"
                )
            }
            Self::InvalidHeaderValue { name } => {
                write!(f, "invalid outbound header value for {name}")
            }
        }
    }
}

impl std::error::Error for OutboundHttpError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundMethod {
    Get,
    Post,
    Patch,
    Delete,
}

impl OutboundMethod {
    fn as_reqwest(self) -> reqwest::Method {
        match self {
            OutboundMethod::Get => reqwest::Method::GET,
            OutboundMethod::Post => reqwest::Method::POST,
            OutboundMethod::Patch => reqwest::Method::PATCH,
            OutboundMethod::Delete => reqwest::Method::DELETE,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct OutboundUrlParts {
    url: Url,
    original_path: String,
    host: String,
    port: u16,
}

impl fmt::Debug for OutboundUrlParts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutboundUrlParts")
            .field("url", &"[REDACTED]")
            .field("host", &self.host)
            .field("port", &self.port)
            .finish()
    }
}

impl OutboundUrlParts {
    pub fn url(&self) -> &str {
        self.url.as_str()
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Path spelling supplied by the caller, before URL normalization.
    pub fn original_path(&self) -> &str {
        &self.original_path
    }

    /// Percent-encoded, dot-segment-normalized request path.
    pub fn path(&self) -> &str {
        self.url.path()
    }

    /// Percent-encoded query string, without the leading `?`.
    pub fn query(&self) -> Option<&str> {
        self.url.query()
    }
}

pub fn validate_outbound_url(url: &str) -> Result<OutboundUrlParts, OutboundHttpError> {
    if url.is_empty() || url.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(OutboundHttpError::InvalidUrl);
    }

    let parsed = Url::parse(url).map_err(|_| OutboundHttpError::InvalidUrl)?;

    if parsed.scheme() != "https" {
        return Err(OutboundHttpError::NonHttpsUrl);
    }

    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(OutboundHttpError::EmbeddedCredentials);
    }

    let host = parsed
        .host_str()
        .filter(|host| !host.is_empty())
        .ok_or(OutboundHttpError::MissingHost)?;
    // URL authorities enclose IPv6 literals in brackets; resolvers take a bare address.
    let host = host
        .strip_prefix('[')
        .and_then(|v| v.strip_suffix(']'))
        .unwrap_or(host)
        .to_owned();

    let port = parsed
        .port_or_known_default()
        .ok_or(OutboundHttpError::MissingKnownPort)?;

    let original_path = url
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .split_once("://")
        .and_then(|(_, rest)| rest.find(['/', '\\']).map(|index| &rest[index..]))
        .unwrap_or("/")
        .to_owned();
    Ok(OutboundUrlParts {
        url: parsed,
        original_path,
        host,
        port,
    })
}

fn blocked_outbound_nets() -> &'static [IpNet] {
    use std::sync::OnceLock;
    static NETS: OnceLock<Vec<IpNet>> = OnceLock::new();
    NETS.get_or_init(|| {
        [
            "0.0.0.0/8",
            "10.0.0.0/8",
            "100.64.0.0/10",
            "127.0.0.0/8",
            "169.254.0.0/16",
            "172.16.0.0/12",
            "192.0.0.0/24",
            "192.0.2.0/24",
            "192.88.99.0/24",
            "192.168.0.0/16",
            "198.18.0.0/15",
            "198.51.100.0/24",
            "203.0.113.0/24",
            "224.0.0.0/4",
            "240.0.0.0/4",
            "255.255.255.255/32",
            "::/128",
            "::1/128",
            "::ffff:0:0/96",
            "64:ff9b::/96",
            "64:ff9b:1::/48",
            "100::/64",
            "2001::/32",
            "2001:10::/28",
            "2001:20::/28",
            "2001:db8::/32",
            "2002::/16",
            "fc00::/7",
            "fe80::/10",
            "fec0::/10",
            "ff00::/8",
        ]
        .iter()
        .map(|net| net.parse().expect("static blocked net must parse"))
        .collect()
    })
}

pub fn ip_blocked(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        other => other,
    };

    blocked_outbound_nets().iter().any(|net| match (net, ip) {
        (IpNet::V4(net), IpAddr::V4(addr)) => net.contains(&addr),
        (IpNet::V6(net), IpAddr::V6(addr)) => net.contains(&addr),
        _ => false,
    })
}

pub async fn screen_host(
    host: &str,
    port: u16,
    allow_private_targets: bool,
    dangerous_allow_localhost: bool,
) -> Result<Vec<SocketAddr>, OutboundHttpError> {
    if dangerous_allow_localhost && host.eq_ignore_ascii_case("localhost") {
        return Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))]);
    }

    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| OutboundHttpError::DnsResolution {
            host: host.to_string(),
        })?
        .collect();

    if addrs.is_empty() {
        return Err(OutboundHttpError::EmptyDnsResolution {
            host: host.to_string(),
        });
    }

    if !allow_private_targets && let Some(blocked) = addrs.iter().find(|addr| ip_blocked(addr.ip()))
    {
        return Err(OutboundHttpError::DisallowedAddress {
            host: host.to_string(),
            address: blocked.ip(),
        });
    }

    Ok(addrs)
}

/// A syntactically valid application header that cannot alter HTTP routing,
/// connection handling, proxy authentication, or message framing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OutboundHeaderName(HeaderName);

impl OutboundHeaderName {
    pub fn new(name: &str) -> Result<Self, OutboundHttpError> {
        let header_name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| {
            OutboundHttpError::InvalidHeaderName {
                name: name.to_string(),
            }
        })?;
        if transport_controls_header(&header_name) {
            return Err(OutboundHttpError::TransportControlledHeader {
                name: header_name.to_string(),
            });
        }
        Ok(Self(header_name))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    fn into_inner(self) -> HeaderName {
        self.0
    }
}

fn transport_controls_header(name: &HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "content-length"
            | "host"
            | "http2-settings"
            | "keep-alive"
            | "proxy-authorization"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "traceparent"
            | "tracestate"
            | "baggage"
    )
}

#[derive(Clone, Default)]
pub struct OutboundHeaders {
    inner: HeaderMap,
}

impl fmt::Debug for OutboundHeaders {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = self
            .inner
            .keys()
            .map(HeaderName::as_str)
            .collect::<Vec<_>>();
        formatter
            .debug_struct("OutboundHeaders")
            .field("names", &names)
            .finish()
    }
}

impl OutboundHeaders {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: &str, value: &str) -> Result<(), OutboundHttpError> {
        let header_name = OutboundHeaderName::new(name)?;
        let header_value =
            HeaderValue::from_str(value).map_err(|_| OutboundHttpError::InvalidHeaderValue {
                name: name.to_string(),
            })?;
        self.inner.insert(header_name.into_inner(), header_value);
        Ok(())
    }

    fn into_inner(self) -> HeaderMap {
        self.inner
    }
}

pub struct OutboundRequest {
    method: OutboundMethod,
    url: String,
    headers: OutboundHeaders,
    body: Option<String>,
    timeout: Duration,
    max_response_bytes: usize,
    require_complete_body: bool,
    skip_body_when: Option<fn(u16, &serde_json::Value) -> bool>,
    allow_private_targets: bool,
    dangerous_accept_invalid_certs: bool,
    dangerous_allow_localhost: bool,
}

impl OutboundRequest {
    pub fn new(method: OutboundMethod, url: impl Into<String>, timeout: Duration) -> Self {
        Self {
            method,
            url: url.into(),
            headers: OutboundHeaders::new(),
            body: None,
            timeout,
            max_response_bytes: 64 * 1024,
            require_complete_body: false,
            skip_body_when: None,
            allow_private_targets: false,
            dangerous_accept_invalid_certs: false,
            dangerous_allow_localhost: false,
        }
    }

    pub fn headers(mut self, headers: OutboundHeaders) -> Self {
        self.headers = headers;
        self
    }

    pub fn body(mut self, body: Option<String>) -> Self {
        self.body = body;
        self
    }

    pub fn max_response_bytes(mut self, max_response_bytes: usize) -> Self {
        self.max_response_bytes = max_response_bytes;
        self
    }

    /// Protocol consumers must reject truncation and malformed UTF-8 instead of
    /// interpreting the lossy preview used by diagnostic/task consumers.
    pub fn require_complete_body(mut self) -> Self {
        self.require_complete_body = true;
        self
    }

    /// Return headers immediately when the status and headers decide the protocol outcome.
    pub fn skip_body_when(mut self, predicate: fn(u16, &serde_json::Value) -> bool) -> Self {
        self.skip_body_when = Some(predicate);
        self
    }

    pub fn allow_private_targets(mut self, allow_private_targets: bool) -> Self {
        self.allow_private_targets = allow_private_targets;
        self
    }

    pub fn dangerous_accept_invalid_certs(mut self, dangerous_accept_invalid_certs: bool) -> Self {
        self.dangerous_accept_invalid_certs = dangerous_accept_invalid_certs;
        self
    }

    pub fn dangerous_allow_localhost(mut self, dangerous_allow_localhost: bool) -> Self {
        self.dangerous_allow_localhost = dangerous_allow_localhost;
        self
    }

    pub async fn send(self) -> Result<OutboundResponse, OutboundHttpError> {
        self.send_with_dispatch(|| true).await
    }

    /// After destination screening, send only if the caller still admits the request.
    pub async fn send_with_dispatch(
        self,
        dispatch: impl FnOnce() -> bool,
    ) -> Result<OutboundResponse, OutboundHttpError> {
        let span = info_span!(
            "http.client.request",
            otel.kind = "client",
            http.request.method = self.method.as_str(),
            http.response.status_code = tracing::field::Empty,
            http.response.body.size = tracing::field::Empty,
            server.address.category = "screened",
            error.type = tracing::field::Empty,
        );
        let result = execute(self, dispatch).instrument(span.clone()).await;
        if let Err(error) = &result {
            span.record("error.type", outbound_error_category(error));
        }
        result
    }
}

pub struct OutboundResponse {
    status_code: u16,
    status_display: String,
    success: bool,
    headers: serde_json::Value,
    body_preview: String,
    duration_ms: i32,
    url: String,
}

impl fmt::Debug for OutboundResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OutboundResponse")
            .field("status_code", &self.status_code)
            .field("status_display", &self.status_display)
            .field("success", &self.success)
            .field("headers", &"[REDACTED]")
            .field("body_preview", &"[REDACTED]")
            .field("duration_ms", &self.duration_ms)
            .field("url", &"[REDACTED]")
            .finish()
    }
}

impl OutboundResponse {
    pub fn status_code(&self) -> u16 {
        self.status_code
    }

    pub fn status_display(&self) -> &str {
        &self.status_display
    }

    pub fn is_success(&self) -> bool {
        self.success
    }

    pub fn headers(&self) -> &serde_json::Value {
        &self.headers
    }

    pub fn body_preview(&self) -> &str {
        &self.body_preview
    }

    pub fn duration_ms(&self) -> i32 {
        self.duration_ms
    }

    pub fn url(&self) -> &str {
        &self.url
    }
}

async fn execute(
    request: OutboundRequest,
    dispatch: impl FnOnce() -> bool,
) -> Result<OutboundResponse, OutboundHttpError> {
    execute_with_screen(
        request,
        dispatch,
        |host, port, private, localhost| async move {
            screen_host(&host, port, private, localhost).await
        },
    )
    .await
}

async fn execute_with_screen<Screen, Screening>(
    request: OutboundRequest,
    dispatch: impl FnOnce() -> bool,
    screen: Screen,
) -> Result<OutboundResponse, OutboundHttpError>
where
    Screen: FnOnce(String, u16, bool, bool) -> Screening,
    Screening: std::future::Future<Output = Result<Vec<SocketAddr>, OutboundHttpError>>,
{
    let start = Instant::now();
    let deadline = tokio::time::Instant::now()
        .checked_add(request.timeout)
        .ok_or(OutboundHttpError::Timeout)?;
    tokio::time::timeout_at(deadline, async move {
        let url_parts = validate_outbound_url(&request.url)?;
        let mut screened_addrs = screen(
            url_parts.host.clone(),
            url_parts.port,
            request.allow_private_targets,
            request.dangerous_allow_localhost,
        )
        .await?;
        screened_addrs.sort_unstable();
        screened_addrs.dedup();

        let client = cached_client(
            &url_parts.host,
            &screened_addrs,
            request.dangerous_accept_invalid_certs,
        )?;

        let mut headers = request.headers.into_inner();
        inject_trace_context(&mut headers);
        let mut request_builder = client
            .request(request.method.as_reqwest(), url_parts.url.clone())
            .timeout(request.timeout)
            .headers(headers);
        if let Some(body) = request.body {
            request_builder = request_builder.body(body);
        }

        if !dispatch() {
            return Err(OutboundHttpError::DispatchCancelled);
        }
        let response = request_builder.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        Span::current().record("http.response.status_code", status.as_u16());
        let (headers, body_preview) = read_response(
            response,
            request.max_response_bytes,
            request.require_complete_body,
            request.skip_body_when,
        )
        .await?;
        Span::current().record("http.response.body.size", body_preview.len());
        let duration_ms = i32::try_from(start.elapsed().as_millis()).unwrap_or(i32::MAX);

        Ok(OutboundResponse {
            status_code: status.as_u16(),
            status_display: status.to_string(),
            success: status.is_success(),
            headers,
            body_preview,
            duration_ms,
            url: url_parts.url.to_string(),
        })
    })
    .await
    .map_err(|_| OutboundHttpError::Timeout)?
}

fn outbound_error_category(error: &OutboundHttpError) -> &'static str {
    match error {
        OutboundHttpError::InvalidUrl
        | OutboundHttpError::NonHttpsUrl
        | OutboundHttpError::EmbeddedCredentials
        | OutboundHttpError::MissingHost
        | OutboundHttpError::MissingKnownPort
        | OutboundHttpError::InvalidHeaderName { .. }
        | OutboundHttpError::TransportControlledHeader { .. }
        | OutboundHttpError::InvalidHeaderValue { .. } => "configuration",
        OutboundHttpError::DnsResolution { .. } | OutboundHttpError::EmptyDnsResolution { .. } => {
            "dns"
        }
        OutboundHttpError::DisallowedAddress { .. } => "address_policy",
        OutboundHttpError::DispatchCancelled => "cancelled",
        OutboundHttpError::ClientBuild => "client",
        OutboundHttpError::InvalidResponseBody { .. } => "invalid_response_body",
        OutboundHttpError::ResponseRead => "response_read",
        OutboundHttpError::Timeout => "timeout",
        OutboundHttpError::Connect => "connect",
        OutboundHttpError::Request => "request",
    }
}

struct TraceHeaderInjector<'a>(&'a mut HeaderMap);

impl Injector for TraceHeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        let Ok(name) = HeaderName::from_bytes(key.as_bytes()) else {
            return;
        };
        let Ok(value) = HeaderValue::from_str(&value) else {
            return;
        };
        self.0.insert(name, value);
    }
}

fn inject_trace_context(headers: &mut HeaderMap) {
    if !TRACE_PROPAGATION_ENABLED.load(Ordering::Relaxed) {
        return;
    }
    let context = Span::current().context();
    inject_context(headers, &context);
}

fn inject_context(headers: &mut HeaderMap, context: &opentelemetry::Context) {
    global::get_text_map_propagator(|propagator| {
        propagator.inject_context(context, &mut TraceHeaderInjector(headers));
    });
}

fn cached_client(
    host: &str,
    addresses: &[SocketAddr],
    accept_invalid_certs: bool,
) -> Result<reqwest::Client, OutboundHttpError> {
    let key = ClientCacheKey {
        host: host.to_ascii_lowercase(),
        addresses: addresses.to_vec(),
        accept_invalid_certs,
    };
    cached_client_or_insert_with(key, || {
        let mut builder = reqwest::Client::builder()
            // Proxies resolve destinations independently and bypass our pinned addresses.
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .resolve_to_addrs(host, addresses);
        if accept_invalid_certs {
            builder = builder.danger_accept_invalid_certs(true);
        }
        builder.build().map_err(|error| {
            warn!(
                message = "Failed building outbound HTTP client",
                error = %error.without_url(),
            );
            OutboundHttpError::ClientBuild
        })
    })
}

fn cached_client_or_insert_with(
    key: ClientCacheKey,
    build_client: impl FnOnce() -> Result<reqwest::Client, OutboundHttpError>,
) -> Result<reqwest::Client, OutboundHttpError> {
    {
        let mut cache = CLIENT_CACHE
            .lock()
            .map_err(|_| OutboundHttpError::ClientBuild)?;
        if let Some(entry) = cache.get_mut(&key) {
            entry.last_used = CLIENT_CACHE_CLOCK.fetch_add(1, Ordering::Relaxed);
            return Ok(entry.client.clone());
        }
    }

    let client = build_client()?;
    let mut cache = CLIENT_CACHE
        .lock()
        .map_err(|_| OutboundHttpError::ClientBuild)?;
    let now = CLIENT_CACHE_CLOCK.fetch_add(1, Ordering::Relaxed);

    // Another caller may have populated this key while the client was being built.
    if let Some(entry) = cache.get_mut(&key) {
        entry.last_used = now;
        return Ok(entry.client.clone());
    }

    if cache.len() >= MAX_CACHED_CLIENTS
        && let Some(stalest) = cache
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone())
    {
        cache.remove(&stalest);
    }
    cache.insert(
        key,
        CachedClient {
            client: client.clone(),
            last_used: now,
        },
    );
    Ok(client)
}

async fn read_response(
    mut response: reqwest::Response,
    limit: usize,
    require_complete: bool,
    skip_body_when: Option<fn(u16, &serde_json::Value) -> bool>,
) -> Result<(serde_json::Value, String), OutboundHttpError> {
    let status = response.status().as_u16();
    let headers = headers_to_json(response.headers());
    if skip_body_when.is_some_and(|skip| skip(status, &headers)) {
        return Ok((headers, String::new()));
    }
    let mut buffer: Vec<u8> = Vec::new();
    while require_complete || buffer.len() < limit {
        match response.chunk().await.map_err(|error| {
            warn!(
                message = "Failed reading outbound HTTP response",
                error = %error.without_url(),
            );
            OutboundHttpError::ResponseRead
        })? {
            Some(chunk) => {
                let remaining = limit - buffer.len();
                if require_complete && chunk.len() > remaining {
                    return Err(OutboundHttpError::InvalidResponseBody { status });
                }
                let take = remaining.min(chunk.len());
                buffer.extend_from_slice(&chunk[..take]);
            }
            None => break,
        }
    }
    let body = if require_complete {
        String::from_utf8(buffer).map_err(|_| OutboundHttpError::InvalidResponseBody { status })?
    } else {
        String::from_utf8_lossy(&buffer).replace('\0', "\u{FFFD}")
    };
    Ok((headers, body))
}

fn is_sensitive_response_header(name: &str) -> bool {
    const SENSITIVE: [&str; 11] = [
        "x-api-key",
        "api-key",
        "x-auth-token",
        "x-access-token",
        "authentication-info",
        "set-cookie",
        "set-cookie2",
        "authorization",
        "proxy-authorization",
        "www-authenticate",
        "proxy-authenticate",
    ];
    SENSITIVE.contains(&name.to_ascii_lowercase().as_str())
}

fn headers_to_json(headers: &HeaderMap) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    for (name, value) in headers {
        // Content-Type is a singleton. Preserve ambiguity instead of letting the
        // last value silently replace an earlier one in the protocol response.
        if name == reqwest::header::CONTENT_TYPE {
            let content_type = if object.contains_key(name.as_str()) {
                "[multiple content-type values]"
            } else {
                value.to_str().unwrap_or("[invalid content-type]")
            };
            object.insert(name.to_string(), content_type.into());
            continue;
        }
        if name == reqwest::header::LINK {
            // Link is list-valued. A later header must not hide an earlier page.
            object.entry(name.to_string()).or_insert_with(|| {
                serde_json::Value::String(
                    headers
                        .get_all(name)
                        .iter()
                        .map(|v| v.to_str().unwrap_or("[invalid link]"))
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            });
            continue;
        }
        if is_sensitive_response_header(name.as_str()) {
            object.insert(
                name.to_string(),
                serde_json::Value::String("[redacted]".to_string()),
            );
        } else if let Ok(value) = value.to_str() {
            object.insert(
                name.to_string(),
                serde_json::Value::String(value.to_string()),
            );
        }
    }
    serde_json::Value::Object(object)
}

fn map_reqwest_error(error: reqwest::Error) -> OutboundHttpError {
    let is_timeout = error.is_timeout();
    let is_connect = error.is_connect();
    warn!(
        message = "Outbound HTTP request failed",
        error = %error.without_url(),
        is_timeout,
        is_connect,
    );
    if is_timeout {
        OutboundHttpError::Timeout
    } else if is_connect {
        OutboundHttpError::Connect
    } else {
        OutboundHttpError::Request
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::net::TcpListener;
    use std::process::Command;

    use opentelemetry::trace::{
        SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState,
    };
    use opentelemetry_sdk::propagation::TraceContextPropagator;

    use super::*;

    static CLIENT_CACHE_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[rstest::rstest]
    #[case::exact_limit(200, b"{}", 2, 2, None)]
    #[case::over_limit(200, b"{} ", 3, 2, Some("invalid_response_body"))]
    #[case::truncated(200, b"{}", 3, 3, Some("response_read"))]
    #[case::unauthorized_truncated(401, b"{}", 3, 3, None)]
    #[case::forbidden_with_retry_header(403, b"\xff", 1, 2, None)]
    #[case::invalid_utf8(200, b"\xff", 1, 2, Some("invalid_response_body"))]
    #[tokio::test]
    async fn complete_body_rejects_lossy_protocol_responses(
        #[case] status: u16,
        #[case] body: &'static [u8],
        #[case] content_length: usize,
        #[case] limit: usize,
        #[case] error: Option<&str>,
    ) {
        use std::io::{Read, Write};
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = [0; 4096];
            assert!(stream.read(&mut request).unwrap() > 0);
            write!(
                stream,
                "HTTP/1.1 {status} Response\r\nContent-Length: {content_length}\r\nRetry-After: 60\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            stream.write_all(body).unwrap();
        });
        let response = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
            .get(format!("http://{address}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            read_response(
                response,
                limit,
                true,
                Some(|status, headers| status == 401
                    || status == 403 && headers.get("retry-after").is_some())
            )
            .await
            .err()
            .as_ref()
            .map(outbound_error_category),
            error
        );
        server.join().unwrap();
    }

    #[test]
    fn outbound_requests_ignore_proxy_environment() {
        const SCREENED_ADDRESS_ENV: &str = "OUTBOUND_HTTP_TEST_SCREENED_ADDRESS";
        if let Ok(address) = std::env::var(SCREENED_ADDRESS_ENV) {
            let address: SocketAddr = address.parse().unwrap();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime.block_on(execute_with_screen(
                OutboundRequest::new(
                    OutboundMethod::Get,
                    format!(
                        "https://proxy-screening.example.invalid:{}/",
                        address.port()
                    ),
                    Duration::from_secs(2),
                ),
                || true,
                |_, _, _, _| async move { Ok(vec![address]) },
            ));
            // Neither listener completes TLS; the deadline ends the request.
            assert!(
                matches!(result, Err(OutboundHttpError::Timeout)),
                "{result:?}"
            );
            return;
        }

        let screened = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
        screened.set_nonblocking(true).unwrap();
        proxy.set_nonblocking(true).unwrap();
        let proxy_url = format!("http://{}", proxy.local_addr().unwrap());

        // Set proxy variables only in a child so parallel tests keep their environment.
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::outbound_requests_ignore_proxy_environment",
                "--nocapture",
            ])
            .env(
                SCREENED_ADDRESS_ENV,
                screened.local_addr().unwrap().to_string(),
            )
            .envs(
                [
                    "HTTP_PROXY",
                    "http_proxy",
                    "HTTPS_PROXY",
                    "https_proxy",
                    "ALL_PROXY",
                    "all_proxy",
                ]
                .map(|name| (name, proxy_url.as_str())),
            )
            .env("NO_PROXY", "")
            .env("no_proxy", "")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        assert!(
            matches!(proxy.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock),
            "outbound request connected to an environment proxy instead of its screened address",
        );
        assert!(
            screened.accept().is_ok(),
            "outbound request did not connect to its screened address",
        );
    }

    #[test]
    fn caller_can_cancel_after_destination_screening() {
        let screened = std::cell::Cell::new(false);
        let _test_guard = CLIENT_CACHE_TEST_LOCK.lock().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let result = runtime.block_on(execute_with_screen(
            OutboundRequest::new(
                OutboundMethod::Get,
                "https://example.com/",
                Duration::from_secs(5),
            ),
            || {
                assert!(screened.get());
                false
            },
            |_, _, _, _| {
                screened.set(true);
                std::future::ready(Ok(vec!["192.0.2.1:443".parse().unwrap()]))
            },
        ));
        assert!(matches!(result, Err(OutboundHttpError::DispatchCancelled)));
    }

    #[tokio::test(start_paused = true)]
    async fn request_deadline_includes_dns_screening() {
        let timeout = Duration::from_secs(2);
        let started = tokio::time::Instant::now();
        let result = execute_with_screen(
            OutboundRequest::new(OutboundMethod::Get, "https://example.com/", timeout),
            || panic!("request dispatched before screening finished"),
            |_, _, _, _| std::future::pending(),
        )
        .await;
        assert!(matches!(result, Err(OutboundHttpError::Timeout)));
        assert_eq!(started.elapsed(), timeout);
    }

    #[test]
    fn outbound_urls_must_be_https() {
        let parts = validate_outbound_url("https://example.com/hook").unwrap();
        assert_eq!(parts.url(), "https://example.com/hook");
        assert_eq!(parts.host, "example.com");
        assert_eq!(parts.port, 443);

        let custom_port = validate_outbound_url("https://example.com:8443/hook").unwrap();
        assert_eq!(custom_port.url(), "https://example.com:8443/hook");
        assert_eq!(custom_port.port, 8443);

        assert!(matches!(
            validate_outbound_url("http://example.com/hook"),
            Err(OutboundHttpError::NonHttpsUrl)
        ));
        assert!(validate_outbound_url("https://").is_err());
        assert!(validate_outbound_url("ftp://example.com").is_err());
        assert!(validate_outbound_url("https://example.com /hook").is_err());
    }

    #[rstest::rstest]
    #[case::private_allowed(true)]
    #[case::private_denied(false)]
    #[tokio::test]
    async fn literal_ipv6_targets_are_screened(#[case] allow_private: bool) {
        let parts = validate_outbound_url("https://[::1]:8443/hook").unwrap();
        let result = screen_host(parts.host(), parts.port(), allow_private, false).await;
        let address = std::net::Ipv6Addr::LOCALHOST;
        if allow_private {
            assert_eq!(result.unwrap(), [SocketAddr::from((address, 8443))]);
        } else {
            assert!(
                matches!(result, Err(OutboundHttpError::DisallowedAddress { address: blocked, .. }) if blocked == IpAddr::V6(address))
            );
        }
    }

    #[test]
    fn outbound_urls_reject_embedded_credentials() {
        assert!(matches!(
            validate_outbound_url("https://user:pass@example.com/hook"),
            Err(OutboundHttpError::EmbeddedCredentials)
        ));
        assert!(matches!(
            validate_outbound_url("https://user@example.com/hook"),
            Err(OutboundHttpError::EmbeddedCredentials)
        ));
        assert!(matches!(
            validate_outbound_url("https://example.com@127.0.0.1/hook"),
            Err(OutboundHttpError::EmbeddedCredentials)
        ));
    }

    #[test]
    fn outbound_url_debug_omits_query_credentials() {
        let parts = validate_outbound_url("https://example.com/hook?api_key=query-secret").unwrap();

        let debug = format!("{parts:?}");

        assert!(debug.contains("example.com"));
        assert!(debug.contains("port: 443"));
        assert!(!debug.contains("query-secret"));
    }

    #[test]
    fn outbound_url_parts_expose_normalized_path_and_query() {
        let parts = validate_outbound_url("https://example.com/a/../b/c?x=1&y=2#fragment").unwrap();

        assert_eq!(parts.path(), "/b/c");
        assert_eq!(parts.query(), Some("x=1&y=2"));
    }

    #[rstest::rstest]
    #[case("64:ff9b:1::1")]
    #[case("fec0::1")]
    fn local_ipv6_ranges_are_blocked(#[case] address: &str) {
        assert!(ip_blocked(address.parse().unwrap()));
    }

    #[test]
    fn private_and_internal_ips_are_blocked() {
        use std::net::{Ipv4Addr, Ipv6Addr};

        assert!(ip_blocked(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(ip_blocked(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))));
        assert!(ip_blocked(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))));
        assert!(ip_blocked(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))));
        assert!(ip_blocked(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(ip_blocked("fd00::1".parse::<IpAddr>().unwrap()));
        assert!(ip_blocked("::ffff:127.0.0.1".parse::<IpAddr>().unwrap()));

        // IPv6 transition and anycast ranges that can encode or reach private IPv4.
        assert!(ip_blocked(IpAddr::V4(Ipv4Addr::new(192, 88, 99, 1))));
        assert!(ip_blocked("2002:7f00:1::".parse::<IpAddr>().unwrap()));
        assert!(ip_blocked("2001:0:4136:e378::1".parse::<IpAddr>().unwrap()));
        assert!(ip_blocked("2001:10::1".parse::<IpAddr>().unwrap()));
        assert!(ip_blocked("2001:20::1".parse::<IpAddr>().unwrap()));

        assert!(!ip_blocked(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!ip_blocked(
            "2606:4700:4700::1111".parse::<IpAddr>().unwrap()
        ));
    }

    #[test]
    fn repeated_link_headers_preserve_all_relations() {
        let mut headers = HeaderMap::new();
        headers.append("link", HeaderValue::from_static("</second>; rel=next"));
        headers.append("link", HeaderValue::from_static("</user>; rel=self"));
        assert_eq!(
            headers_to_json(&headers)["link"],
            "</second>; rel=next, </user>; rel=self"
        );
    }

    #[test]
    fn repeated_content_type_is_ambiguous() {
        let mut headers = HeaderMap::new();
        headers.append("content-type", HeaderValue::from_static("text/plain"));
        headers.append("content-type", HeaderValue::from_static("application/json"));
        assert_eq!(
            headers_to_json(&headers)["content-type"],
            "[multiple content-type values]"
        );
    }

    #[test]
    fn sensitive_response_headers_are_redacted() {
        let mut headers = HeaderMap::new();
        headers.insert("set-cookie", "secret=1".parse().unwrap());
        headers.insert("X-Api-Key", "secret".parse().expect("valid header"));
        headers.insert("x-request-id", "abc".parse().unwrap());

        let json = headers_to_json(&headers);
        assert_eq!(json["set-cookie"], "[redacted]");
        assert_eq!(json["x-api-key"], "[redacted]");
        assert_eq!(json["x-request-id"], "abc");
    }

    #[test]
    fn transport_errors_cannot_embed_endpoint_details() {
        assert_eq!(
            OutboundHttpError::ClientBuild.to_string(),
            "HTTP client initialization failed"
        );
        assert_eq!(
            OutboundHttpError::ResponseRead.to_string(),
            "failed reading outbound response"
        );
        assert_eq!(
            OutboundHttpError::Request.to_string(),
            "outbound call failed"
        );
    }

    #[test]
    fn outbound_headers_debug_omits_header_values() {
        let raw_authorization = "Bearer outbound-secret";
        let mut headers = OutboundHeaders::new();
        headers.insert("authorization", raw_authorization).unwrap();
        headers.insert("x-request-id", "request-1").unwrap();

        let debug = format!("{headers:?}");

        assert!(debug.contains("authorization"));
        assert!(debug.contains("x-request-id"));
        assert!(!debug.contains(raw_authorization));
    }

    #[test]
    fn outbound_response_debug_omits_payload_headers_and_url() {
        let response = OutboundResponse {
            status_code: 200,
            status_display: "200 OK".to_string(),
            success: true,
            headers: serde_json::json!({"set-cookie": "response-header-secret"}),
            body_preview: "response-body-secret".to_string(),
            duration_ms: 12,
            url: "https://example.invalid/hook?token=url-secret".to_string(),
        };

        let debug = format!("{response:?}");

        assert!(debug.contains("status_code: 200"));
        assert!(debug.contains("duration_ms: 12"));
        assert!(!debug.contains("response-header-secret"));
        assert!(!debug.contains("response-body-secret"));
        assert!(!debug.contains("url-secret"));
    }

    #[test]
    fn transport_controlled_request_headers_are_rejected() {
        for name in [
            "connection",
            "content-length",
            "host",
            "http2-settings",
            "keep-alive",
            "proxy-authorization",
            "proxy-connection",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "traceparent",
            "tracestate",
            "baggage",
        ] {
            assert!(matches!(
                OutboundHeaderName::new(name),
                Err(OutboundHttpError::TransportControlledHeader { .. })
            ));
        }
    }

    #[test]
    fn application_request_headers_are_accepted() {
        let name = OutboundHeaderName::new("X-Integration-Request").unwrap();

        assert_eq!(name.as_str(), "x-integration-request");
    }

    #[test]
    fn w3c_context_is_injected_without_baggage() {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let context = opentelemetry::Context::new().with_remote_span_context(SpanContext::new(
            TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
            SpanId::from_hex("00f067aa0ba902b7").unwrap(),
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        ));
        let mut headers = HeaderMap::new();

        inject_context(&mut headers, &context);

        assert_eq!(
            headers.get("traceparent").unwrap(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );
        assert!(!headers.contains_key("baggage"));
    }

    #[test]
    fn client_construction_does_not_hold_the_cache_lock() {
        let _test_guard = CLIENT_CACHE_TEST_LOCK.lock().unwrap();
        CLIENT_CACHE.lock().unwrap().clear();
        let lock_check_key = ClientCacheKey {
            host: "lock-check.example".to_string(),
            addresses: vec!["93.184.216.34:443".parse().unwrap()],
            accept_invalid_certs: false,
        };
        cached_client_or_insert_with(lock_check_key, || {
            assert!(
                CLIENT_CACHE.try_lock().is_ok(),
                "client construction must not hold the cache lock"
            );
            Ok(reqwest::Client::new())
        })
        .unwrap();
    }

    #[test]
    fn clients_are_reused_only_for_identical_dns_and_tls_policy() {
        let _test_guard = CLIENT_CACHE_TEST_LOCK.lock().unwrap();
        CLIENT_CACHE.lock().unwrap().clear();
        let first_addresses = ["93.184.216.34:443".parse().unwrap()];

        cached_client("example.com", &first_addresses, false).unwrap();
        cached_client("EXAMPLE.COM", &first_addresses, false).unwrap();
        assert_eq!(CLIENT_CACHE.lock().unwrap().len(), 1);

        cached_client("example.com", &first_addresses, true).unwrap();
        assert_eq!(CLIENT_CACHE.lock().unwrap().len(), 2);
    }
}
