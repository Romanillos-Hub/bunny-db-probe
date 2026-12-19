//! bunny-db-probe: measures request latency from a container to Bunny Database
//! and, as a control, to a file cached on Bunny's CDN. Each run tries every
//! combination of target, HTTP protocol, TCP_NODELAY and pause asked for, and
//! answers with JSON: a summary per combination and every request with its
//! timestamp and Bunny's request id.
//!
//! The database URL and tokens never appear in a response or a log.

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use reqwest::Version;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const COMMIT: Option<&str> = option_env!("PROBE_COMMIT");
const QUERY_BODY: &str =
    r#"{"requests":[{"type":"execute","stmt":{"sql":"SELECT 1"}},{"type":"close"}]}"#;
const SLOW_MS: f64 = 30.0;
const TIMEOUT: Duration = Duration::from_secs(5);
const GIVE_UP_AFTER: usize = 3;

struct Config {
    db_url: String,
    db_token: String,
    probe_token: String,
    control_url: Option<String>,
    max_seconds: f64,
}

impl Config {
    fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let need = |name: &str| var(name).unwrap_or_else(|| panic!("{name} is not set"));
        let db_url = need("DATABASE_URL")
            .replacen("libsql://", "https://", 1)
            .trim_end_matches('/')
            .to_string();
        Config {
            db_url,
            db_token: need("DATABASE_AUTH_TOKEN"),
            probe_token: need("PROBE_TOKEN"),
            control_url: var("CONTROL_URL"),
            max_seconds: var("PROBE_MAX_SECONDS")
                .and_then(|s| s.parse().ok())
                .unwrap_or(50.0),
        }
    }

    fn host(&self, target: Target) -> Option<String> {
        let url = match target {
            Target::CdnStatic => self.control_url.as_deref()?,
            _ => &self.db_url,
        };
        reqwest::Url::parse(url)
            .ok()?
            .host_str()
            .map(str::to_string)
    }
}

// ---- request body ---------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RunRequest {
    /// "http1.1" (default), "http2", "http3".
    protocols: Option<Vec<Protocol>>,
    /// "db-query", "db-not-found", "cdn-static" (default: the database ones,
    /// plus cdn-static when CONTROL_URL is set).
    targets: Option<Vec<Target>>,
    /// TCP_NODELAY on the client socket (default [true]). Ignored for http3.
    tcp_nodelay: Option<Vec<bool>>,
    /// Pause between two requests on the same connection (default [0]).
    pauses_ms: Option<Vec<u64>>,
    /// Requests per combination, the first one cold (default 20).
    requests: Option<u32>,
}

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Debug)]
enum Protocol {
    #[serde(rename = "http1.1")]
    Http11,
    #[serde(rename = "http2")]
    Http2,
    #[serde(rename = "http3")]
    Http3,
}

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[serde(rename_all = "kebab-case")]
enum Target {
    /// POST /v3/pipeline with `SELECT 1`: a real query, answered 200.
    DbQuery,
    /// POST to a path the database does not have: the edge forwards it to
    /// the database server, which answers 404 without running anything.
    DbNotFound,
    /// GET CONTROL_URL, a file cached on Bunny's CDN: no database involved.
    CdnStatic,
}

fn dedup<T: PartialEq + Copy>(v: Vec<T>) -> Vec<T> {
    let mut out = Vec::new();
    for x in v {
        if !out.contains(&x) {
            out.push(x);
        }
    }
    out
}

struct Plan {
    combos: Vec<Combo>,
    requests: u32,
}

#[derive(Clone, Copy)]
struct Combo {
    target: Target,
    protocol: Protocol,
    tcp_nodelay: Option<bool>,
    pause_ms: u64,
}

fn plan(cfg: &Config, req: RunRequest) -> Result<Plan, String> {
    let protocols = dedup(req.protocols.unwrap_or_else(|| vec![Protocol::Http11]));
    let targets = dedup(req.targets.unwrap_or_else(|| {
        let mut t = vec![Target::DbQuery, Target::DbNotFound];
        if cfg.control_url.is_some() {
            t.push(Target::CdnStatic);
        }
        t
    }));
    let nodelays = dedup(req.tcp_nodelay.unwrap_or_else(|| vec![true]));
    let pauses = dedup(req.pauses_ms.unwrap_or_else(|| vec![0]));
    let requests = req.requests.unwrap_or(20);

    if protocols.is_empty() || targets.is_empty() || nodelays.is_empty() || pauses.is_empty() {
        return Err("protocols, targets, tcp_nodelay and pauses_ms must not be empty".into());
    }
    if !(2..=200).contains(&requests) {
        return Err("requests must be between 2 and 200".into());
    }
    if pauses.iter().any(|p| *p > 5000) {
        return Err("each pause must be at most 5000 ms".into());
    }
    if targets.contains(&Target::CdnStatic) && cfg.control_url.is_none() {
        return Err("cdn-static needs CONTROL_URL to be set on the probe".into());
    }

    let mut combos = Vec::new();
    for &pause_ms in &pauses {
        for &target in &targets {
            for &protocol in &protocols {
                if protocol == Protocol::Http3 {
                    combos.push(Combo {
                        target,
                        protocol,
                        tcp_nodelay: None,
                        pause_ms,
                    });
                } else {
                    for &nd in &nodelays {
                        combos.push(Combo {
                            target,
                            protocol,
                            tcp_nodelay: Some(nd),
                            pause_ms,
                        });
                    }
                }
            }
        }
    }
    // Worst case: every request takes 100 ms, plus the pauses.
    let estimate: f64 = combos
        .iter()
        .map(|c| f64::from(requests) * (0.1 + c.pause_ms as f64 / 1000.0))
        .sum();
    if estimate > cfg.max_seconds {
        return Err(format!(
            "this run could take {estimate:.0} s, over the limit of {:.0} s: \
             ask for fewer combinations or requests, or split it into several runs",
            cfg.max_seconds
        ));
    }
    Ok(Plan { combos, requests })
}

// ---- report -----------------------------------------------------------------

#[derive(Serialize)]
struct Report {
    probe: ProbeInfo,
    started_at: String,
    finished_at: String,
    requests_per_combination: u32,
    dns: BTreeMap<String, Dns>,
    combinations: Vec<CombinationReport>,
}

#[derive(Serialize)]
struct ProbeInfo {
    name: &'static str,
    version: &'static str,
    commit: Option<&'static str>,
    hostname: Option<String>,
    /// Where the container's traffic leaves from, by Cloudflare's trace.
    egress: Option<String>,
    slow_threshold_ms: f64,
}

#[derive(Serialize)]
struct Dns {
    lookup_ms: f64,
    addresses: Vec<String>,
    error: Option<String>,
}

#[derive(Serialize)]
struct CombinationReport {
    target: Target,
    protocol: Protocol,
    tcp_nodelay: Option<bool>,
    pause_ms: u64,
    /// Set when the combination gave up before all its requests.
    stopped: Option<String>,
    summary: Summary,
    requests: Vec<RequestReport>,
}

/// Over the warm requests: every one but the first, which opens the connection.
#[derive(Serialize)]
struct Summary {
    cold_ms: Option<f64>,
    warm: usize,
    errors: usize,
    statuses: BTreeMap<String, usize>,
    min_ms: Option<f64>,
    median_ms: Option<f64>,
    p90_ms: Option<f64>,
    max_ms: Option<f64>,
    slow: usize,
    connections_opened: Option<u64>,
}

#[derive(Serialize)]
struct RequestReport {
    i: u32,
    started_at: String,
    /// Until the response headers arrived.
    headers_ms: Option<f64>,
    /// Until the whole body arrived.
    total_ms: Option<f64>,
    status: Option<u16>,
    http_version: Option<String>,
    /// Whether this request had to open a new connection (null for http3).
    new_connection: Option<bool>,
    remote_addr: Option<String>,
    server: Option<String>,
    cdn_requestid: Option<String>,
    cdn_cache: Option<String>,
    server_timing: Option<String>,
    error: Option<String>,
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

fn ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1_000_000.0).round() / 1000.0
}

fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    Some(sorted[rank - 1])
}

fn summarize(requests: &[RequestReport], connections_opened: Option<u64>) -> Summary {
    let warm = &requests[1.min(requests.len())..];
    let mut times: Vec<f64> = warm.iter().filter_map(|r| r.total_ms).collect();
    times.sort_by(f64::total_cmp);
    let mut statuses = BTreeMap::new();
    for r in requests {
        let key = r.status.map_or("error".to_string(), |s| s.to_string());
        *statuses.entry(key).or_insert(0) += 1;
    }
    Summary {
        cold_ms: requests.first().and_then(|r| r.total_ms),
        warm: warm.len(),
        errors: requests.iter().filter(|r| r.error.is_some()).count(),
        statuses,
        min_ms: times.first().copied(),
        median_ms: percentile(&times, 0.5),
        p90_ms: percentile(&times, 0.9),
        max_ms: times.last().copied(),
        slow: times.iter().filter(|t| **t > SLOW_MS).count(),
        connections_opened,
    }
}

// ---- counting new connections -------------------------------------------------

/// Wraps reqwest's connector: every call is a new TCP + TLS connection.
#[derive(Clone)]
struct CountConnects(Arc<AtomicU64>);

impl<S> tower::Layer<S> for CountConnects {
    type Service = Counted<S>;
    fn layer(&self, inner: S) -> Counted<S> {
        Counted {
            inner,
            count: self.0.clone(),
        }
    }
}

#[derive(Clone)]
struct Counted<S> {
    inner: S,
    count: Arc<AtomicU64>,
}

impl<S, R> tower::Service<R> for Counted<S>
where
    S: tower::Service<R>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: R) -> Self::Future {
        self.count.fetch_add(1, Ordering::SeqCst);
        Box::pin(self.inner.call(req))
    }
}

// ---- running ---------------------------------------------------------------------

fn client(combo: Combo, count: &Arc<AtomicU64>) -> reqwest::Result<reqwest::Client> {
    let mut b = reqwest::Client::builder()
        .timeout(TIMEOUT)
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(1);
    b = match combo.protocol {
        Protocol::Http11 => b.http1_only(),
        Protocol::Http2 => b.http2_prior_knowledge(),
        Protocol::Http3 => b.http3_prior_knowledge(),
    };
    if let Some(nd) = combo.tcp_nodelay {
        b = b
            .tcp_nodelay(nd)
            .connector_layer(CountConnects(count.clone()));
    }
    b.build()
}

fn request(cfg: &Config, client: &reqwest::Client, combo: Combo) -> reqwest::RequestBuilder {
    let db = |path: &str| {
        client
            .post(format!("{}{path}", cfg.db_url))
            .bearer_auth(&cfg.db_token)
            .header(header::CONTENT_TYPE, "application/json")
            .body(QUERY_BODY)
    };
    let rb = match combo.target {
        Target::DbQuery => db("/v3/pipeline"),
        Target::DbNotFound => db("/probe-not-found"),
        Target::CdnStatic => client.get(cfg.control_url.as_deref().unwrap_or_default()),
    };
    match combo.protocol {
        Protocol::Http11 => rb.version(Version::HTTP_11),
        Protocol::Http2 => rb.version(Version::HTTP_2),
        Protocol::Http3 => rb.version(Version::HTTP_3),
    }
}

async fn run_combo(cfg: &Config, combo: Combo, n: u32) -> CombinationReport {
    let count = Arc::new(AtomicU64::new(0));
    let mut requests = Vec::new();
    let mut stopped = None;
    let client = match client(combo, &count) {
        Ok(c) => Some(c),
        Err(e) => {
            requests.push(failed(0, now(), format!("client: {e}")));
            None
        }
    };
    if let Some(client) = client {
        for i in 0..n {
            if i > 0 && combo.pause_ms > 0 {
                tokio::time::sleep(Duration::from_millis(combo.pause_ms)).await;
            }
            requests.push(one(cfg, &client, combo, i, &count).await);
            let failing = requests
                .iter()
                .rev()
                .take_while(|r| r.status.is_none())
                .count();
            if failing >= GIVE_UP_AFTER {
                stopped = Some(format!(
                    "stopped after {GIVE_UP_AFTER} failed requests in a row"
                ));
                break;
            }
        }
    }
    let opened = combo.tcp_nodelay.map(|_| count.load(Ordering::SeqCst));
    CombinationReport {
        target: combo.target,
        protocol: combo.protocol,
        tcp_nodelay: combo.tcp_nodelay,
        pause_ms: combo.pause_ms,
        stopped,
        summary: summarize(&requests, opened),
        requests,
    }
}

/// An error with its causes: reqwest's own message alone is often just
/// "error sending request".
fn chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        out.push_str(": ");
        out.push_str(&c.to_string());
        cause = c.source();
    }
    out
}

fn failed(i: u32, started_at: String, error: String) -> RequestReport {
    RequestReport {
        i,
        started_at,
        headers_ms: None,
        total_ms: None,
        status: None,
        http_version: None,
        new_connection: None,
        remote_addr: None,
        server: None,
        cdn_requestid: None,
        cdn_cache: None,
        server_timing: None,
        error: Some(error),
    }
}

async fn one(
    cfg: &Config,
    client: &reqwest::Client,
    combo: Combo,
    i: u32,
    count: &Arc<AtomicU64>,
) -> RequestReport {
    let before = count.load(Ordering::SeqCst);
    let started_at = now();
    let t = Instant::now();
    let resp = match request(cfg, client, combo).send().await {
        Ok(r) => r,
        // Without the URL: a reqwest error prints it, and it names the database.
        Err(e) => return failed(i, started_at, chain(&e.without_url())),
    };
    let headers_ms = ms(t.elapsed());
    let h = |name: &str| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let (server, cdn_requestid, cdn_cache, server_timing) = (
        h("server"),
        h("cdn-requestid"),
        h("cdn-cache"),
        h("server-timing"),
    );
    let status = resp.status().as_u16();
    let http_version = format!("{:?}", resp.version());
    let remote_addr = resp.remote_addr().map(|a| a.to_string());
    let body = resp.bytes().await;
    let total_ms = ms(t.elapsed());
    RequestReport {
        i,
        started_at,
        headers_ms: Some(headers_ms),
        total_ms: body.is_ok().then_some(total_ms),
        status: Some(status),
        http_version: Some(http_version),
        new_connection: combo
            .tcp_nodelay
            .map(|_| count.load(Ordering::SeqCst) > before),
        remote_addr,
        server,
        cdn_requestid,
        cdn_cache,
        server_timing,
        error: body
            .err()
            .map(|e| format!("body: {}", chain(&e.without_url()))),
    }
}

async fn dns(host: &str) -> Dns {
    let t = Instant::now();
    match tokio::net::lookup_host((host, 443)).await {
        Ok(a) => Dns {
            lookup_ms: ms(t.elapsed()),
            addresses: a.map(|a| a.ip().to_string()).collect(),
            error: None,
        },
        Err(e) => Dns {
            lookup_ms: ms(t.elapsed()),
            addresses: vec![],
            error: Some(e.to_string()),
        },
    }
}

async fn egress() -> Option<String> {
    let r = reqwest::Client::new()
        .get("https://www.cloudflare.com/cdn-cgi/trace")
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .ok()?;
    let t = r.text().await.ok()?;
    let keep: Vec<&str> = t
        .lines()
        .filter(|l| l.starts_with("colo=") || l.starts_with("loc="))
        .collect();
    Some(keep.join(" "))
}

async fn run(cfg: &Config, plan: Plan) -> Report {
    let started_at = now();
    let mut hosts = BTreeMap::new();
    for c in &plan.combos {
        if let Some(h) = cfg.host(c.target) {
            hosts.entry(c.target).or_insert(h);
        }
    }
    let mut dns_map = BTreeMap::new();
    for (target, host) in hosts {
        let key = serde_json::to_value(target)
            .ok()
            .and_then(|v| v.as_str().map(str::to_string));
        dns_map.insert(key.unwrap_or_default(), dns(&host).await);
    }
    let probe = ProbeInfo {
        name: "bunny-db-probe",
        version: VERSION,
        commit: COMMIT.filter(|c| !c.is_empty()),
        hostname: std::env::var("HOSTNAME").ok(),
        egress: egress().await,
        slow_threshold_ms: SLOW_MS,
    };
    let mut combinations = Vec::new();
    for &combo in &plan.combos {
        combinations.push(run_combo(cfg, combo, plan.requests).await);
    }
    Report {
        probe,
        started_at,
        finished_at: now(),
        requests_per_combination: plan.requests,
        dns: dns_map,
        combinations,
    }
}

// ---- HTTP -------------------------------------------------------------------------

struct AppState {
    cfg: Config,
    /// One run at a time, so runs do not disturb each other's timings.
    busy: tokio::sync::Mutex<()>,
}

fn error(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(serde_json::json!({ "error": msg.into() }))).into_response()
}

async fn run_handler(State(st): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    let expected = format!("Bearer {}", st.cfg.probe_token);
    let given = headers
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if given != expected.as_bytes() {
        return error(StatusCode::UNAUTHORIZED, "missing or wrong bearer token");
    }
    let req: RunRequest = if body.iter().all(u8::is_ascii_whitespace) {
        RunRequest::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(r) => r,
            Err(e) => return error(StatusCode::BAD_REQUEST, format!("body: {e}")),
        }
    };
    let plan = match plan(&st.cfg, req) {
        Ok(p) => p,
        Err(e) => return error(StatusCode::BAD_REQUEST, e),
    };
    let Ok(_guard) = st.busy.try_lock() else {
        return error(StatusCode::CONFLICT, "another run is in progress");
    };
    Json(run(&st.cfg, plan).await).into_response()
}

#[tokio::main]
async fn main() {
    let cfg = Config::from_env();
    let st = Arc::new(AppState {
        cfg,
        busy: tokio::sync::Mutex::new(()),
    });
    let app = Router::new()
        .route(
            "/",
            get(|| async { "bunny-db-probe: POST /run (see the README)\n" }),
        )
        .route("/health", get(|| async { "ok" }))
        .route("/healthz", get(|| async { StatusCode::NO_CONTENT }))
        .route("/run", post(run_handler))
        .with_state(st);
    let port = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080u16);
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port))
        .await
        .unwrap();
    println!("bunny-db-probe {VERSION} listening on {port}");
    axum::serve(listener, app).await.unwrap();
}
