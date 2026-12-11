mod admin;
mod budget;
mod config;
mod headers;
mod pool;
mod pricing;
mod proxy;
mod store;
mod tee;

use anyhow::{Context, Result};
use axum::response::{Html, IntoResponse, Redirect};
use axum::routing::get;
use axum::Router;
use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

const UI_HTML: &str = include_str!("../ui/index.html");
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub struct AppState {
    pub cfg: config::Config,
    pub admin_token: String,
    pub pricing: pricing::Pricing,
    pub store: Arc<store::Store>,
    pub pool: Arc<pool::Pool>,
    pub http: reqwest::Client,
    pub upstream: String,
    /// Header forwarding rules; editable from the web UI.
    pub headers: headers::HeaderRules,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0)
}

/// The admin token from the config, or one generated on first start and kept in the database.
fn admin_token(cfg: &config::Config, store: &store::Store) -> Result<String> {
    if let Some(t) = cfg.admin_token.as_deref().filter(|t| !t.is_empty()) {
        return Ok(t.to_string());
    }
    if let Some(t) = store.get_setting("admin_token")? {
        tracing::info!("admin token: stored in the database (set admin_token in the config to choose your own)");
        return Ok(t);
    }
    let t = format!("ckr-admin-{}", uuid::Uuid::new_v4().simple());
    store.put_setting("admin_token", &t)?;
    tracing::warn!("generated admin token for the web UI (shown once, stored in the database): {t}");
    Ok(t)
}

/// `claude-key-router healthcheck`: exit 0 if `GET /health` on the local listener answers 200.
/// For container health checks in images that have no shell or curl.
fn healthcheck() -> i32 {
    use std::io::{Read, Write};
    let listen = std::env::var("CKR_LISTEN").unwrap_or_else(|_| "127.0.0.1:8787".into());
    let port = listen.rsplit(':').next().unwrap_or("8787");
    let addr = format!("127.0.0.1:{port}");
    let timeout = Duration::from_secs(3);
    let probe = || -> std::io::Result<bool> {
        let sock = addr.parse().map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        let mut s = std::net::TcpStream::connect_timeout(&sock, timeout)?;
        s.set_read_timeout(Some(timeout))?;
        s.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut buf = [0u8; 64];
        let n = s.read(&mut buf)?;
        Ok(buf[..n].starts_with(b"HTTP/1.1 200"))
    };
    match probe() {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(e) => {
            eprintln!("healthcheck: {addr}: {e}");
            1
        }
    }
}

/// How long in-flight requests get to finish after a shutdown signal. Below Docker's default
/// 10-second stop timeout, so usage is flushed before the container is killed.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(8);

/// Ctrl+C, or SIGTERM (what `docker stop` and most service managers send).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                tracing::warn!("cannot listen for SIGTERM: {e}");
                std::future::pending::<()>().await
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let arg = std::env::args().nth(1);
    match arg.as_deref() {
        Some("healthcheck") => std::process::exit(healthcheck()),
        Some("--version" | "-V" | "version") => {
            println!("claude-key-router {VERSION}");
            return Ok(());
        }
        _ => {}
    }
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().context("starting the async runtime")?;
    let result = rt.block_on(run(arg));
    // Requests still running past the grace period are dropped here; streams record what was
    // billed so far as they drop, so the store is flushed only after this.
    rt.shutdown_timeout(Duration::from_secs(1));
    let store = result?;
    store.shutdown();
    Ok(())
}

/// Run the proxy until a shutdown signal. Returns the store, still open, for a final flush.
async fn run(arg: Option<String>) -> Result<Arc<store::Store>> {
    let path = arg.or_else(|| std::env::var("CKR_CONFIG").ok().filter(|v| !v.is_empty()));
    let cfg = config::Config::load(path.as_deref())?;
    let seed_keys = cfg.seed_keys()?;
    let seed_clients = cfg.seed_clients()?;
    let pricing = pricing::Pricing::load(cfg.pricing_file.as_deref())?;
    let store = Arc::new(store::Store::open(&cfg.database)?);
    let admin_token = admin_token(&cfg, &store)?;
    match store.reprice_unpriced(&pricing) {
        Ok(0) => {}
        Ok(n) => tracing::info!("priced {n} earlier requests whose model is now in the price table"),
        Err(e) => tracing::warn!("could not price earlier unpriced requests: {e:#}"),
    }
    let pool = Arc::new(pool::Pool::new(&cfg, seed_keys, seed_clients, store.clone())?);
    {
        let pool = pool.clone();
        store.start_writer(Box::new(move |row| pool.on_insert(row)))?;
    }

    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(cfg.routing.connect_timeout_secs))
        .read_timeout(Duration::from_secs(cfg.routing.read_timeout_secs))
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("building HTTP client")?;

    let listen = cfg.listen.clone();
    let upstream = cfg.upstream.trim_end_matches('/').to_string();
    tracing::info!(
        "claude-key-router {VERSION}: {} upstream keys, {} clients, upstream {upstream}",
        pool.key_count(),
        pool.client_count()
    );
    let headers = headers::HeaderRules::load(cfg.headers.clone(), &store);
    let state = Arc::new(AppState { cfg, admin_token, pricing, store: store.clone(), pool, http, upstream, headers });
    tokio::spawn(admin::credit_checker(state.clone()));

    let app = Router::new()
        .route("/", get(|| async { Redirect::temporary("/ui") }))
        .route("/ui", get(|| async { ([("cache-control", "no-store")], Html(UI_HTML)).into_response() }))
        .route("/health", get(|| async { "ok" }))
        .nest("/proxy", admin::router())
        .fallback(proxy::handle)
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&listen).await.with_context(|| format!("binding {listen}"))?;
    tracing::info!("listening on http://{listen}  (web UI: http://{listen}/ui)");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = stopped.await;
        })
        .into_future();
    tokio::pin!(server);
    tokio::select! {
        r = &mut server => {
            r.context("serving")?;
            return Ok(store);
        }
        _ = shutdown_signal() => {}
    }
    tracing::info!("shutting down; waiting up to {}s for in-flight requests", SHUTDOWN_GRACE.as_secs());
    let _ = stop.send(());
    match tokio::time::timeout(SHUTDOWN_GRACE, &mut server).await {
        Ok(r) => r.context("serving")?,
        Err(_) => tracing::warn!("requests still running after {}s; closing them", SHUTDOWN_GRACE.as_secs()),
    }
    Ok(store)
}
