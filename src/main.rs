//! Experimental Rust implementation of the Strimzi Kafka Bridge HTTP API.

mod admin;
mod config;
mod consumer;
mod http;
mod jaas;
mod jmx_exporter;
mod json;
mod kafka;
mod kafka_metrics;
mod kerberos;
mod kubernetes;
mod logging;
mod metrics;
mod oauth;
mod openssl;
mod producer;
mod records;
mod schema;
mod stores;
mod telemetry;
mod tls;

use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::connect_info::Connected;
use axum::serve::{IncomingStream, Listener};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::config::Config;
use crate::http::{App, Connection, PlainListener};

/// Time given to requests in progress when stopping. Pods are killed 30 seconds after the signal by default.
const DRAIN: Duration = Duration::from_secs(10);

fn main() -> ExitCode {
    let path = config_path(std::env::args().skip(1));
    let format = tracing_subscriber::fmt::layer().with_target(false).with_ansi(std::io::stdout().is_terminal());
    // RUST_LOG, for development, replaces the levels of the Log4j configuration.
    let warnings = match EnvFilter::try_from_default_env() {
        Ok(filter) => {
            tracing_subscriber::registry().with(format.with_filter(filter)).init();
            Vec::new()
        }
        Err(_) => {
            let warnings = logging::init(path.as_deref());
            tracing_subscriber::registry().with(format.with_filter(logging::Log4j)).init();
            warnings
        }
    };
    for w in warnings {
        tracing::warn!("{w}");
    }
    match run(path) {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            tracing::error!("Error starting the bridge: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Runs the bridge until a signal stops it. Returns the exit code of the JVM for that signal (128 + its number).
fn run(path: Option<PathBuf>) -> Result<u8, String> {
    tracing::info!("Kafka Bridge RS {} is starting", env!("CARGO_PKG_VERSION"));
    let path = path.ok_or("usage: kafka-bridge-rs --config-file <path>")?;
    let env = std::env::vars_os().filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)));
    let config = Config::load(&path, env)?;
    let mut kafka_clients = vec![("admin.", &config.kafka_admin)];
    if config.producer_enabled {
        kafka_clients.push(("producer.", &config.kafka_producer));
    }
    if config.consumer_enabled {
        kafka_clients.push(("consumer.", &config.kafka_consumer));
    }
    openssl::configure(&kafka_clients)?;
    for w in kerberos::environment(&kafka_clients) {
        tracing::warn!("{w}");
    }
    // Consumer operations block a thread each, idle ones are stopped after a few seconds.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(config.max_in_flight.clamp(16, 2048))
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(serve(config))
}

fn config_path(mut args: impl Iterator<Item = String>) -> Option<PathBuf> {
    let first = args.next()?;
    match first.strip_prefix("--config-file=") {
        Some(path) => Some(path.into()),
        None if first == "--config-file" => args.next().map(Into::into),
        None => None,
    }
}

async fn serve(config: Config) -> Result<u8, String> {
    let tracer = if config.tracing { telemetry::init() } else { None };
    let bind = |port: u16| {
        let address = format!("{}:{port}", config.host);
        async move { TcpListener::bind(&address).await.map_err(|e| format!("cannot listen on {address}: {e}")) }
    };
    let api = bind(config.port).await?;
    let management = bind(config.management_port).await?;
    tracing::info!(
        "HTTP Bridge listening on port {}, management endpoints on port {}",
        config.port,
        config.management_port
    );

    let tls = config.tls.clone();
    let app = Arc::new(App::new(config)?);
    let (stop, stopping) = watch::channel(());
    let api_router = http::router(app.clone(), false);
    let mut servers = tokio::task::JoinSet::new();
    match &tls {
        Some(tls) => servers.spawn(listen(tls::TlsListener::new(api, tls)?, api_router, stopping.clone())),
        None => servers.spawn(listen(PlainListener(api), api_router, stopping.clone())),
    };
    servers.spawn(listen(PlainListener(management), http::router(app.clone(), true), stopping));
    tokio::spawn(app.clone().close_idle_consumers());

    // The JVM runs its shutdown hooks on these signals, then exits with 128 + the signal number.
    let mut terminate = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|e| e.to_string())?;
    let mut hangup = signal(SignalKind::hangup()).map_err(|e| e.to_string())?;
    let code = tokio::select! {
        _ = terminate.recv() => 143,
        _ = interrupt.recv() => 130,
        _ = hangup.recv() => 129,
        Some(result) = servers.join_next() => return Err(format!("a server stopped unexpectedly: {result:?}")),
    };

    tracing::info!("Stopping, waiting for requests in progress");
    drop(stop);
    let drained = tokio::time::timeout(DRAIN, async { while servers.join_next().await.is_some() {} }).await;
    if drained.is_err() {
        tracing::warn!("Requests still in progress after {DRAIN:?} are dropped");
    }
    app.shutdown().await;
    if let Some(tracer) = tracer
        && let Err(e) = tracer.shutdown()
    {
        tracing::warn!("Cannot flush traces: {e}");
    }
    tracing::info!("HTTP bridge has been shut down");
    Ok(code)
}

async fn listen<L>(listener: L, router: Router, mut stopping: watch::Receiver<()>) -> std::io::Result<()>
where
    L: Listener<Addr: std::fmt::Debug>,
    Connection: for<'a> Connected<IncomingStream<'a, L>>,
{
    axum::serve(listener, router.into_make_service_with_connect_info::<Connection>())
        .with_graceful_shutdown(async move {
            // Fails when the sender is dropped, which is the signal to stop.
            let _ = stopping.changed().await;
        })
        .await
}
