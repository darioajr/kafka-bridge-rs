//! Log levels from the Log4j 2 configuration of the Java bridge: per logger, with the Java logger names, and reloaded
//! when the file changes if it sets `monitorInterval`, as Log4j does. The Strimzi operator writes this file from the
//! `logging` of the KafkaBridge resource and adds `monitorInterval`, so level changes apply without a restart.

use std::borrow::Cow;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Level, Metadata};
use tracing_subscriber::layer::{Context, Filter};

/// The configuration file of the Java bridge image, used when none is given.
const DEFAULT: &str = "\
rootLogger.level = INFO
logger.bridge.name = io.strimzi.kafka.bridge
logger.bridge.level = INFO
logger.healthy.name = http.openapi.operation.healthy
logger.healthy.level = WARN
logger.ready.name = http.openapi.operation.ready
logger.ready.level = WARN
logger.metrics.name = http.openapi.operation.metrics
logger.metrics.level = WARN
logger.vertx.name = io.vertx.ext.web.openapi.router.impl.RouterBuilderImpl
logger.vertx.level = ERROR
";

/// Target of the request and response lines; the logger is this followed by the operation ID.
pub const OPERATION: &str = "http.openapi.operation";

#[derive(Debug, PartialEq)]
pub struct Levels {
    root: LevelFilter,
    /// Logger names with their levels, longest first.
    loggers: Vec<(String, LevelFilter)>,
    /// How often the file is checked for changes.
    monitor: Option<Duration>,
}

impl Levels {
    /// Reads the properties format of Log4j 2. Problems are returned as warnings, as Log4j reports them on its status
    /// logger and goes on.
    pub fn parse(text: &str) -> (Levels, Vec<String>) {
        let p = crate::config::parse_properties(text);
        let mut warnings = Vec::new();
        let mut level = |key: &str, value: &str| -> Option<LevelFilter> {
            // `rootLogger = INFO, STDOUT` names the level first.
            let name = value.split(',').next().unwrap_or_default().trim();
            let found = parse_level(name);
            if found.is_none() {
                warnings.push(format!("Invalid level '{name}' in {key}"));
            }
            found
        };
        let root = p
            .get("rootLogger.level")
            .map(|v| level("rootLogger.level", v))
            .or_else(|| p.get("rootLogger").map(|v| level("rootLogger", v)))
            .flatten()
            // The level of Log4j's root logger when the file sets none.
            .unwrap_or(LevelFilter::ERROR);
        let mut loggers = Vec::new();
        for (key, name) in p.iter().filter(|(k, _)| k.starts_with("logger.") && k.ends_with(".name")) {
            let id = &key["logger.".len()..key.len() - ".name".len()];
            let configured = p
                .get(&format!("logger.{id}.level"))
                .map(|v| (format!("logger.{id}.level"), v))
                .or_else(|| p.get(&format!("logger.{id}")).map(|v| (format!("logger.{id}"), v)));
            // A logger without a level takes that of its parent.
            if let Some(found) = configured.and_then(|(k, v)| level(&k, v)) {
                loggers.push((name.trim().to_owned(), found));
            }
        }
        loggers.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));
        let monitor = p
            .get("monitorInterval")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|s| *s > 0)
            .map(Duration::from_secs);
        (Levels { root, loggers, monitor }, warnings)
    }

    /// Level of a logger: that of the closest configured ancestor, as in Log4j.
    fn level(&self, logger: &str) -> LevelFilter {
        self.loggers
            .iter()
            .find(|(name, _)| {
                logger.starts_with(name.as_str())
                    && (logger.len() == name.len() || logger.as_bytes()[name.len()] == b'.')
            })
            .map_or(self.root, |(_, level)| *level)
    }

    fn max(&self) -> LevelFilter {
        self.loggers.iter().map(|(_, l)| *l).fold(self.root, std::cmp::max)
    }
}

fn parse_level(name: &str) -> Option<LevelFilter> {
    Some(match name.to_ascii_uppercase().as_str() {
        // Nothing here logs at FATAL.
        "OFF" | "FATAL" => LevelFilter::OFF,
        "ERROR" => LevelFilter::ERROR,
        "WARN" => LevelFilter::WARN,
        "INFO" => LevelFilter::INFO,
        "DEBUG" => LevelFilter::DEBUG,
        "TRACE" | "ALL" => LevelFilter::TRACE,
        _ => return None,
    })
}

/// The Java logger whose level applies to events of a tracing target.
pub fn java_logger(target: &str) -> Cow<'_, str> {
    const MODULES: &[(&str, &str)] = &[
        ("kafka_bridge_rs::main", "io.strimzi.kafka.bridge.Application"),
        ("kafka_bridge_rs::config", "io.strimzi.kafka.bridge.config.ConfigRetriever"),
        ("kafka_bridge_rs::http", "io.strimzi.kafka.bridge.http.HttpBridge"),
        ("kafka_bridge_rs::tls", "io.strimzi.kafka.bridge.http.HttpBridge"),
        ("kafka_bridge_rs::consumer", "io.strimzi.kafka.bridge.http.HttpSinkBridgeEndpoint"),
        ("kafka_bridge_rs::producer", "io.strimzi.kafka.bridge.http.HttpSourceBridgeEndpoint"),
        ("kafka_bridge_rs::admin", "io.strimzi.kafka.bridge.http.HttpAdminBridgeEndpoint"),
        ("kafka_bridge_rs::metrics", "io.strimzi.kafka.bridge.metrics.MetricsReporter"),
        ("kafka_bridge_rs::telemetry", "io.strimzi.kafka.bridge.tracing.TracingUtil"),
        ("kafka_bridge_rs::kubernetes", "io.strimzi.kafka.KubernetesConfigProvider"),
        ("kafka_bridge_rs::kafka", "org.apache.kafka.clients"),
        ("kafka_bridge_rs::openssl", "org.apache.kafka.common.security.ssl.DefaultSslEngineFactory"),
        ("kafka_bridge_rs::stores", "org.apache.kafka.common.security.ssl.DefaultSslEngineFactory"),
        ("kafka_bridge_rs::jaas", "org.apache.kafka.common.security.JaasContext"),
        ("kafka_bridge_rs::oauth::strimzi", "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler"),
        ("kafka_bridge_rs::oauth::http", "io.strimzi.kafka.oauth.common.HttpUtil"),
        (
            "kafka_bridge_rs::oauth::native",
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler",
        ),
        (
            "kafka_bridge_rs::oauth",
            "org.apache.kafka.common.security.oauthbearer.internals.expiring.ExpiringCredentialRefreshingLogin",
        ),
        ("kafka_bridge_rs", "io.strimzi.kafka.bridge"),
        // librdkafka and its bindings stand for the Kafka client.
        ("librdkafka", "org.apache.kafka.clients.NetworkClient"),
        ("rdkafka", "org.apache.kafka.clients"),
        // The HTTP and TLS stacks stand for Vert.x and Netty.
        ("hyper", "io.vertx.core.http"),
        ("h2", "io.vertx.core.http"),
        ("axum", "io.vertx.ext.web"),
        ("tower", "io.vertx.ext.web"),
        ("rustls", "io.netty.handler.ssl"),
        ("tokio_rustls", "io.netty.handler.ssl"),
        ("opentelemetry", "io.opentelemetry"),
    ];
    if target.starts_with(OPERATION) {
        return Cow::Borrowed(target);
    }
    let module = |prefix: &str| {
        target.starts_with(prefix) && (target.len() == prefix.len() || target[prefix.len()..].starts_with("::"))
    };
    MODULES
        .iter()
        .find(|(prefix, _)| module(prefix))
        .map_or_else(|| Cow::Owned(target.replace("::", ".")), |(_, logger)| Cow::Borrowed(*logger))
}

static LEVELS: RwLock<Option<Arc<Levels>>> = RwLock::new(None);

fn current() -> Arc<Levels> {
    let levels = LEVELS.read().unwrap_or_else(std::sync::PoisonError::into_inner);
    levels.clone().unwrap_or_else(|| Arc::new(Levels::parse(DEFAULT).0))
}

fn install(levels: Levels) {
    *LEVELS.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::new(levels));
    // Callsites keep whether they are enabled; they ask again.
    tracing::callsite::rebuild_interest_cache();
}

/// Filters events with the levels of their Java loggers.
pub struct Log4j;

impl Log4j {
    fn allowed(meta: &Metadata<'_>) -> bool {
        let levels = current();
        let level: &Level = meta.level();
        level <= &levels.level(&java_logger(meta.target()))
    }
}

impl<S> Filter<S> for Log4j {
    fn enabled(&self, meta: &Metadata<'_>, _: &Context<'_, S>) -> bool {
        Self::allowed(meta)
    }

    fn callsite_enabled(&self, meta: &'static Metadata<'static>) -> Interest {
        if Self::allowed(meta) { Interest::always() } else { Interest::never() }
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(current().max())
    }
}

/// The Log4j 2 file of the bridge: as the Java start script and the JVM would find it, else the one the Strimzi
/// operator mounts next to the bridge configuration. `None` means the configuration of the Java bridge image.
fn location(config_file: Option<&Path>) -> Option<PathBuf> {
    let from_opts = std::env::var("KAFKA_BRIDGE_LOG4J_OPTS").ok().and_then(|opts| {
        opts.split_whitespace()
            .filter_map(|o| o.strip_prefix("-Dlog4j2.configurationFile="))
            .next_back()
            .map(str::to_owned)
    });
    if let Some(value) = from_opts.or_else(|| crate::jaas::system_property("log4j2.configurationFile")) {
        // The first of a list; `file:` URLs and plain paths.
        let first = value.split(',').next().unwrap_or_default().trim();
        let path = first.strip_prefix("file:").map_or(first, |p| p.strip_prefix("//").unwrap_or(p));
        return Some(PathBuf::from(path));
    }
    let sibling = config_file?.with_file_name("log4j2.properties");
    sibling.exists().then_some(sibling)
}

/// Loads the levels and starts watching the file. Returns the warnings to log once logging is set up.
pub fn init(config_file: Option<&Path>) -> Vec<String> {
    let Some(path) = location(config_file) else {
        install(Levels::parse(DEFAULT).0);
        return Vec::new();
    };
    let Ok(text) = std::fs::read_to_string(&path) else {
        // Log4j falls back to its default configuration: errors only.
        install(Levels { root: LevelFilter::ERROR, loggers: Vec::new(), monitor: None });
        return vec![format!("Cannot read the logging configuration {}, only errors are logged", path.display())];
    };
    let (levels, warnings) = Levels::parse(&text);
    if let Some(interval) = levels.monitor {
        let path = path.clone();
        std::thread::Builder::new().name("log4j-monitor".into()).spawn(move || monitor(&path, text, interval)).ok();
    }
    install(levels);
    warnings
}

/// Applies changes of the file, checked every `interval`; a later `monitorInterval` applies from the next check.
fn monitor(path: &Path, mut seen: String, mut interval: Duration) {
    loop {
        std::thread::sleep(interval);
        // A file that cannot be read keeps the levels in use, as in Log4j.
        let Ok(text) = std::fs::read_to_string(path) else { continue };
        if text == seen {
            continue;
        }
        let (levels, warnings) = Levels::parse(&text);
        for w in warnings {
            tracing::warn!("{w}");
        }
        interval = levels.monitor.unwrap_or(interval);
        install(levels);
        tracing::info!("Logging configuration {} reloaded", path.display());
        seen = text;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_of_loggers() {
        let (l, warnings) = Levels::parse(
            "rootLogger = WARN, STDOUT\nlogger.b.name = io.strimzi.kafka.bridge\nlogger.b.level = debug\n\
             logger.h.name = io.strimzi.kafka.bridge.http.HttpBridge\nlogger.h.level = ERROR\n\
             logger.s.name = http.openapi.operation.send\nlogger.s = OFF, STDOUT\n\
             logger.x.name = org.apache.kafka\nlogger.x.level = nonsense\nmonitorInterval = 30\n",
        );
        assert_eq!(warnings, ["Invalid level 'nonsense' in logger.x.level"]);
        assert_eq!(l.root, LevelFilter::WARN);
        assert_eq!(l.monitor, Some(Duration::from_secs(30)));
        assert_eq!(l.level("io.strimzi.kafka.bridge.http.HttpSinkBridgeEndpoint"), LevelFilter::DEBUG);
        assert_eq!(l.level("io.strimzi.kafka.bridge.http.HttpBridge"), LevelFilter::ERROR);
        assert_eq!(l.level("io.strimzi.kafka.bridgeX"), LevelFilter::WARN);
        assert_eq!(l.level("http.openapi.operation.send"), LevelFilter::OFF);
        assert_eq!(l.level("http.openapi.operation.sendToPartition"), LevelFilter::WARN);
        assert_eq!(l.level("org.apache.kafka.clients"), LevelFilter::WARN);
        assert_eq!(l.max(), LevelFilter::DEBUG);
        assert_eq!(Levels::parse("").0.root, LevelFilter::ERROR);
        let (d, _) = Levels::parse(DEFAULT);
        assert_eq!(d.level("http.openapi.operation.healthy"), LevelFilter::WARN);
        assert_eq!(d.level("http.openapi.operation.send"), LevelFilter::INFO);
        assert_eq!(d.monitor, None);
    }

    #[test]
    fn logger_names() {
        assert_eq!(java_logger("kafka_bridge_rs::consumer"), "io.strimzi.kafka.bridge.http.HttpSinkBridgeEndpoint");
        assert_eq!(java_logger("kafka_bridge_rs::oauth"), java_logger("kafka_bridge_rs::oauth"));
        assert!(java_logger("kafka_bridge_rs::oauth::strimzi").starts_with("io.strimzi.kafka.oauth"));
        assert_eq!(java_logger("kafka_bridge_rs::records"), "io.strimzi.kafka.bridge");
        assert_eq!(java_logger("http.openapi.operation.poll"), "http.openapi.operation.poll");
        assert_eq!(java_logger("librdkafka"), "org.apache.kafka.clients.NetworkClient");
        assert_eq!(java_logger("hyper_util::client"), "hyper_util.client");
        assert_eq!(java_logger("hyper::proto"), "io.vertx.core.http");
    }
}
