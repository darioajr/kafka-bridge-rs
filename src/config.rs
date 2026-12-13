//! Bridge configuration: the same properties file as the Java bridge, overridden by environment variables.

use std::collections::BTreeMap;
use std::path::Path;

use crate::kubernetes::{Kind, Resources};

pub type Props = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProducerMode {
    /// One Kafka producer for the whole bridge.
    Shared,
    /// One Kafka producer per HTTP connection, as the Java bridge does.
    PerConnection,
}

#[derive(Clone, Debug)]
pub struct Tls {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
    pub tls12: bool,
    pub tls13: bool,
    /// `http.ssl.enabled.cipher.suites`, Java names. `None` keeps the defaults of Java.
    pub cipher_suites: Option<Vec<String>>,
    /// `http.ssl.named.groups`, Java names. `None` keeps the defaults.
    pub named_groups: Option<Vec<String>>,
}

#[derive(Clone, Debug)]
pub struct Cors {
    /// `None` accepts any origin.
    pub origin: Option<fancy_regex::Regex>,
    pub methods: String,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub bridge_id: Option<String>,
    pub host: String,
    pub port: u16,
    pub management_port: u16,
    pub tls: Option<Tls>,
    pub cors: Option<Cors>,
    /// Seconds without requests after which a consumer is closed.
    pub consumer_timeout: Option<u64>,
    pub consumer_enabled: bool,
    pub producer_enabled: bool,
    pub producer_mode: ProducerMode,
    /// Kafka operations in progress before requests are answered with 503.
    pub max_in_flight: usize,
    /// How the metrics of the Kafka clients are named, when the bridge reports metrics.
    pub metrics: Option<crate::kafka_metrics::Format>,
    /// The JMX exporter configuration for `jmxPrometheusExporter`; the Java bridge's own without it.
    pub metrics_config: Option<String>,
    pub tracing: bool,
    pub kafka_producer: Props,
    pub kafka_consumer: Props,
    pub kafka_admin: Props,
}

impl Config {
    pub fn load(path: &Path, env: impl Iterator<Item = (String, String)>) -> Result<Self, String> {
        let bytes = std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let mut props = parse_properties(&String::from_utf8_lossy(&bytes));
        props.extend(env);
        Self::from_props(props)
    }

    pub fn from_props(mut p: Props) -> Result<Self, String> {
        // As the Java bridge: Strimzi's reporter, with metrics of the clients that the bridge lists by default.
        if p.get("bridge.metrics").is_some_and(|m| m == "strimziMetricsReporter")
            && !p.contains_key("kafka.metric.reporters")
        {
            tracing::info!(target: "io.strimzi.kafka.bridge.config.BridgeConfig", "Using default metrics configuration");
            for (k, v) in [
                ("kafka.metric.reporters", "io.strimzi.kafka.metrics.prometheus.ClientMetricsReporter"),
                ("kafka.prometheus.metrics.reporter.listener.enable", "false"),
                (
                    "kafka.prometheus.metrics.reporter.allowlist",
                    "kafka_consumer_consumer_metrics.*, kafka_producer_kafka_metrics_count_count, \
                     kafka_producer_producer_metrics.*",
                ),
            ] {
                p.insert(k.to_owned(), v.to_owned());
            }
        }
        let mut resources = Resources::default();
        let get = |k: &str| p.get(k).map(String::as_str);
        let flag = |k: &str, default: bool| get(k).map_or(default, |v| v.trim().eq_ignore_ascii_case("true"));
        let number = |k: &str, default: i64| match get(k) {
            Some(v) => v.trim().parse::<i64>().map_err(|_| format!("{k}: '{v}' is not a number")),
            None => Ok(default),
        };
        let port = |k: &str, default: i64| {
            number(k, default).and_then(|n| u16::try_from(n).map_err(|_| format!("{k}: {n} is not a valid port")))
        };

        let tls = if flag("http.ssl.enable", false) { Some(load_tls(&p)?) } else { None };
        let cors = if flag("http.cors.enabled", false) {
            let origin = get("http.cors.allowedOrigins").unwrap_or("*");
            Some(Cors {
                origin: if origin == "*" {
                    None
                } else {
                    Some(
                        fancy_regex::Regex::new(&format!("\\A(?:{origin})\\z"))
                            .map_err(|e| format!("http.cors.allowedOrigins: {e}"))?,
                    )
                },
                methods: get("http.cors.allowedMethods").unwrap_or("GET,POST,PUT,DELETE,OPTIONS,PATCH").to_owned(),
            })
        } else {
            None
        };
        let metrics = match get("bridge.metrics") {
            None => None,
            Some("jmxPrometheusExporter") => Some(crate::kafka_metrics::Format::Jmx),
            Some("strimziMetricsReporter") => Some(crate::kafka_metrics::Format::Reporter),
            Some(other) => return Err(format!("bridge.metrics: '{other}' is not a valid metrics type")),
        };
        let producer_mode = match get("bridge.producer.mode").unwrap_or("shared") {
            "shared" => ProducerMode::Shared,
            "per-connection" => ProducerMode::PerConnection,
            other => return Err(format!("bridge.producer.mode: '{other}' must be 'shared' or 'per-connection'")),
        };
        let cpus = std::thread::available_parallelism().map_or(1, usize::from) as i64;
        let pool = number("bridge.executor.pool.size", (cpus * 2).max(4))?;
        let queue = number("bridge.executor.queue.size", 1000)?;

        Ok(Config {
            bridge_id: get("bridge.id").map(str::to_owned),
            host: get("http.host").unwrap_or("0.0.0.0").to_owned(),
            port: port("http.port", if tls.is_some() { 8443 } else { 8080 })?,
            management_port: port("http.management.port", 8081)?,
            tls,
            cors,
            consumer_timeout: u64::try_from(number("http.timeoutSeconds", -1)?).ok(),
            consumer_enabled: flag("http.consumer.enabled", true),
            producer_enabled: flag("http.producer.enabled", true),
            producer_mode,
            max_in_flight: usize::try_from(pool.saturating_add(queue)).unwrap_or(0).max(1),
            metrics,
            metrics_config: get("bridge.metrics.exporter.config.path").map(str::to_owned),
            tracing: match get("bridge.tracing") {
                Some("opentelemetry") => true,
                Some(other) => {
                    tracing::warn!("Tracing with {other} is not supported/valid");
                    false
                }
                None => false,
            },
            kafka_producer: kafka_scope(&p, "producer.", &mut resources)?,
            kafka_consumer: kafka_scope(&p, "consumer.", &mut resources)?,
            kafka_admin: kafka_scope(&p, "admin.", &mut resources)?,
        })
    }
}

/// `kafka.*` settings overlaid with `kafka.<scope>*` ones, with references to config providers replaced. Providers
/// may be declared for all clients or, as the Strimzi operator does, for each kind of client.
fn kafka_scope(p: &Props, scope: &str, resources: &mut Resources) -> Result<Props, String> {
    let kafka = || p.iter().filter_map(|(k, v)| k.strip_prefix("kafka.").map(|k| (k, v)));
    let common = kafka().filter(|(k, _)| !["producer.", "consumer.", "admin."].iter().any(|s| k.starts_with(s)));
    let scoped = kafka().filter_map(|(k, v)| k.strip_prefix(scope).map(|k| (k, v)));
    let merged: Props = common.chain(scoped).map(|(k, v)| (k.to_owned(), v.clone())).collect();
    let (providers, mut settings): (Props, Props) =
        merged.into_iter().partition(|(k, _)| k.starts_with("config.providers"));
    for (key, value) in &mut settings {
        *value = resolve(value, &providers, resources).map_err(|e| format!("kafka.{key}: {e}"))?;
    }
    Ok(settings)
}

/// Expands `${provider:path:key}`. References to providers that are not declared stay as they are, as in Java.
fn resolve(value: &str, providers: &Props, resources: &mut Resources) -> Result<String, String> {
    let declared = providers.get("config.providers").map_or("", String::as_str);
    let mut out = String::new();
    let mut rest = value;
    while let Some((before, after)) = rest.split_once("${") {
        let Some((reference, tail)) = after.split_once('}') else { break };
        out.push_str(before);
        let (name, argument) = reference.split_once(':').unwrap_or((reference, ""));
        let option = |o: &str| providers.get(&format!("config.providers.{name}.{o}")).map(String::as_str);
        match option("class").filter(|_| declared.split(',').any(|n| n.trim() == name)) {
            Some(class) => out.push_str(&provide(class, argument, option, resources)?),
            None => out.push_str(&format!("${{{reference}}}")),
        }
        rest = tail;
    }
    out.push_str(rest);
    Ok(out)
}

fn provide<'a>(
    class: &str,
    argument: &str,
    option: impl Fn(&str) -> Option<&'a str>,
    resources: &mut Resources,
) -> Result<String, String> {
    let read = |path: &Path| {
        let real = path.canonicalize().map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let allowed = option("param.allowed.paths").is_none_or(|dirs| {
            dirs.split(',').map(|d| Path::new(d.trim())).any(|d| d.canonicalize().is_ok_and(|d| real.starts_with(d)))
        });
        if !allowed {
            return Err(format!("{} is outside of allowed.paths", path.display()));
        }
        std::fs::read_to_string(real).map_err(|e| format!("cannot read {}: {e}", path.display()))
    };
    let (path, key) = argument.rsplit_once(':').unwrap_or(("", argument));
    match class.rsplit('.').next().unwrap_or(class) {
        "EnvVarConfigProvider" => {
            if let Some(pattern) = option("param.allowlist.pattern") {
                let regex = fancy_regex::Regex::new(&format!("\\A(?:{pattern})\\z"))
                    .map_err(|e| format!("allowlist.pattern: {e}"))?;
                if !regex.is_match(key).unwrap_or(false) {
                    return Err(format!("environment variable {key} is not in allowlist.pattern"));
                }
            }
            std::env::var(key).map_err(|_| format!("environment variable {key} is not set"))
        }
        "DirectoryConfigProvider" => read(&Path::new(path).join(key)),
        "FileConfigProvider" => {
            parse_properties(&read(Path::new(path))?).remove(key).ok_or(format!("no key {key} in {path}"))
        }
        "KubernetesSecretConfigProvider" => resources.value(Kind::Secret, path, key),
        "KubernetesConfigMapConfigProvider" => resources.value(Kind::ConfigMap, path, key),
        other => Err(format!("config provider {other} is not supported")),
    }
}

fn load_tls(p: &Props) -> Result<Tls, String> {
    let get = |k: &str| p.get(&format!("http.ssl.{k}"));
    let read = |path: &String| std::fs::read(path).map_err(|e| format!("cannot read {path}: {e}"));
    let (cert_pem, key_pem) =
        match ((get("certificate.location"), get("key.location")), (get("certificate"), get("key"))) {
            ((Some(cert), Some(key)), _) => (read(cert)?, read(key)?),
            (_, (Some(cert), Some(key))) => (cert.clone().into_bytes(), key.clone().into_bytes()),
            _ => {
                return Err("http.ssl.enable needs http.ssl.certificate.location and http.ssl.key.location, \
                        or http.ssl.certificate and http.ssl.key"
                    .into());
            }
        };
    let protocols = get("enabled.protocols").map_or("TLSv1.2,TLSv1.3", String::as_str);
    let enabled = |v: &str| protocols.split(',').any(|x| x.trim() == v);
    let (tls12, tls13) = (enabled("TLSv1.2"), enabled("TLSv1.3"));
    if !tls12 && !tls13 {
        return Err(format!("http.ssl.enabled.protocols: none of '{protocols}' is supported"));
    }
    let list = |k: &str| get(k).filter(|v| !v.is_empty()).map(|v| java_split(v));
    Ok(Tls {
        cert_pem,
        key_pem,
        tls12,
        tls13,
        cipher_suites: list("enabled.cipher.suites"),
        named_groups: list("named.groups"),
    })
}

/// `String.split(",")` of Java: no trimming, trailing empty items dropped.
fn java_split(value: &str) -> Vec<String> {
    let mut items: Vec<String> = value.split(',').map(str::to_owned).collect();
    while items.last().is_some_and(String::is_empty) {
        items.pop();
    }
    items
}

/// Java `Properties.load` syntax.
pub fn parse_properties(text: &str) -> Props {
    let mut props = Props::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let mut logical = line.trim_start().to_owned();
        if logical.is_empty() || logical.starts_with(['#', '!']) {
            continue;
        }
        while logical.chars().rev().take_while(|c| *c == '\\').count() % 2 == 1 {
            logical.pop();
            match lines.next() {
                Some(next) => logical.push_str(next.trim_start()),
                None => break,
            }
        }
        let mut escaped = false;
        let split = logical
            .char_indices()
            .find(|(_, c)| {
                let hit = !escaped && (matches!(c, '=' | ':') || c.is_whitespace());
                escaped = *c == '\\' && !escaped;
                hit
            })
            .map_or(logical.len(), |(i, _)| i);
        let (key, rest) = logical.split_at(split);
        let rest = rest.trim_start();
        let value = rest.strip_prefix(['=', ':']).unwrap_or(rest).trim_start();
        props.insert(unescape(key), unescape(value));
    }
    props
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\u{c}'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                out.push(u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32).unwrap_or('\u{fffd}'));
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(text: &str) -> Props {
        parse_properties(text)
    }

    #[test]
    fn properties_syntax() {
        let p = props("# c\n! c\na=1\nb : two words \nc\\:d=x\\=y\ne one\\\n   two\nf=\nu=\\u00e9\\n\ng==x\n");
        assert_eq!(p["a"], "1");
        assert_eq!(p["b"], "two words ");
        assert_eq!(p["c:d"], "x=y");
        assert_eq!(p["e"], "onetwo");
        assert_eq!(p["f"], "");
        assert_eq!(p["u"], "é\n");
        assert_eq!(p["g"], "=x");
    }

    #[test]
    fn scopes_override_common_settings() {
        let c = Config::from_props(props("kafka.acks=all\nkafka.producer.acks=1\nkafka.consumer.x=2")).unwrap();
        assert_eq!(c.kafka_producer["acks"], "1");
        assert_eq!(c.kafka_consumer["acks"], "all");
        assert_eq!(c.kafka_consumer["x"], "2");
        assert!(!c.kafka_admin.contains_key("x"));
    }

    #[test]
    fn config_providers() {
        let dir = std::env::temp_dir().join(format!("kbrs-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("pw"), "s3cret").unwrap();
        let text = format!(
            "kafka.config.providers=d\nkafka.config.providers.d.class=org.x.DirectoryConfigProvider\n\
             kafka.sasl.jaas.config=m required password=\"${{d:{}:pw}}\";\nkafka.y=${{other:1}}",
            dir.display()
        );
        let c = Config::from_props(props(&text)).unwrap();
        assert_eq!(c.kafka_admin["sasl.jaas.config"], "m required password=\"s3cret\";");
        assert_eq!(c.kafka_admin["y"], "${other:1}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn operator_style_providers() {
        let text = "kafka.bootstrap.servers=b:9092\nkafka.sasl.jaas.config=x password=\"${e:PATH}\";\n\
                    kafka.admin.config.providers=e,f\nkafka.admin.config.providers.e.class=o.EnvVarConfigProvider\n\
                    kafka.admin.config.providers.e.param.allowlist.pattern=.*\n\
                    kafka.admin.config.providers.f.class=o.FileConfigProvider\n\
                    kafka.admin.config.providers.f.param.allowed.paths=/nonexistent\n";
        let c = Config::from_props(props(text)).unwrap();
        let path = std::env::var("PATH").unwrap();
        assert_eq!(c.kafka_admin["sasl.jaas.config"], format!("x password=\"{path}\";"));
        assert_eq!(c.kafka_producer["sasl.jaas.config"], "x password=\"${e:PATH}\";");
        assert!(!c.kafka_admin.keys().any(|k| k.starts_with("config.providers")));
        for bad in [
            "kafka.admin.x=${f:/etc/hosts:k}",
            "kafka.admin.config.providers.e.param.allowlist.pattern=HOME\nkafka.admin.x=${e:PATH}",
        ] {
            assert!(Config::from_props(props(&format!("{text}{bad}"))).is_err(), "{bad}");
        }
    }

    #[test]
    fn invalid_values_are_rejected() {
        for bad in
            ["http.port=99999", "http.port=x", "bridge.metrics=foo", "bridge.producer.mode=foo", "http.ssl.enable=true"]
        {
            assert!(Config::from_props(props(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn strimzi_reporter_defaults() {
        let props = |extra: &[(&str, &str)]| -> Props {
            [("bridge.metrics", "strimziMetricsReporter"), ("kafka.bootstrap.servers", "k:9092")]
                .iter()
                .chain(extra)
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        let c = Config::from_props(props(&[])).unwrap();
        assert!(c.kafka_producer["metric.reporters"].ends_with("ClientMetricsReporter"));
        assert!(
            c.kafka_admin["prometheus.metrics.reporter.allowlist"].starts_with("kafka_consumer_consumer_metrics.*, ")
        );
        // A reporter of its own keeps the allow list of the reporter.
        let c = Config::from_props(props(&[("kafka.metric.reporters", "x")])).unwrap();
        assert!(!c.kafka_producer.contains_key("prometheus.metrics.reporter.allowlist"));
    }
}
