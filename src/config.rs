//! Bridge configuration: the same properties file as the Java bridge, overridden by environment variables.

use std::collections::BTreeMap;
use std::path::Path;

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
    pub metrics: bool,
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
        resolve_providers(&mut p)?;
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
            None => false,
            Some("jmxPrometheusExporter" | "strimziMetricsReporter") => true,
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
            tracing: match get("bridge.tracing") {
                Some("opentelemetry") => true,
                Some(other) => {
                    tracing::warn!("Tracing with {other} is not supported/valid");
                    false
                }
                None => false,
            },
            kafka_producer: kafka_scope(&p, "producer."),
            kafka_consumer: kafka_scope(&p, "consumer."),
            kafka_admin: kafka_scope(&p, "admin."),
        })
    }
}

/// `kafka.*` settings overlaid with `kafka.<scope>*` ones.
fn kafka_scope(p: &Props, scope: &str) -> Props {
    let kafka = || p.iter().filter_map(|(k, v)| k.strip_prefix("kafka.").map(|k| (k, v)));
    let common = kafka()
        .filter(|(k, _)| !["producer.", "consumer.", "admin.", "config.providers"].iter().any(|s| k.starts_with(s)));
    let scoped = kafka().filter_map(|(k, v)| k.strip_prefix(scope).map(|k| (k, v)));
    common.chain(scoped).map(|(k, v)| (k.to_owned(), v.clone())).collect()
}

/// Expands `${provider:path:key}` in Kafka settings. These are the Kafka config providers the Strimzi operator relies
/// on; only environment, properties-file and directory providers exist outside the JVM.
fn resolve_providers(p: &mut Props) -> Result<(), String> {
    let Some(names) = p.get("kafka.config.providers").cloned() else { return Ok(()) };
    let classes: BTreeMap<String, String> = names
        .split(',')
        .map(str::trim)
        .filter_map(|n| p.get(&format!("kafka.config.providers.{n}.class")).map(|c| (n.to_owned(), c.clone())))
        .collect();
    for (key, value) in p.iter_mut().filter(|(k, _)| k.starts_with("kafka.")) {
        let mut out = String::new();
        let mut rest = value.as_str();
        while let Some((before, after)) = rest.split_once("${") {
            let Some((reference, tail)) = after.split_once('}') else { break };
            out.push_str(before);
            let (name, argument) = reference.split_once(':').unwrap_or((reference, ""));
            match classes.get(name) {
                Some(class) => out.push_str(&provide(class, argument).map_err(|e| format!("{key}: {e}"))?),
                None => out.push_str(&format!("${{{reference}}}")),
            }
            rest = tail;
        }
        out.push_str(rest);
        *value = out;
    }
    Ok(())
}

fn provide(class: &str, argument: &str) -> Result<String, String> {
    let read = |path: &Path| std::fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()));
    let (path, key) = argument.rsplit_once(':').unwrap_or(("", argument));
    match class.rsplit('.').next().unwrap_or(class) {
        "EnvVarConfigProvider" => std::env::var(key).map_err(|_| format!("environment variable {key} is not set")),
        "DirectoryConfigProvider" => read(&Path::new(path).join(key)),
        "FileConfigProvider" => {
            parse_properties(&read(Path::new(path))?).remove(key).ok_or(format!("no key {key} in {path}"))
        }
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
    // Refuse restrictions that would not be applied rather than serve something weaker than configured.
    for unsupported in ["enabled.cipher.suites", "named.groups"] {
        if get(unsupported).is_some() {
            return Err(format!("http.ssl.{unsupported} is not supported"));
        }
    }
    let protocols = get("enabled.protocols").map_or("TLSv1.2,TLSv1.3", String::as_str);
    let enabled = |v: &str| protocols.split(',').any(|x| x.trim() == v);
    let (tls12, tls13) = (enabled("TLSv1.2"), enabled("TLSv1.3"));
    if !tls12 && !tls13 {
        return Err(format!("http.ssl.enabled.protocols: none of '{protocols}' is supported"));
    }
    Ok(Tls { cert_pem, key_pem, tls12, tls13 })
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
    fn invalid_values_are_rejected() {
        for bad in
            ["http.port=99999", "http.port=x", "bridge.metrics=foo", "bridge.producer.mode=foo", "http.ssl.enable=true"]
        {
            assert!(Config::from_props(props(bad)).is_err(), "{bad}");
        }
    }
}
