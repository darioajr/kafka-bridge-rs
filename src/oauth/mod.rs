//! SASL/OAUTHBEARER for the Kafka clients, with the login callback handlers that the Java bridge offers.
//!
//! librdkafka asks applications for tokens through events on a client's main queue, which only polling serves; the
//! admin client and idle consumers are not polled. The bridge therefore obtains the token itself, hands it to each
//! client right after creating it, and renews it from a thread of its own before it expires.

mod http;
mod jwt;
mod native;
mod strimzi;

use std::collections::BTreeMap;
use std::ffi::{CString, c_char};
use std::sync::{Arc, Condvar, LazyLock, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime};

use rdkafka::ClientConfig;
use rdkafka::bindings as rd;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::producer::{Producer, ProducerContext, ThreadedProducer};

use crate::config::Props;
use crate::jaas::{self, Jaas};

const STRIMZI_HANDLER: &str = "io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler";
/// Pause after a failed renewal.
const RETRY: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct Token {
    pub value: String,
    pub expires: SystemTime,
    pub principal: String,
    pub extensions: Vec<(String, String)>,
}

enum Handler {
    Strimzi(strimzi::Strimzi),
    Native(native::Native),
}

/// When to renew, as `sasl.login.refresh.*` say for the Java client.
struct Refresh {
    factor: f64,
    jitter: f64,
    min_period: Duration,
    buffer: Duration,
}

impl Refresh {
    fn from(props: &Props) -> Result<Self, String> {
        let get = |key: &str, default: f64| -> Result<f64, String> {
            props
                .get(key)
                .map_or(Ok(default), |v| v.trim().parse().map_err(|_| format!("{key}: '{v}' is not a number")))
        };
        Ok(Refresh {
            factor: get("sasl.login.refresh.window.factor", 0.8)?,
            jitter: get("sasl.login.refresh.window.jitter", 0.05)?,
            min_period: Duration::from_secs_f64(get("sasl.login.refresh.min.period.seconds", 60.0)?.max(0.0)),
            buffer: Duration::from_secs_f64(get("sasl.login.refresh.buffer.seconds", 300.0)?.max(0.0)),
        })
    }

    /// Delay until renewal of a token valid for `lifetime` from now, as Kafka's `ExpiringCredentialRefreshingLogin`
    /// computes it.
    fn delay(&self, lifetime: Duration) -> Duration {
        let random = f64::from(uuid::Uuid::new_v4().as_bytes()[0]) / 255.0;
        let proposed = lifetime.mul_f64((self.factor + self.jitter * random).clamp(0.0, 1.0));
        // Too short for both buffers: they are ignored.
        if self.min_period + self.buffer > lifetime {
            return proposed;
        }
        if lifetime - proposed < self.buffer { lifetime - self.buffer } else { proposed.max(self.min_period) }
    }
}

/// The token of one login configuration, shared by the clients that use it.
pub struct Source {
    handler: Handler,
    refresh: Refresh,
    /// The token and when to renew it.
    cached: Mutex<Option<(Arc<Token>, Instant)>>,
}

impl Source {
    /// The cached token, or a new one when it is due for renewal.
    fn token(&self) -> Result<Arc<Token>, String> {
        let mut cached = self.cached.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((token, renew)) = cached.as_ref()
            && Instant::now() < *renew
        {
            return Ok(token.clone());
        }
        let token = Arc::new(match &self.handler {
            Handler::Strimzi(s) => s.login()?,
            Handler::Native(n) => n.login()?,
        });
        let lifetime = token.expires.duration_since(SystemTime::now()).unwrap_or_default();
        let renew = Instant::now() + self.refresh.delay(lifetime);
        tracing::info!("Obtained an OAuth token for {}, valid for {}s", token.principal, lifetime.as_secs());
        *cached = Some((token.clone(), renew));
        Ok(token)
    }

    fn renew_at(&self) -> Instant {
        self.cached.lock().unwrap_or_else(PoisonError::into_inner).as_ref().map_or_else(Instant::now, |(_, at)| *at)
    }
}

enum Login {
    /// No callback handler: Kafka's unsecured JWT, which librdkafka builds itself.
    Unsecured(String),
    Token(Arc<Source>),
}

fn is_oauthbearer(props: &Props) -> bool {
    props.get("sasl.mechanism").is_some_and(|m| m.trim() == "OAUTHBEARER")
}

/// Settings that select and configure the login; clients with the same ones share a token.
fn login_key(props: &Props) -> String {
    props
        .iter()
        .filter(|(k, _)| k.starts_with("sasl.") || k.starts_with("oauth."))
        .map(|(k, v)| format!("{k}={v}\n"))
        .collect()
}

static SOURCES: LazyLock<Mutex<BTreeMap<String, Arc<Source>>>> = LazyLock::new(Mutex::default);

fn login(props: &Props) -> Result<Option<Login>, String> {
    if !is_oauthbearer(props) {
        return Ok(None);
    }
    let jaas = match props.get("sasl.jaas.config") {
        Some(text) => jaas::parse(text)?,
        None => return Err("sasl.jaas.config is required for OAUTHBEARER".into()),
    };
    if jaas.module_name() != "OAuthBearerLoginModule" {
        return Err(format!("sasl.jaas.config: {} cannot be used with OAUTHBEARER", jaas.module));
    }
    let handler = props.get("sasl.login.callback.handler.class").map(|c| c.trim());
    let handler = match handler {
        None => return unsecured(&jaas).map(|c| Some(Login::Unsecured(c))),
        Some(c) if c.ends_with(".OAuthBearerUnsecuredLoginCallbackHandler") => {
            return unsecured(&jaas).map(|c| Some(Login::Unsecured(c)));
        }
        Some(STRIMZI_HANDLER) => None,
        Some(c)
            if c.ends_with("oauthbearer.OAuthBearerLoginCallbackHandler")
                || c.ends_with("secured.OAuthBearerLoginCallbackHandler") =>
        {
            Some(c)
        }
        Some(other) => {
            return Err(format!("sasl.login.callback.handler.class {other} is not supported by this bridge"));
        }
    };
    let key = login_key(props);
    let mut sources = SOURCES.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(source) = sources.get(&key) {
        return Ok(Some(Login::Token(source.clone())));
    }
    let handler = match handler {
        None => Handler::Strimzi(strimzi::Strimzi::configure(&jaas)?),
        Some(_) => Handler::Native(native::Native::configure(props, &jaas)?),
    };
    let source = Arc::new(Source { handler, refresh: Refresh::from(props)?, cached: Mutex::default() });
    sources.insert(key, source.clone());
    Ok(Some(Login::Token(source)))
}

/// `sasl.oauthbearer.config` of librdkafka for the options of `OAuthBearerUnsecuredLoginCallbackHandler`.
fn unsecured(jaas: &Jaas) -> Result<String, String> {
    let option = |name: &str| jaas.get(&format!("unsecuredLogin{name}"));
    let principal_claim = option("PrincipalClaimName").unwrap_or("sub");
    let scope_claim = option("ScopeClaimName").unwrap_or("scope");
    let principal = option(&format!("StringClaim_{principal_claim}"))
        .filter(|p| !p.trim().is_empty())
        .ok_or_else(|| format!("Required principal claim name '{principal_claim}' is missing or empty"))?;
    let mut config = format!("principalClaimName={principal_claim} principal={principal} scopeClaimName={scope_claim}");
    // A list claim starts with its delimiter.
    if let Some(list) = option(&format!("ListClaim_{scope_claim}")) {
        let mut chars = list.chars();
        if let Some(delimiter) = chars.next() {
            let scopes: Vec<&str> = chars.as_str().split(delimiter).filter(|s| !s.is_empty()).collect();
            config.push_str(&format!(" scope={}", scopes.join(",")));
        }
    } else if let Some(scope) = option(&format!("StringClaim_{scope_claim}")) {
        config.push_str(&format!(" scope={scope}"));
    }
    if let Some(seconds) = option("LifetimeSeconds") {
        config.push_str(&format!(" lifeSeconds={seconds}"));
    }
    for (key, value) in &jaas.options {
        if let Some(name) = key.strip_prefix("unsecuredLoginExtension_") {
            config.push_str(&format!(" extension_{name}={value}"));
        } else if key.starts_with("unsecuredLogin")
            && ![principal_claim, scope_claim].iter().any(|c| key.ends_with(&format!("Claim_{c}")))
            && !["PrincipalClaimName", "ScopeClaimName", "LifetimeSeconds"].iter().any(|o| key.ends_with(o))
        {
            tracing::warn!("sasl.jaas.config: {key} has no equivalent in librdkafka and is ignored");
        }
    }
    Ok(config)
}

/// Sets what librdkafka needs for OAUTHBEARER; checks the login configuration of the client.
pub fn configure(c: &mut ClientConfig, props: &Props) -> Result<(), String> {
    match login(props)? {
        None => {}
        Some(Login::Unsecured(config)) => {
            c.set("enable.sasl.oauthbearer.unsecure.jwt", "true").set("sasl.oauthbearer.config", config);
        }
        Some(Login::Token(_)) => {}
    }
    Ok(())
}

/// A Kafka client that takes tokens.
pub trait Sink: Send + Sync {
    fn native(&self) -> *mut rd::rd_kafka_t;
}

impl<C: ConsumerContext + 'static> Sink for BaseConsumer<C> {
    fn native(&self) -> *mut rd::rd_kafka_t {
        self.client().native_ptr()
    }
}

impl<C: ProducerContext + 'static> Sink for ThreadedProducer<C> {
    fn native(&self) -> *mut rd::rd_kafka_t {
        self.client().native_ptr()
    }
}

fn set_token(sink: &dyn Sink, token: &Token) -> Result<(), String> {
    let text = |s: &str| CString::new(s).map_err(|_| "the token contains a NUL character".to_owned());
    let value = text(&token.value)?;
    let principal = text(&token.principal)?;
    let extensions: Vec<CString> =
        token.extensions.iter().flat_map(|(k, v)| [text(k), text(v)]).collect::<Result<_, _>>()?;
    let mut pointers: Vec<*const c_char> = extensions.iter().map(|e| e.as_ptr()).collect();
    let lifetime = token.expires.duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_millis() as i64;
    let mut error = [0 as c_char; 512];
    // SAFETY: the client is alive while `sink` is borrowed; librdkafka copies every string.
    let code = unsafe {
        rd::rd_kafka_oauthbearer_set_token(
            sink.native(),
            value.as_ptr(),
            lifetime,
            principal.as_ptr(),
            pointers.as_mut_ptr(),
            pointers.len(),
            error.as_mut_ptr(),
            error.len(),
        )
    };
    if code == rd::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        Ok(())
    } else {
        // SAFETY: librdkafka writes a terminated string.
        Err(unsafe { std::ffi::CStr::from_ptr(error.as_ptr()) }.to_string_lossy().into_owned())
    }
}

fn set_failure(sink: &dyn Sink, message: &str) {
    let message = CString::new(message.replace('\0', " ")).unwrap_or_default();
    // SAFETY: as in `set_token`.
    unsafe { rd::rd_kafka_oauthbearer_set_token_failure(sink.native(), message.as_ptr()) };
}

struct Entry {
    client: Weak<dyn Sink>,
    source: Arc<Source>,
    due: Instant,
}

static CLIENTS: LazyLock<(Mutex<Vec<Entry>>, Condvar)> = LazyLock::new(|| {
    std::thread::Builder::new().name("oauth-refresh".into()).spawn(renew).expect("cannot start a thread");
    (Mutex::default(), Condvar::new())
});

/// Gives a new client its first token and keeps it renewed. Fails like the Java client: when no token is obtained.
pub fn attach<T: Sink + 'static>(props: &Props, client: &Arc<T>) -> Result<(), String> {
    let Some(Login::Token(source)) = login(props)? else { return Ok(()) };
    let token = source.token()?;
    set_token(client.as_ref(), &token)?;
    let client: Arc<dyn Sink> = client.clone();
    let (clients, wake) = &*CLIENTS;
    let mut clients = clients.lock().unwrap_or_else(PoisonError::into_inner);
    clients.push(Entry { client: Arc::downgrade(&client), due: source.renew_at(), source });
    wake.notify_one();
    Ok(())
}

fn renew() {
    let (clients, wake) = &*CLIENTS;
    let mut entries = clients.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        entries.retain(|e| e.client.strong_count() > 0);
        let now = Instant::now();
        let next = entries.iter().map(|e| e.due).min();
        if next.is_none_or(|due| due > now) {
            let wait = next.map_or(Duration::from_secs(3600), |due| due - now);
            entries = wake.wait_timeout(entries, wait).unwrap_or_else(PoisonError::into_inner).0;
            continue;
        }
        let due: Vec<(Weak<dyn Sink>, Arc<Source>)> =
            entries.iter().filter(|e| e.due <= now).map(|e| (e.client.clone(), e.source.clone())).collect();
        drop(entries);
        let mut outcomes = Vec::new();
        for (client, source) in due {
            // Holding the client keeps it from being destroyed while the token is set.
            let Some(client) = client.upgrade() else { continue };
            let next = match source.token().and_then(|t| set_token(client.as_ref(), &t)) {
                Ok(()) => source.renew_at(),
                Err(e) => {
                    tracing::error!("Cannot renew the OAuth token: {e}");
                    set_failure(client.as_ref(), &e);
                    Instant::now() + RETRY
                }
            };
            outcomes.push((Arc::downgrade(&client), next));
        }
        entries = clients.lock().unwrap_or_else(PoisonError::into_inner);
        for (client, next) in outcomes {
            if let Some(entry) = entries.iter_mut().find(|e| Weak::ptr_eq(&e.client, &client)) {
                entry.due = next;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(items: &[(&str, &str)]) -> Props {
        items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn unsecured_tokens() {
        let jaas = jaas::parse(
            "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
             unsecuredLoginStringClaim_sub=alice unsecuredLoginListClaim_scope=\",a,b\" unsecuredLoginLifetimeSeconds=60 \
             unsecuredLoginExtension_traceId=1;",
        )
        .unwrap();
        assert_eq!(
            unsecured(&jaas).unwrap(),
            "principalClaimName=sub principal=alice scopeClaimName=scope scope=a,b lifeSeconds=60 extension_traceId=1"
        );
        let mut c = ClientConfig::new();
        configure(
            &mut c,
            &props(&[("sasl.mechanism", "OAUTHBEARER"), ("sasl.jaas.config", "m.OAuthBearerLoginModule required;")]),
        )
        .unwrap_err();
        let p = props(&[
            ("sasl.mechanism", "OAUTHBEARER"),
            ("sasl.jaas.config", "x.OAuthBearerLoginModule required unsecuredLoginStringClaim_sub=bob;"),
        ]);
        configure(&mut c, &p).unwrap();
        assert_eq!(c.get("enable.sasl.oauthbearer.unsecure.jwt"), Some("true"));
    }

    #[test]
    fn handlers() {
        let with = |handler: &str| {
            login(&props(&[
                ("sasl.mechanism", "OAUTHBEARER"),
                ("sasl.login.callback.handler.class", handler),
                ("sasl.jaas.config", "x.OAuthBearerLoginModule required oauth.access.token=t;"),
            ]))
        };
        assert!(matches!(with(STRIMZI_HANDLER), Ok(Some(Login::Token(_)))));
        assert!(with("com.example.Handler").is_err_and(|e| e.contains("not supported")));
        assert!(login(&props(&[("sasl.mechanism", "PLAIN")])).unwrap().is_none());
    }

    #[test]
    fn renewal_times() {
        let r =
            Refresh { factor: 0.8, jitter: 0.0, min_period: Duration::from_secs(60), buffer: Duration::from_secs(300) };
        assert_eq!(r.delay(Duration::from_secs(3600)), Duration::from_secs(2880));
        // Keeps 300 s before expiry where it can.
        assert_eq!(r.delay(Duration::from_secs(1000)), Duration::from_secs(700));
        // Too short for both buffers: the window factor alone.
        assert_eq!(r.delay(Duration::from_secs(300)), Duration::from_secs(240));
        assert_eq!(r.delay(Duration::from_secs(30)), Duration::from_secs(24));
        // Not sooner than the minimum period.
        let r = Refresh { factor: 0.1, ..r };
        assert_eq!(r.delay(Duration::from_secs(400)), Duration::from_secs(60));
    }
}
