//! `org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler` of Kafka 4.4: the JWT retrievers
//! (client credentials with a secret or a signed assertion, JWT bearer, file) and the client-side validation.

use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value, json};

use super::http::{self, Request, Trust, form_encode};
use super::{Token, jwt};
use crate::config::Props;
use crate::jaas::{Jaas, system_property};

type Headers = Vec<(&'static str, String)>;

const ALLOWED_URLS: &str = "org.apache.kafka.sasl.oauthbearer.allowed.urls";
const ALLOWED_FILES: &str = "org.apache.kafka.sasl.oauthbearer.allowed.files";
const CLIENT_ASSERTION_TYPE: &str = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
const JWT_BEARER: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";

#[derive(Debug)]
enum Assertion {
    File(PathBuf),
    Signed {
        algorithm: jwt::Algorithm,
        key_file: PathBuf,
        passphrase: Option<String>,
        claims: Map<String, Value>,
        exp_seconds: u64,
        nbf_seconds: u64,
        jti: bool,
    },
}

impl Assertion {
    fn create(&self) -> Result<String, String> {
        match self {
            Assertion::File(path) => std::fs::read_to_string(path)
                .map(|t| t.trim().to_owned())
                .map_err(|e| format!("{}: {e}", path.display())),
            Assertion::Signed { algorithm, key_file, passphrase, claims, exp_seconds, nbf_seconds, jti } => {
                let key = std::fs::read_to_string(key_file).map_err(|e| format!("{}: {e}", key_file.display()))?;
                let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs();
                let name = match algorithm {
                    jwt::Algorithm::Rs256 => "RS256",
                    jwt::Algorithm::Es256 => "ES256",
                };
                let header = json!({"alg": name, "typ": "JWT"}).as_object().cloned().unwrap_or_default();
                let mut payload = claims.clone();
                payload.insert("iat".into(), json!(now));
                payload.insert("exp".into(), json!(now + exp_seconds));
                payload.insert("nbf".into(), json!(now.saturating_sub(*nbf_seconds)));
                if *jti {
                    payload.insert("jti".into(), json!(uuid::Uuid::new_v4().to_string()));
                }
                jwt::signed(*algorithm, &header, &payload, &key, passphrase.as_deref())
            }
        }
    }
}

#[derive(Debug)]
enum Grant {
    Secret { id: String, secret: String, scope: Option<String>, urlencode: bool },
    ClientAssertion { assertion: Assertion, id: Option<String>, scope: Option<String> },
    JwtBearer { assertion: Assertion, scope: Option<String> },
}

#[derive(Debug)]
enum Retriever {
    File(PathBuf),
    Http { url: String, grant: Grant },
}

#[derive(Debug)]
pub struct Native {
    retriever: Retriever,
    sub_claim: String,
    scope_claim: String,
    extensions: Vec<(String, String)>,
    backoff: Duration,
    backoff_max: Duration,
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
    trust: Trust,
}

fn config_error(name: &str, value: Option<&str>, message: &str) -> String {
    format!("Invalid value {} for configuration {name}: {message}", value.unwrap_or("null"))
}

fn check_url(name: &str, url: &str) -> Result<(), String> {
    let allowed = system_property(ALLOWED_URLS).unwrap_or_default();
    if !allowed.split(',').map(str::trim).any(|a| a == url.trim()) {
        return Err(config_error(
            name,
            Some(url),
            &format!(
                "The URL cannot be accessed due to restrictions. Update the system property '{ALLOWED_URLS}' to allow the URL to be accessed."
            ),
        ));
    }
    Ok(())
}

fn check_file(name: &str, path: &str) -> Result<PathBuf, String> {
    let absolute = std::path::absolute(path).map_err(|e| config_error(name, Some(path), &e.to_string()))?;
    let allowed = system_property(ALLOWED_FILES).unwrap_or_default();
    if !allowed.split(',').map(str::trim).any(|a| std::path::Path::new(a) == absolute) {
        return Err(config_error(
            name,
            Some(path),
            &format!(
                "The file cannot be accessed due to restrictions. Update the system property '{ALLOWED_FILES}' to allow the file to be accessed."
            ),
        ));
    }
    if !absolute.is_file() {
        return Err(config_error(name, Some(path), "The OAuth file does not exist or cannot be read"));
    }
    Ok(absolute)
}

fn simple(class: &str) -> &str {
    class.rsplit('.').next().unwrap_or(class)
}

impl Native {
    pub fn configure(props: &Props, jaas: &Jaas) -> Result<Self, String> {
        let config = |key: &str| props.get(key).map(|v| v.trim().to_owned()).filter(|v| !v.is_empty());
        // Configuration first, the deprecated options of the login module second.
        let config_or_jaas = |key: &str, option: &str| match (config(key), jaas.get(option)) {
            (Some(value), Some(_)) => {
                tracing::warn!(
                    "Both {key} and the option {option} of sasl.jaas.config are set, the option will be ignored"
                );
                Some(value)
            }
            (Some(value), None) => Some(value),
            (None, Some(value)) => {
                tracing::warn!("The option {option} of sasl.jaas.config is deprecated, use {key}");
                Some(value.trim().to_owned())
            }
            (None, None) => None,
        };
        let required = |key: &str, option: &str| {
            config_or_jaas(key, option).ok_or_else(|| config_error(key, None, "Missing required configuration"))
        };
        let number = |key: &str, default: u64, range: std::ops::RangeInclusive<u64>| -> Result<u64, String> {
            let Some(v) = config(key) else { return Ok(default) };
            let n = v.parse::<u64>().map_err(|_| config_error(key, Some(&v), "Expected value to be a number"))?;
            if !range.contains(&n) {
                return Err(config_error(key, Some(&v), &format!("Value must be in {range:?}")));
            }
            Ok(n)
        };
        let millis = |key: &str| -> Result<Option<Duration>, String> {
            config(key)
                .map(|v| {
                    v.parse::<u64>()
                        .map(Duration::from_millis)
                        .map_err(|_| config_error(key, Some(&v), "Expected a number"))
                })
                .transpose()
        };

        let url = || {
            let key = "sasl.oauthbearer.token.endpoint.url";
            let url = config(key).ok_or_else(|| config_error(key, None, "Missing required configuration"))?;
            check_url(key, &url)?;
            Ok::<_, String>(url)
        };
        let file_url = |url: &str| -> Result<PathBuf, String> {
            let path = url.get(7..).filter(|_| url[..7].eq_ignore_ascii_case("file://")).unwrap_or_default();
            let path = PathBuf::from(path);
            if !path.is_file() {
                return Err(config_error(
                    "sasl.oauthbearer.token.endpoint.url",
                    Some(url),
                    "The OAuth file does not exist or cannot be read",
                ));
            }
            Ok(path)
        };
        let assertion = || -> Result<Assertion, String> {
            if let Some(file) = config("sasl.oauthbearer.assertion.file") {
                return Ok(Assertion::File(check_file("sasl.oauthbearer.assertion.file", &file)?));
            }
            if config("sasl.oauthbearer.assertion.template.file").is_some() {
                return Err("sasl.oauthbearer.assertion.template.file is not supported by this bridge".into());
            }
            let name = config("sasl.oauthbearer.assertion.algorithm").unwrap_or_else(|| "RS256".into());
            let algorithm = jwt::Algorithm::parse(&name).ok_or_else(|| {
                config_error("sasl.oauthbearer.assertion.algorithm", Some(&name), "must be RS256 or ES256")
            })?;
            let key_name = "sasl.oauthbearer.assertion.private.key.file";
            let key_file =
                config(key_name).ok_or_else(|| config_error(key_name, None, "Missing required configuration"))?;
            let mut claims = Map::new();
            for claim in ["aud", "iss", "sub"] {
                if let Some(v) = config(&format!("sasl.oauthbearer.assertion.claim.{claim}")) {
                    claims.insert(claim.into(), json!(v));
                }
            }
            Ok(Assertion::Signed {
                algorithm,
                key_file: check_file(key_name, &key_file)?,
                passphrase: config("sasl.oauthbearer.assertion.private.key.passphrase"),
                claims,
                exp_seconds: number("sasl.oauthbearer.assertion.claim.exp.seconds", 300, 0..=86400)?,
                nbf_seconds: number("sasl.oauthbearer.assertion.claim.nbf.seconds", 60, 0..=3600)?,
                jti: config("sasl.oauthbearer.assertion.claim.jti.include")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true")),
            })
        };
        let client_credentials = |url: String| -> Result<Retriever, String> {
            let scope = config_or_jaas("sasl.oauthbearer.scope", "scope");
            let grant = if config("sasl.oauthbearer.assertion.file").is_some()
                || config("sasl.oauthbearer.assertion.claim.iss").is_some()
            {
                Grant::ClientAssertion {
                    assertion: assertion()?,
                    id: config_or_jaas("sasl.oauthbearer.client.credentials.client.id", "clientId"),
                    scope,
                }
            } else {
                Grant::Secret {
                    id: required("sasl.oauthbearer.client.credentials.client.id", "clientId")?,
                    secret: required("sasl.oauthbearer.client.credentials.client.secret", "clientSecret")?,
                    scope,
                    urlencode: config("sasl.oauthbearer.header.urlencode")
                        .is_some_and(|v| v.eq_ignore_ascii_case("true")),
                }
            };
            Ok(Retriever::Http { url, grant })
        };

        let class = config("sasl.oauthbearer.jwt.retriever.class").unwrap_or_else(|| "DefaultJwtRetriever".into());
        let retriever = match simple(&class) {
            "DefaultJwtRetriever" => {
                let url = url()?;
                if url.len() > 7 && url[..7].eq_ignore_ascii_case("file://") {
                    Retriever::File(file_url(&url)?)
                } else {
                    client_credentials(url)?
                }
            }
            "ClientCredentialsJwtRetriever" => client_credentials(url()?)?,
            "FileJwtRetriever" => Retriever::File(file_url(&url()?)?),
            "JwtBearerJwtRetriever" => Retriever::Http {
                url: url()?,
                grant: Grant::JwtBearer { assertion: assertion()?, scope: config("sasl.oauthbearer.scope") },
            },
            other => {
                return Err(format!("sasl.oauthbearer.jwt.retriever.class {other} is not supported by this bridge"));
            }
        };
        let validator = config("sasl.oauthbearer.jwt.validator.class").unwrap_or_else(|| "DefaultJwtValidator".into());
        let checks_signature = simple(&validator) == "BrokerJwtValidator"
            || (simple(&validator) == "DefaultJwtValidator" && config("sasl.oauthbearer.jwks.endpoint.url").is_some());
        if checks_signature
            || !matches!(simple(&validator), "DefaultJwtValidator" | "ClientJwtValidator" | "BrokerJwtValidator")
        {
            return Err("checking the signature of tokens on the client (BrokerJwtValidator, \
                        sasl.oauthbearer.jwks.endpoint.url) is not supported by this bridge"
                .into());
        }
        let claim_name = |key: &str, default: &str| -> Result<String, String> {
            match props.get(key) {
                None => Ok(default.to_owned()),
                Some(v) if v.is_empty() => Err(format!("{key} value must be non-empty")),
                Some(v) if v.trim().is_empty() => Err(format!("{key} value must not contain only whitespace")),
                Some(v) => Ok(v.trim().to_owned()),
            }
        };
        let extensions: Vec<(String, String)> = jaas
            .options
            .iter()
            .filter_map(|(k, v)| Some((k.strip_prefix("extension_")?.to_owned(), v.clone())))
            .collect();
        for (key, value) in &extensions {
            if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphabetic()) || key == "auth" {
                return Err(format!("Extension name {key} is illegal"));
            }
            if !value.chars().all(|c| matches!(c, '\x21'..='\x7e' | ' ' | '\t' | '\r' | '\n')) {
                return Err(format!("Extension value ({value}) for extension {key} is illegal"));
            }
        }
        let backoff = millis("sasl.login.retry.backoff.ms")?.unwrap_or(Duration::from_millis(100));
        let backoff_max = millis("sasl.login.retry.backoff.max.ms")?.unwrap_or(Duration::from_millis(10_000));
        if backoff_max < backoff {
            return Err(format!(
                "retryBackoffMaxMs value ({}) is less than retryBackoffMs value ({})",
                backoff_max.as_millis(),
                backoff.as_millis()
            ));
        }
        let ssl = |key: &str| jaas.get(key).map(str::to_owned);
        Ok(Native {
            retriever,
            sub_claim: claim_name("sasl.oauthbearer.sub.claim.name", "sub")?,
            scope_claim: claim_name("sasl.oauthbearer.scope.claim.name", "scope")?,
            extensions,
            backoff,
            backoff_max,
            connect_timeout: millis("sasl.login.connect.timeout.ms")?,
            read_timeout: millis("sasl.login.read.timeout.ms")?,
            trust: Trust::from_settings(ssl, "ssl.")?,
        })
    }

    pub fn login(&self) -> Result<Token, String> {
        let token = match &self.retriever {
            Retriever::File(path) => {
                let text = std::fs::read_to_string(path).map_err(|_| {
                    format!("Error reading the file contents of OAuth resource {} for caching", path.display())
                })?;
                let text = text.trim().to_owned();
                if jwt::parse(&text).is_none() {
                    return Err(format!("The file {} does not contain a valid JWT", path.display()));
                }
                text
            }
            Retriever::Http { url, grant } => self.retrieve(url, grant)?,
        };
        self.validate(token)
    }

    fn request_for(&self, grant: &Grant) -> Result<(Headers, String), String> {
        let mut headers = vec![("Accept", "application/json".to_owned())];
        let body = match grant {
            Grant::Secret { id, secret, scope, urlencode } => {
                let encode = |v: &str| if *urlencode { form_encode(v) } else { v.to_owned() };
                headers.push((
                    "Authorization",
                    format!("Basic {}", STANDARD.encode(format!("{}:{}", encode(id), encode(secret)))),
                ));
                let mut body = "grant_type=client_credentials".to_owned();
                if let Some(scope) = scope.as_deref().filter(|s| !s.trim().is_empty()) {
                    body.push_str(&format!("&scope={}", encode(scope)));
                }
                body
            }
            Grant::ClientAssertion { assertion, id, scope } => {
                let mut body = format!(
                    "client_assertion_type={}&client_assertion={}&grant_type=client_credentials",
                    form_encode(CLIENT_ASSERTION_TYPE),
                    form_encode(&assertion.create()?)
                );
                if let Some(id) = id.as_deref().filter(|s| !s.trim().is_empty()) {
                    body.push_str(&format!("&client_id={}", form_encode(id)));
                }
                if let Some(scope) = scope.as_deref().filter(|s| !s.trim().is_empty()) {
                    body.push_str(&format!("&scope={}", form_encode(scope)));
                }
                body
            }
            Grant::JwtBearer { assertion, scope } => {
                let mut body =
                    format!("grant_type={}&assertion={}", form_encode(JWT_BEARER), form_encode(&assertion.create()?));
                if let Some(scope) = scope.as_deref().filter(|s| !s.trim().is_empty()) {
                    body.push_str(&format!("&scope={}", form_encode(scope)));
                }
                body
            }
        };
        headers.push(("Cache-Control", "no-cache".into()));
        headers.push(("Content-Type", "application/x-www-form-urlencoded".into()));
        Ok((headers, body))
    }

    /// POSTs with growing pauses until the total of `sasl.login.retry.backoff.max.ms` is used up; client errors end
    /// the attempts at once.
    fn retrieve(&self, url: &str, grant: &Grant) -> Result<String, String> {
        let end = Instant::now() + self.backoff_max;
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            // Signed assertions are new for every attempt.
            let (headers, body) = self.request_for(grant)?;
            let request = Request {
                url,
                headers,
                body,
                trust: &self.trust,
                connect_timeout: self.connect_timeout,
                read_timeout: self.read_timeout,
            };
            let error = match http::post(&request) {
                Ok((200 | 201, body)) if body.is_empty() => {
                    format!("The token endpoint response was unexpectedly empty from {url}")
                }
                Ok((200 | 201, body)) => return parse_response(&body),
                Ok((status, body)) if is_final(status) => {
                    return Err(format!(
                        "The response code {status} and error response {} was encountered reading the token endpoint \
                         response; will not attempt further retries",
                        error_message(&body)
                    ));
                }
                Ok((status, body)) => format!(
                    "The unexpected response code {status} and error message {} was encountered reading the token \
                     endpoint response",
                    error_message(&body)
                ),
                Err(e) => e,
            };
            let wait = self.backoff.saturating_mul(2u32.saturating_pow(attempt - 1));
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(error);
            }
            tracing::warn!("Attempt {attempt} to get a token failed, trying again: {error}");
            std::thread::sleep(wait.min(left));
        }
    }

    fn validate(&self, token: String) -> Result<Token, String> {
        let invalid = |m: String| format!("Could not validate the access token: {m}");
        let claims = jwt::claims(&token).ok_or_else(|| invalid("the token is not a JWT".into()))?;
        let exp = match claims.get("exp") {
            None | Some(Value::Null) => return Err(invalid("exp value must be non-null".into())),
            Some(v) => {
                v.as_f64().ok_or_else(|| invalid(format!("exp value must be a number; value given was \"{v}\"")))?
            }
        };
        if exp < 0.0 {
            return Err(invalid(format!("exp value must be non-negative; value given was \"{exp}\"")));
        }
        let sub = match claims.get(&self.sub_claim) {
            Some(Value::String(s)) if s.is_empty() => {
                return Err(invalid(format!("{} value must be non-empty", self.sub_claim)));
            }
            Some(Value::String(s)) if s.trim().is_empty() => {
                return Err(invalid(format!("{} value must not contain only whitespace", self.sub_claim)));
            }
            Some(Value::String(s)) => s.trim().to_owned(),
            _ => return Err(invalid(format!("{} value must be non-null", self.sub_claim))),
        };
        if let Some(Value::Array(scopes)) = claims.get(&self.scope_claim) {
            let mut seen = std::collections::BTreeSet::new();
            for scope in scopes {
                if !seen.insert(scope.to_string()) {
                    return Err(invalid(format!(
                        "{} value must not contain duplicates - {scope} already present",
                        self.scope_claim
                    )));
                }
            }
        }
        if let Some(iat) = claims.get("iat").and_then(Value::as_f64).filter(|i| *i < 0.0) {
            return Err(invalid(format!("iat value must be null or non-negative; value given was \"{iat}\"")));
        }
        Ok(Token {
            value: token,
            expires: SystemTime::UNIX_EPOCH + Duration::from_secs_f64(exp),
            principal: sub,
            extensions: self.extensions.clone(),
        })
    }
}

/// Codes after which Kafka does not try again.
fn is_final(status: u16) -> bool {
    matches!(status, 400..=407 | 409..=415 | 501 | 505)
}

fn error_message(body: &str) -> String {
    if body.is_empty() {
        return "{}".into();
    }
    let Ok(value) = serde_json::from_str::<Value>(body) else { return format!("{{{body}}}") };
    for (code, text) in [("error", "error_description"), ("errorCode", "errorSummary")] {
        if let Some(c) = value.get(code) {
            let d = value.get(text).map_or("null".to_owned(), Value::to_string);
            return format!("{{{c} - {d}}}");
        }
    }
    body.to_owned()
}

fn parse_response(body: &str) -> Result<String, String> {
    let shown =
        if body.len() > 1000 { format!("{}...", &body[..body.floor_char_boundary(1000)]) } else { body.to_owned() };
    let invalid = || format!("The token endpoint response did not contain a valid JWT. Response: ({shown})");
    let value: Value = serde_json::from_str(body).map_err(|_| invalid())?;
    ["access_token", "id_token"]
        .iter()
        .filter_map(|k| value.get(k).and_then(Value::as_str))
        .map(str::trim)
        .find(|t| !t.is_empty())
        .map(str::to_owned)
        .ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jaas;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    fn props(items: &[(&str, &str)]) -> Props {
        items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    fn jaas(options: &str) -> Jaas {
        jaas::parse(&format!("org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required {options};"))
            .unwrap()
    }

    #[test]
    fn urls_must_be_allowed() {
        // No -D in the test environment: every URL is refused, as in Java by default.
        let e = Native::configure(
            &props(&[("sasl.oauthbearer.token.endpoint.url", "http://idp/t")]),
            &jaas("clientId=a clientSecret=b"),
        )
        .unwrap_err();
        assert!(e.contains("Update the system property 'org.apache.kafka.sasl.oauthbearer.allowed.urls'"), "{e}");
    }

    #[test]
    fn requests() {
        let n = Native {
            retriever: Retriever::File(PathBuf::new()),
            sub_claim: "sub".into(),
            scope_claim: "scope".into(),
            extensions: Vec::new(),
            backoff: Duration::ZERO,
            backoff_max: Duration::ZERO,
            connect_timeout: None,
            read_timeout: None,
            trust: Trust { certificates: None, check_hostname: true },
        };
        let secret =
            Grant::Secret { id: "a b".into(), secret: "s".into(), scope: Some("x y".into()), urlencode: false };
        let (headers, body) = n.request_for(&secret).unwrap();
        assert_eq!(body, "grant_type=client_credentials&scope=x y");
        assert_eq!(headers[1], ("Authorization", format!("Basic {}", STANDARD.encode("a b:s"))));
        assert_eq!(
            headers.iter().map(|h| h.0).collect::<Vec<_>>(),
            ["Accept", "Authorization", "Cache-Control", "Content-Type"]
        );
        let dir = std::env::temp_dir().join(format!("kbrs-native-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("a.jwt"), " x.y.z\n").unwrap();
        let assertion =
            Grant::ClientAssertion { assertion: Assertion::File(dir.join("a.jwt")), id: Some("c".into()), scope: None };
        assert_eq!(
            n.request_for(&assertion).unwrap().1,
            "client_assertion_type=urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer&client_assertion=x.y.z\
             &grant_type=client_credentials&client_id=c"
        );
        let bearer = Grant::JwtBearer { assertion: Assertion::File(dir.join("a.jwt")), scope: Some("s".into()) };
        assert_eq!(
            n.request_for(&bearer).unwrap().1,
            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion=x.y.z&scope=s"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn validation_and_errors() {
        let n = Native::configure(&props(&[("sasl.oauthbearer.jwt.retriever.class", "x.Unknown")]), &jaas(""));
        assert!(n.unwrap_err().contains("not supported"));
        let token = |payload: &str| format!("{}.{}.s", URL_SAFE_NO_PAD.encode("{}"), URL_SAFE_NO_PAD.encode(payload));
        let n = Native {
            retriever: Retriever::File(PathBuf::new()),
            sub_claim: "sub".into(),
            scope_claim: "scope".into(),
            extensions: vec![("traceId".into(), "1".into())],
            backoff: Duration::ZERO,
            backoff_max: Duration::ZERO,
            connect_timeout: None,
            read_timeout: None,
            trust: Trust { certificates: None, check_hostname: true },
        };
        let ok = n.validate(token(r#"{"sub":"alice","exp":4102444800,"scope":"a"}"#)).unwrap();
        assert_eq!(ok.principal, "alice");
        assert!(n.validate(token(r#"{"exp":1}"#)).unwrap_err().ends_with("sub value must be non-null"));
        assert!(n.validate(token(r#"{"sub":"a"}"#)).unwrap_err().ends_with("exp value must be non-null"));
        assert!(n.validate(token(r#"{"sub":"a","exp":1,"scope":["x","x"]}"#)).unwrap_err().contains("duplicates"));
        assert!(n.validate("opaque".into()).is_err());
        assert_eq!(
            error_message(r#"{"error":"invalid_client","error_description":"bad"}"#),
            r#"{"invalid_client" - "bad"}"#
        );
        assert_eq!(error_message(""), "{}");
        assert_eq!(parse_response(r#"{"id_token":" t "}"#).unwrap(), "t");
        assert!(
            parse_response("{}").unwrap_err().starts_with("The token endpoint response did not contain a valid JWT")
        );
    }
}
