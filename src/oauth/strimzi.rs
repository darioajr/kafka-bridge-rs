//! `io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler` of strimzi-kafka-oauth 0.18, which the Java
//! bridge ships: its options, grants, requests and error messages.

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use serde_json::{Map, Value};

use super::http::{self, Request, Trust, form_encode};
use super::{Token, jwt};
use crate::jaas::{Jaas, system_property};

/// A secret given as a value or as a file that is read for each login.
#[derive(Debug)]
enum Text {
    Value(String),
    File(PathBuf),
}

impl Text {
    fn read(&self) -> Result<String, String> {
        match self {
            Text::Value(v) => Ok(v.clone()),
            Text::File(path) => std::fs::read_to_string(path)
                .map(|t| t.trim().to_owned())
                .map_err(|e| format!("cannot read {}: {e}", path.display())),
        }
    }
}

#[derive(Debug)]
enum Grant {
    AccessToken(Text),
    RefreshToken(Text),
    Password { username: String, password: String },
    ClientSecret,
    ClientAssertion { assertion: Text, kind: String },
}

#[derive(Debug)]
pub struct Strimzi {
    endpoint: Option<String>,
    grant: Grant,
    client_id: Option<String>,
    client_secret: Option<String>,
    grant_type: String,
    scope: Option<String>,
    audience: Option<String>,
    accept_header: bool,
    connect_timeout: Duration,
    read_timeout: Duration,
    retries: u32,
    retry_pause: Duration,
    trust: Trust,
    is_jwt: bool,
    max_expiry: Option<Duration>,
    username_claim: Option<String>,
    username_prefix: Option<String>,
    fallback_claim: Option<String>,
    fallback_prefix: Option<String>,
    extensions: Vec<(String, String)>,
}

/// `oauth.client.id` -> `OAUTH_CLIENT_ID`.
fn env_name(key: &str) -> String {
    key.to_ascii_uppercase().replace(['-', '.'], "_")
}

fn boolean(key: &str, value: &str) -> Result<bool, String> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "yes" | "y" | "1" => Ok(true),
        "false" | "no" | "n" | "0" => Ok(false),
        _ => Err(format!("Bad boolean value for key: {key}, value: {value}")),
    }
}

impl Strimzi {
    pub fn configure(jaas: &Jaas) -> Result<Self, String> {
        // System properties, then environment variables, then the options of the login module.
        let get = |key: &str| {
            system_property(key)
                .or_else(|| std::env::var(env_name(key)).ok())
                .or_else(|| std::env::var(key).ok())
                .or_else(|| jaas.get(key).map(str::to_owned))
        };
        let int = |key: &str, default: i64| {
            get(key).map_or(Ok(default), |v| {
                v.trim().parse::<i64>().map_err(|_| format!("Bad integer value for key: {key}, value: {v}"))
            })
        };
        let flag = |key: &str, default: bool| get(key).map_or(Ok(default), |v| boolean(key, v.trim()));
        let text = |value: &str, location: &str, what: &str| -> Result<Option<Text>, String> {
            match (get(location), get(value)) {
                (Some(path), given) => {
                    if given.is_some() {
                        tracing::warn!("Both '{value}' and '{location}' are set, '{value}' is ignored");
                    }
                    let path = PathBuf::from(path);
                    if !path.is_file() {
                        return Err(format!(
                            "Specified {what} location is invalid ('{location}'): {} does not exist or is not a file",
                            path.display()
                        ));
                    }
                    Ok(Some(Text::File(path)))
                }
                (None, Some(v)) => Ok(Some(Text::Value(v))),
                (None, None) => Ok(None),
            }
        };

        let access_token = text("oauth.access.token", "oauth.access.token.location", "access token")?;
        let endpoint = get("oauth.token.endpoint.uri");
        if access_token.is_none() {
            let Some(endpoint) = &endpoint else {
                return Err("Access token not specified ('oauth.access.token' or 'oauth.access.token.location'). \
                            OAuth token endpoint ('oauth.token.endpoint.uri') should then be set."
                    .into());
            };
            let valid = endpoint.parse::<hyper::Uri>().is_ok_and(|u| {
                u.host().is_some()
                    && matches!(u.scheme_str().map(str::to_ascii_lowercase).as_deref(), Some("http" | "https"))
            });
            if !valid {
                return Err(format!(
                    "Specified token endpoint uri is invalid ('oauth.token.endpoint.uri'): {endpoint}"
                ));
            }
        }
        let refresh_token = text("oauth.refresh.token", "oauth.refresh.token.location", "refresh token")?;
        let assertion = text("oauth.client.assertion", "oauth.client.assertion.location", "client assertion")?;
        let client_id = get("oauth.client.id");
        let client_secret = get("oauth.client.secret");
        let username = get("oauth.password.grant.username");
        let password = get("oauth.password.grant.password");

        let grant = if let Some(token) = access_token {
            for ignored in
                ["oauth.refresh.token", "oauth.client.id", "oauth.password.grant.username", "oauth.client.assertion"]
            {
                if get(ignored).is_some() {
                    tracing::warn!("Access token is configured, '{ignored}' is ignored");
                }
            }
            Grant::AccessToken(token)
        } else {
            if client_id.is_none() {
                return Err("No client id specified ('oauth.client.id')".into());
            }
            if username.is_some() && password.is_none() {
                return Err("Username configured ('oauth.password.grant.username') but no password specified \
                            ('oauth.password.grant.password')"
                    .into());
            }
            match (refresh_token, username, &client_secret, assertion) {
                (Some(token), ..) => Grant::RefreshToken(token),
                (None, Some(username), ..) => Grant::Password { username, password: password.unwrap_or_default() },
                (None, None, Some(_), _) => Grant::ClientSecret,
                (None, None, None, Some(assertion)) => Grant::ClientAssertion {
                    assertion,
                    kind: get("oauth.client.assertion.type")
                        .unwrap_or_else(|| "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".into()),
                },
                (None, None, None, None) => {
                    return Err("No access token or location ('oauth.access.token', 'oauth.access.token.location'), \
                                refresh token or location ('oauth.refresh.token', 'oauth.refresh.token.location'), \
                                client credentials ('oauth.client.secret'), user credentials \
                                ('oauth.password.grant.username') or clientAssertion or location \
                                ('oauth.client.assertion', 'oauth.client.assertion.location') specified"
                        .into());
                }
            }
        };

        let timeout = |key: &str| -> Result<Duration, String> {
            let seconds = int(key, 60)?;
            if seconds <= 0 {
                tracing::warn!(
                    "The configured value of `{key}` ({seconds}) is <= 0 and will be ignored. Default used: 60 seconds"
                );
                return Ok(Duration::from_secs(60));
            }
            Ok(Duration::from_secs(seconds as u64))
        };
        let retries = int("oauth.http.retries", 0)?;
        if retries < 0 {
            return Err("The configured value of 'oauth.http.retries' has to be greater or equal to zero".into());
        }
        let max_expiry = int("oauth.max.token.expiry.seconds", -1)?;
        if (1..60).contains(&max_expiry) {
            return Err(format!(
                "Invalid value configured for 'oauth.max.token.expiry.seconds': {max_expiry} (should be at least 60)"
            ));
        }
        let is_jwt = match get("oauth.access.token.is.jwt") {
            Some(v) => boolean("oauth.access.token.is.jwt", v.trim())?,
            None => !flag("oauth.tokens.not.jwt", false)?,
        };

        let mut extensions = Vec::new();
        for (key, _) in jaas.options.iter().filter(|(k, _)| k.starts_with("oauth.sasl.extension.")) {
            let name = &key["oauth.sasl.extension.".len()..];
            let value = get(key).unwrap_or_default();
            if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphabetic()) || name == "auth" {
                return Err(format!("Invalid sasl extension key: '{name}' ('{key}')"));
            }
            if value.is_empty() || !value.chars().all(|c| matches!(c, '\x21'..='\x7e' | ' ' | '\t' | '\r' | '\n')) {
                return Err(format!("Invalid sasl extension value for key: '{name}' ('{key}')"));
            }
            extensions.push((name.to_owned(), value));
        }

        Ok(Strimzi {
            endpoint,
            grant,
            client_id,
            client_secret,
            grant_type: get("oauth.client.credentials.grant.type").unwrap_or_else(|| "client_credentials".into()),
            scope: get("oauth.scope"),
            audience: get("oauth.audience"),
            accept_header: flag("oauth.include.accept.header", true)?,
            connect_timeout: timeout("oauth.connect.timeout.seconds")?,
            read_timeout: timeout("oauth.read.timeout.seconds")?,
            retries: retries as u32,
            retry_pause: Duration::from_millis(int("oauth.http.retry.pause.millis", 0)?.max(0) as u64),
            trust: Trust::from_settings(get, "oauth.ssl.")?,
            is_jwt,
            max_expiry: (max_expiry > 0).then(|| Duration::from_secs(max_expiry as u64)),
            username_claim: get("oauth.username.claim").map(|c| c.trim().to_owned()),
            username_prefix: get("oauth.username.prefix"),
            fallback_claim: get("oauth.fallback.username.claim").map(|c| c.trim().to_owned()),
            fallback_prefix: get("oauth.fallback.username.prefix"),
            extensions,
        })
    }

    pub fn login(&self) -> Result<Token, String> {
        let (access_token, expires_in) = match &self.grant {
            Grant::AccessToken(token) => (token.read()?, None),
            grant => {
                let body = self.body(grant)?;
                let (token, expires_in) = self.request(grant, &body)?;
                (token, Some(expires_in))
            }
        };
        let now = SystemTime::now();
        let claims = if self.is_jwt { jwt::claims(&access_token) } else { None };
        let (mut expires, principal) = match (&claims, expires_in) {
            (Some(claims), _) if claims.get("exp").is_some_and(Value::is_number) => {
                let exp = claims["exp"].as_f64().unwrap_or_default();
                (SystemTime::UNIX_EPOCH + Duration::from_secs_f64(exp.max(0.0)), self.principal(claims))
            }
            (_, Some(seconds)) => (now + Duration::from_secs(seconds), "undefined".to_owned()),
            (_, None) => (now + Duration::from_secs(365 * 24 * 3600), "undefined".to_owned()),
        };
        if let Some(max) = self.max_expiry {
            expires = expires.min(now + max);
        }
        Ok(Token { value: access_token, expires, principal, extensions: self.extensions.clone() })
    }

    fn principal(&self, claims: &Map<String, Value>) -> String {
        let claim = |name: &str| {
            if name.starts_with('[') {
                tracing::warn!("JsonPath in oauth.username.claim is not supported by this bridge, 'sub' is used");
                return None;
            }
            match claims.get(name)? {
                Value::String(s) if !s.is_empty() => Some(s.clone()),
                Value::String(_) | Value::Null => None,
                other => Some(other.to_string()),
            }
        };
        let with_prefix = |prefix: &Option<String>, v: String| prefix.as_ref().map_or(v.clone(), |p| format!("{p}{v}"));
        if let Some(name) = &self.username_claim {
            if let Some(v) = claim(name) {
                return with_prefix(&self.username_prefix, v);
            }
            if let Some(v) = self.fallback_claim.as_deref().and_then(claim) {
                return with_prefix(&self.fallback_prefix, v);
            }
        }
        claim("sub").unwrap_or_else(|| "undefined".into())
    }

    /// Form body of the grant, in the order of the Java library.
    fn body(&self, grant: &Grant) -> Result<String, String> {
        let id = self.client_id.clone().unwrap_or_default();
        let mut body = match grant {
            Grant::ClientSecret => format!("grant_type={}", form_encode(&self.grant_type)),
            Grant::Password { username, password } => {
                format!("grant_type=password&username={}&password={}", form_encode(username), form_encode(password))
            }
            Grant::RefreshToken(token) => format!(
                "grant_type=refresh_token&refresh_token={}&client_id={}",
                form_encode(&token.read()?),
                form_encode(&id)
            ),
            Grant::ClientAssertion { assertion, kind } => format!(
                "grant_type={}&client_id={}&client_assertion={}&client_assertion_type={}",
                form_encode(&self.grant_type),
                form_encode(&id),
                form_encode(&assertion.read()?),
                form_encode(kind)
            ),
            Grant::AccessToken(_) => unreachable!("no request for a static token"),
        };
        if let Some(scope) = &self.scope {
            body.push_str(&format!("&scope={}", form_encode(scope)));
        }
        if let Some(audience) = &self.audience {
            body.push_str(&format!("&audience={}", form_encode(audience)));
        }
        Ok(body)
    }

    fn request(&self, grant: &Grant, body: &str) -> Result<(String, u64), String> {
        let endpoint = self.endpoint.as_deref().unwrap_or_default();
        let mut headers = vec![("Content-Type", "application/x-www-form-urlencoded".to_owned())];
        if self.accept_header {
            headers.push(("Accept", "application/json".into()));
        }
        // The library encodes with the URL-safe base64 alphabet, which servers decode as well as the standard one.
        let basic = |secret: &str| {
            let pair =
                format!("{}:{}", form_encode(self.client_id.as_deref().unwrap_or_default()), form_encode(secret));
            format!("Basic {}", URL_SAFE.encode(pair))
        };
        match grant {
            Grant::ClientSecret | Grant::Password { .. } => {
                headers.push(("Authorization", basic(self.client_secret.as_deref().unwrap_or_default())));
            }
            Grant::RefreshToken(_) => {
                if let Some(secret) = &self.client_secret {
                    headers.push(("Authorization", basic(secret)));
                }
            }
            _ => {}
        }
        let request = Request {
            url: endpoint,
            headers,
            body: body.to_owned(),
            trust: &self.trust,
            connect_timeout: Some(self.connect_timeout),
            read_timeout: Some(self.read_timeout),
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let result = http::post(&request).and_then(|(status, body)| {
                if !matches!(status, 200 | 201 | 204) {
                    return Err(format!("POST request to {endpoint} failed with status {status}: {body}"));
                }
                let answer: Value =
                    serde_json::from_str(&body).map_err(|e| format!("Failed to parse response: {e}"))?;
                let token = answer
                    .get("access_token")
                    .and_then(Value::as_str)
                    .ok_or("Invalid response from authorization server: no access_token")?;
                let expires_in = answer
                    .get("expires_in")
                    .and_then(Value::as_u64)
                    .ok_or("Invalid response from authorization server: no expires_in")?;
                Ok((token.to_owned(), expires_in))
            });
            match result {
                Ok(answer) => return Ok(answer),
                Err(e) if attempt <= self.retries => {
                    tracing::info!("Action failed on try no. {attempt}: {e}");
                    std::thread::sleep(self.retry_pause);
                }
                Err(e) => return Err(e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jaas;

    fn configure(options: &str) -> Result<Strimzi, String> {
        Strimzi::configure(&jaas::parse(&format!("m required {options};")).unwrap())
    }

    const ENDPOINT: &str = r#"oauth.token.endpoint.uri="http://idp/token""#;

    #[test]
    fn grants_follow_the_library() {
        let grant = |o: &str| format!("{:?}", configure(&format!("{ENDPOINT} oauth.client.id=c {o}")).unwrap().grant);
        assert!(grant("oauth.client.secret=s").starts_with("ClientSecret"));
        assert!(
            grant("oauth.client.secret=s oauth.password.grant.username=u oauth.password.grant.password=p")
                .starts_with("Password")
        );
        assert!(grant("oauth.client.secret=s oauth.refresh.token=r").starts_with("RefreshToken"));
        assert!(grant("oauth.client.assertion=a").starts_with("ClientAssertion"));
        assert!(configure("oauth.access.token=t").unwrap().endpoint.is_none());
        for (options, error) in [
            (
                "oauth.client.id=c oauth.client.secret=s",
                "OAuth token endpoint ('oauth.token.endpoint.uri') should then be set.",
            ),
            ("oauth.token.endpoint.uri=idp oauth.client.id=c", "Specified token endpoint uri is invalid"),
            (ENDPOINT, "No client id specified ('oauth.client.id')"),
            (&format!("{ENDPOINT} oauth.client.id=c"), "No access token or location"),
            (&format!("{ENDPOINT} oauth.client.id=c oauth.password.grant.username=u"), "but no password specified"),
            (
                &format!("{ENDPOINT} oauth.client.id=c oauth.client.secret=s oauth.http.retries=-1"),
                "greater or equal to zero",
            ),
            (
                &format!("{ENDPOINT} oauth.client.id=c oauth.client.secret=s oauth.max.token.expiry.seconds=30"),
                "should be at least 60",
            ),
            (
                &format!("{ENDPOINT} oauth.client.id=c oauth.client.secret=s oauth.sasl.extension.a1=x"),
                "Invalid sasl extension key",
            ),
        ] {
            let e = configure(options).unwrap_err();
            assert!(e.contains(error), "{options}: {e}");
        }
    }

    #[test]
    fn bodies() {
        let s = configure(&format!(
            "{ENDPOINT} oauth.client.id=c oauth.client.secret=s oauth.scope=\"a b\" oauth.audience=k"
        ))
        .unwrap();
        assert_eq!(s.body(&s.grant).unwrap(), "grant_type=client_credentials&scope=a+b&audience=k");
        let s = configure(&format!("{ENDPOINT} oauth.client.id=c oauth.refresh.token=r/1")).unwrap();
        assert_eq!(s.body(&s.grant).unwrap(), "grant_type=refresh_token&refresh_token=r%2F1&client_id=c");
        let s = configure(&format!("{ENDPOINT} oauth.client.id=c oauth.client.assertion=x.y.z")).unwrap();
        assert_eq!(
            s.body(&s.grant).unwrap(),
            "grant_type=client_credentials&client_id=c&client_assertion=x.y.z&client_assertion_type=\
             urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer"
        );
    }

    #[test]
    fn static_tokens() {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let jwt = format!(
            "{}.{}.s",
            URL_SAFE_NO_PAD.encode("{}"),
            URL_SAFE_NO_PAD.encode(r#"{"sub":"s1","user":"alice","exp":4102444800}"#)
        );
        let t = configure(&format!("oauth.access.token=\"{jwt}\" oauth.username.claim=user oauth.username.prefix=x-"))
            .unwrap();
        let token = t.login().unwrap();
        assert_eq!(token.principal, "x-alice");
        assert_eq!(token.expires, SystemTime::UNIX_EPOCH + Duration::from_secs(4_102_444_800));
        let token = configure("oauth.access.token=opaque oauth.max.token.expiry.seconds=600").unwrap().login().unwrap();
        assert_eq!(token.principal, "undefined");
        assert!(token.expires <= SystemTime::now() + Duration::from_secs(600));
    }
}
