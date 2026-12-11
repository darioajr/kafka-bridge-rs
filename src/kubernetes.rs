//! Reads Secrets and ConfigMaps from the Kubernetes API with the pod's service account, as the config providers of
//! `io.strimzi:kafka-kubernetes-config-provider` do. The Strimzi operator passes certificates and passwords this way.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use http_body_util::{BodyExt, Empty};
use hyper::StatusCode;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{self, ClientConfig, RootCertStore};

const ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const TIMEOUT: Duration = Duration::from_secs(10);
/// Pods may start before the network or the role binding of their service account is in place.
const ATTEMPTS: u32 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Secret,
    ConfigMap,
}

/// Remembers what was read: one configuration refers to the same Secret several times.
#[derive(Default)]
pub struct Resources(BTreeMap<(Kind, String), BTreeMap<String, String>>);

impl Resources {
    /// Values of the keys that match the glob `key`, in the order of their names and one per line.
    pub fn value(&mut self, kind: Kind, path: &str, key: &str) -> Result<String, String> {
        let id = (kind, path.to_owned());
        if !self.0.contains_key(&id) {
            self.0.insert(id.clone(), read(kind, path).map_err(|e| format!("{kind:?} {path}: {e}"))?);
        }
        select(&self.0[&id], key).ok_or_else(|| format!("{kind:?} {path} has no key {key}"))
    }
}

fn select(values: &BTreeMap<String, String>, key: &str) -> Option<String> {
    let found: Vec<&str> = values.iter().filter(|(k, _)| glob(key, k)).map(|(_, v)| v.as_str()).collect();
    (!found.is_empty()).then(|| found.join("\n"))
}

/// `*` and `?` as in file names.
fn glob(pattern: &str, text: &str) -> bool {
    let Some(p) = pattern.chars().next() else { return text.is_empty() };
    let rest = &pattern[p.len_utf8()..];
    if p == '*' {
        return text.char_indices().map(|(i, _)| i).chain([text.len()]).any(|i| glob(rest, &text[i..]));
    }
    text.chars().next().is_some_and(|t| (p == '?' || p == t) && glob(rest, &text[t.len_utf8()..]))
}

enum Failure {
    Permanent(String),
    Temporary(String),
}

/// Blocks: configuration is loaded before the server's runtime exists.
fn read(kind: Kind, path: &str) -> Result<BTreeMap<String, String>, String> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
    runtime.block_on(async {
        let mut attempt = 1;
        loop {
            let result = tokio::time::timeout(TIMEOUT, get(kind, path))
                .await
                .unwrap_or_else(|_| Err(Failure::Temporary("the Kubernetes API did not answer in time".into())));
            match result {
                Ok(values) => return Ok(values),
                Err(Failure::Temporary(e)) if attempt < ATTEMPTS => {
                    tracing::warn!("Cannot read {kind:?} {path}, trying again: {e}");
                    tokio::time::sleep(Duration::from_secs(u64::from(attempt))).await;
                    attempt += 1;
                }
                Err(Failure::Temporary(e) | Failure::Permanent(e)) => return Err(e),
            }
        }
    })
}

async fn get(kind: Kind, path: &str) -> Result<BTreeMap<String, String>, Failure> {
    let file = |name: &str| {
        std::fs::read_to_string(Path::new(ACCOUNT).join(name))
            .map_err(|e| Failure::Permanent(format!("no service account, cannot read {ACCOUNT}/{name}: {e}")))
    };
    let env =
        |name: &str| std::env::var(name).map_err(|_| Failure::Permanent(format!("not in a pod, {name} is not set")));
    let temporary = |e: &dyn std::fmt::Display| Failure::Temporary(e.to_string());

    let (namespace, name) = match path.split_once('/') {
        Some((namespace, name)) => (namespace.to_owned(), name),
        None => (file("namespace")?.trim().to_owned(), path),
    };
    let valid = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.'));
    if !valid(&namespace) || !valid(name) {
        return Err(Failure::Permanent("expected <namespace>/<name>".into()));
    }
    let (host, port) = (env("KUBERNETES_SERVICE_HOST")?, env("KUBERNETES_SERVICE_PORT")?);
    let authority = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };

    let server = ServerName::try_from(host).map_err(|e| Failure::Permanent(e.to_string()))?;
    let tcp = TcpStream::connect(&authority).await.map_err(|e| temporary(&e))?;
    let tls = TlsConnector::from(Arc::new(client_config(&file("ca.crt")?).map_err(Failure::Permanent)?));
    let stream = tls.connect(server, tcp).await.map_err(|e| temporary(&e))?;
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| temporary(&e))?;
    tokio::spawn(connection);

    let resource = match kind {
        Kind::Secret => "secrets",
        Kind::ConfigMap => "configmaps",
    };
    let request = hyper::Request::get(format!("/api/v1/namespaces/{namespace}/{resource}/{name}"))
        .header("Host", authority)
        .header("Accept", "application/json")
        .header("Authorization", format!("Bearer {}", file("token")?.trim()))
        .body(Empty::<Bytes>::new())
        .map_err(|e| Failure::Permanent(e.to_string()))?;
    let response = sender.send_request(request).await.map_err(|e| temporary(&e))?;
    match response.status() {
        StatusCode::OK => {}
        StatusCode::NOT_FOUND => return Err(Failure::Permanent("not found".into())),
        status => return Err(Failure::Temporary(format!("the Kubernetes API answered {status}"))),
    }
    let body = response.into_body().collect().await.map_err(|e| temporary(&e))?.to_bytes();
    data(kind, &body).map_err(Failure::Permanent)
}

fn data(kind: Kind, body: &[u8]) -> Result<BTreeMap<String, String>, String> {
    #[derive(Deserialize)]
    struct Resource {
        #[serde(default)]
        data: BTreeMap<String, String>,
    }
    let mut data = serde_json::from_slice::<Resource>(body).map_err(|e| format!("unexpected answer: {e}"))?.data;
    if kind == Kind::Secret {
        for (key, value) in &mut data {
            let bytes = BASE64_STANDARD.decode(&*value).map_err(|e| format!("key {key}: {e}"))?;
            *value = String::from_utf8_lossy(&bytes).into_owned();
        }
    }
    Ok(data)
}

fn client_config(ca: &str) -> Result<ClientConfig, String> {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(CertificateDer::pem_slice_iter(ca.as_bytes()).filter_map(Result::ok));
    if roots.is_empty() {
        return Err(format!("no certificate in {ACCOUNT}/ca.crt"));
    }
    Ok(ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secrets_are_decoded_and_keys_may_be_globs() {
        let body = br#"{"kind":"Secret","data":{"b.crt":"Qg==","a.crt":"QQ==","password":"cMOp"}}"#;
        let values = data(Kind::Secret, body).unwrap();
        assert_eq!(select(&values, "password").unwrap(), "p\u{e9}");
        assert_eq!(select(&values, "*.crt").unwrap(), "A\nB");
        assert_eq!(select(&values, "?.crt").unwrap(), "A\nB");
        assert_eq!(select(&values, "crt"), None);
        assert!(data(Kind::ConfigMap, br#"{"kind":"ConfigMap"}"#).unwrap().is_empty());
    }
}
