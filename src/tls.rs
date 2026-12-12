//! TLS for the API server.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::crypto::SupportedKxGroup;
use tokio_rustls::rustls::crypto::aws_lc_rs::{self, ALL_CIPHER_SUITES, ALL_KX_GROUPS, DEFAULT_KX_GROUPS};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, CipherSuite, ServerConfig, SupportedCipherSuite, SupportedProtocolVersion};
use tokio_rustls::server::TlsStream;

use crate::config::Tls;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Yields connections whose handshake is complete. Handshakes run concurrently, so a slow client blocks nobody.
pub struct TlsListener {
    ready: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    local: SocketAddr,
}

impl TlsListener {
    pub fn new(tcp: TcpListener, tls: &Tls) -> Result<Self, String> {
        let acceptor = TlsAcceptor::from(Arc::new(server_config(tls)?));
        let local = tcp.local_addr().map_err(|e| e.to_string())?;
        let (tx, ready) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut tcp = tcp;
            while !tx.is_closed() {
                let (stream, peer) = Listener::accept(&mut tcp).await;
                let (acceptor, tx) = (acceptor.clone(), tx.clone());
                tokio::spawn(async move {
                    let _ = stream.set_nodelay(true);
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(stream)) => {
                            // Fails only when the server stopped.
                            let _ = tx.send((stream, peer)).await;
                        }
                        Ok(Err(e)) => tracing::debug!("TLS handshake with {peer} failed: {e}"),
                        Err(_) => tracing::debug!("TLS handshake with {peer} timed out"),
                    }
                });
            }
        });
        Ok(TlsListener { ready, local })
    }
}

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready.recv().await {
            Some(connection) => connection,
            // The accepting task only ends after this listener.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local)
    }
}

/// Default order of the JDK, which the Java bridge imposes on clients. ChaCha20 comes before AES-128 only with RSA.
const JDK_ORDER: &[&str] = &[
    "TLS_AES_256_GCM_SHA384",
    "TLS_AES_128_GCM_SHA256",
    "TLS_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
    "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
];

/// IANA name, as Java uses it, of a suite known to rustls, which calls TLS 1.3 suites `TLS13_*`.
fn java_name(suite: CipherSuite) -> Option<String> {
    let name = suite.as_str()?;
    Some(name.strip_prefix("TLS13_").map_or_else(|| name.to_owned(), |rest| format!("TLS_{rest}")))
}

/// Iteration order of a `java.util.HashSet` filled one name after the other: the Java bridge keeps its cipher suites
/// in one, and the JDK prefers them in that order.
fn java_hash_order(names: &[String]) -> Vec<String> {
    let mut unique: Vec<&String> = Vec::new();
    for name in names {
        if !unique.contains(&name) {
            unique.push(name);
        }
    }
    let mut capacity = 16;
    while unique.len() > capacity * 3 / 4 {
        capacity *= 2;
    }
    let bucket = |s: &str| {
        let hash = s.encode_utf16().fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c))) as u32;
        (hash ^ (hash >> 16)) as usize & (capacity - 1)
    };
    // Stable: names in one bucket stay in the order they were added.
    unique.sort_by_key(|name| bucket(name));
    unique.into_iter().cloned().collect()
}

fn cipher_suites(names: Option<&[String]>) -> Result<Vec<SupportedCipherSuite>, String> {
    let supported =
        |name: &str| ALL_CIPHER_SUITES.iter().find(|s| java_name(s.suite()).as_deref() == Some(name)).copied();
    let Some(names) = names else { return Ok(JDK_ORDER.iter().filter_map(|n| supported(n)).collect()) };
    let mut suites = Vec::new();
    for name in java_hash_order(names) {
        // Java still accepts the SSL 3 names of suites that TLS renamed.
        let standard = name.strip_prefix("SSL_").map_or_else(|| name.clone(), |rest| format!("TLS_{rest}"));
        match supported(&standard) {
            Some(suite) => suites.push(suite),
            None if (0..=u16::MAX).any(|code| java_name(CipherSuite::from(code)).as_deref() == Some(&standard)) => {
                tracing::warn!("Cipher suite {name} is not supported by this bridge and is not used");
            }
            // Java accepts the configuration, then fails every handshake.
            None => return Err(format!("http.ssl.enabled.cipher.suites: '{name}' is not a cipher suite")),
        }
    }
    if suites.is_empty() {
        return Err(format!(
            "http.ssl.enabled.cipher.suites: none is supported by this bridge, which knows {}",
            JDK_ORDER.join(", ")
        ));
    }
    Ok(suites)
}

/// Java ignores names it does not know; the client's order decides, in Java as here.
fn kx_groups(names: Option<&[String]>) -> Result<Vec<&'static dyn SupportedKxGroup>, String> {
    let Some(names) = names else { return Ok(DEFAULT_KX_GROUPS.to_vec()) };
    let mut groups: Vec<&'static dyn SupportedKxGroup> = Vec::new();
    for name in names {
        let found = ALL_KX_GROUPS.iter().find(|g| g.name().as_str().is_some_and(|n| n.eq_ignore_ascii_case(name)));
        match found {
            Some(group) if !groups.iter().any(|g| g.name() == group.name()) => groups.push(*group),
            Some(_) => {}
            None => tracing::warn!("Named group '{name}' is unknown or not supported by this bridge and is not used"),
        }
    }
    if groups.is_empty() {
        let known: Vec<&str> = ALL_KX_GROUPS.iter().filter_map(|g| g.name().as_str()).collect();
        return Err(format!(
            "http.ssl.named.groups: none is supported by this bridge, which knows {}",
            known.join(", ")
        ));
    }
    Ok(groups)
}

/// A version without any of its suites cannot be negotiated; Java answers such clients with protocol_version.
fn versions(tls: &Tls, suites: &[SupportedCipherSuite]) -> Result<Vec<&'static SupportedProtocolVersion>, String> {
    let has = |v: &SupportedProtocolVersion| suites.iter().any(|s| s.version() == v);
    let mut versions: Vec<&'static SupportedProtocolVersion> = Vec::new();
    if tls.tls13 && has(&rustls::version::TLS13) {
        versions.push(&rustls::version::TLS13);
    }
    if tls.tls12 && has(&rustls::version::TLS12) {
        versions.push(&rustls::version::TLS12);
    }
    if versions.is_empty() {
        return Err(
            "http.ssl.enabled.protocols and http.ssl.enabled.cipher.suites have no TLS version in common".into()
        );
    }
    Ok(versions)
}

fn server_config(tls: &Tls) -> Result<ServerConfig, String> {
    let certificates = CertificateDer::pem_slice_iter(&tls.cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("invalid TLS certificate: {e}"))?;
    let key = PrivateKeyDer::from_pem_slice(&tls.key_pem).map_err(|e| format!("invalid TLS private key: {e}"))?;
    let mut provider = aws_lc_rs::default_provider();
    provider.cipher_suites = cipher_suites(tls.cipher_suites.as_deref())?;
    provider.kx_groups = kx_groups(tls.named_groups.as_deref())?;
    let versions = versions(tls, &provider.cipher_suites)?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&versions)
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .map_err(|e| format!("TLS certificate and key do not work together: {e}"))?;
    // Like the JDK, the server's order of cipher suites decides.
    config.ignore_client_order = true;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(list: &str) -> Vec<String> {
        list.split(',').map(str::to_owned).collect()
    }

    fn suite_names(suites: &[SupportedCipherSuite]) -> Vec<String> {
        suites.iter().filter_map(|s| java_name(s.suite())).collect()
    }

    #[test]
    fn hash_order_matches_java() {
        // Order observed in the Java bridge.
        let list = names(
            "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256,\
             TLS_AES_256_GCM_SHA384,TLS_AES_128_GCM_SHA256",
        );
        assert_eq!(
            java_hash_order(&list),
            names(
                "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,TLS_AES_128_GCM_SHA256,TLS_AES_256_GCM_SHA384,\
                 TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"
            )
        );
    }

    #[test]
    fn suites() {
        assert_eq!(suite_names(&cipher_suites(None).unwrap()), JDK_ORDER);
        let chosen = cipher_suites(Some(&names("TLS_AES_256_GCM_SHA384,TLS_DHE_RSA_WITH_AES_128_GCM_SHA256"))).unwrap();
        assert_eq!(suite_names(&chosen), ["TLS_AES_256_GCM_SHA384"]);
        for bad in ["BOGUS", "TLS_AES_256_GCM_SHA384, TLS_AES_128_GCM_SHA256", "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256"] {
            assert!(cipher_suites(Some(&names(bad))).is_err(), "{bad}");
        }
    }

    #[test]
    fn groups() {
        let chosen = kx_groups(Some(&names("secp384r1,bogus, x25519,X25519MLKEM768,x448,secp384r1"))).unwrap();
        let chosen: Vec<_> = chosen.iter().filter_map(|g| g.name().as_str()).collect();
        assert_eq!(chosen, ["secp384r1", "X25519MLKEM768"]);
        assert!(kx_groups(Some(&names("ffdhe2048"))).is_err());
    }

    #[test]
    fn versions_follow_suites() {
        let tls = |tls12, tls13| Tls {
            cert_pem: Vec::new(),
            key_pem: Vec::new(),
            tls12,
            tls13,
            cipher_suites: None,
            named_groups: None,
        };
        let tls13_only = cipher_suites(Some(&names("TLS_AES_256_GCM_SHA384"))).unwrap();
        let both = cipher_suites(None).unwrap();
        assert_eq!(versions(&tls(true, true), &tls13_only).unwrap(), [&rustls::version::TLS13]);
        assert_eq!(versions(&tls(true, true), &both).unwrap(), [&rustls::version::TLS13, &rustls::version::TLS12]);
        assert!(versions(&tls(true, false), &tls13_only).unwrap_err().contains("no TLS version in common"));
    }
}
