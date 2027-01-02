//! TLS for the API server, with OpenSSL: the suites and groups of the JDK, and the crypto policy and FIPS mode of the
//! system, as for the Kafka clients.

use std::ffi::{CString, c_char, c_int, c_long, c_uchar, c_uint, c_void};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::time::Duration;

use ::openssl::error::ErrorStack;
use ::openssl::pkey::PKey;
use ::openssl::ssl::{
    self, AlpnError, ClientHelloResponse, Ssl, SslContext, SslContextBuilder, SslMethod, SslMode, SslOptions, SslRef,
    SslVersion,
};
use ::openssl::x509::X509;
use axum::serve::Listener;
use foreign_types_shared::ForeignTypeRef;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_openssl::SslStream;
use tokio_rustls::rustls::CipherSuite;

use crate::config::Tls;
use crate::openssl::{is_tls13, openssl_name, system_suites};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Yields connections whose handshake is complete. Handshakes run concurrently, so a slow client blocks nobody.
pub struct TlsListener {
    ready: mpsc::Receiver<(SslStream<TcpStream>, SocketAddr)>,
    local: SocketAddr,
}

impl TlsListener {
    pub fn new(tcp: TcpListener, tls: &Tls) -> Result<Self, String> {
        let context = server_context(tls)?;
        let local = tcp.local_addr().map_err(|e| e.to_string())?;
        let (tx, ready) = mpsc::channel(64);
        tokio::spawn(async move {
            let mut tcp = tcp;
            while !tx.is_closed() {
                let (stream, peer) = Listener::accept(&mut tcp).await;
                let (context, tx) = (context.clone(), tx.clone());
                tokio::spawn(async move {
                    let _ = stream.set_nodelay(true);
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(&context, stream)).await {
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

async fn handshake(context: &SslContext, stream: TcpStream) -> Result<SslStream<TcpStream>, ssl::Error> {
    let mut stream = SslStream::new(Ssl::new(context)?, stream)?;
    Pin::new(&mut stream).accept().await?;
    Ok(stream)
}

impl Listener for TlsListener {
    type Io = SslStream<TcpStream>;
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
    "TLS_DHE_RSA_WITH_AES_256_GCM_SHA384",
    "TLS_DHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
    "TLS_DHE_RSA_WITH_AES_128_GCM_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA384",
    "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA384",
    "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256",
    "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256",
    "TLS_DHE_RSA_WITH_AES_256_CBC_SHA256",
    "TLS_DHE_RSA_WITH_AES_128_CBC_SHA256",
    "TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA",
    "TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA",
    "TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA",
    "TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA",
    "TLS_DHE_RSA_WITH_AES_256_CBC_SHA",
    "TLS_DHE_RSA_WITH_AES_128_CBC_SHA",
    "TLS_RSA_WITH_AES_256_GCM_SHA384",
    "TLS_RSA_WITH_AES_128_GCM_SHA256",
    "TLS_RSA_WITH_AES_256_CBC_SHA256",
    "TLS_RSA_WITH_AES_128_CBC_SHA256",
    "TLS_RSA_WITH_AES_256_CBC_SHA",
    "TLS_RSA_WITH_AES_128_CBC_SHA",
];

/// Named groups of the JDK, with their number in the handshake. OpenSSL reads the same names.
const GROUPS: &[(&str, u16)] = &[
    ("X25519MLKEM768", 4588),
    ("x25519", 29),
    ("secp256r1", 23),
    ("secp384r1", 24),
    ("secp521r1", 25),
    ("x448", 30),
    ("ffdhe2048", 256),
    ("ffdhe3072", 257),
    ("ffdhe4096", 258),
    ("ffdhe6144", 259),
    ("ffdhe8192", 260),
];

type Group = (&'static str, u16);

/// Name in Java of a suite registered by IANA, whether or not OpenSSL has it. rustls calls TLS 1.3 suites `TLS13_*`.
fn is_registered(java: &str) -> bool {
    (0..=u16::MAX).any(|code| {
        CipherSuite::from(code).as_str().is_some_and(|name| match name.strip_prefix("TLS13_") {
            Some(rest) => java.strip_prefix("TLS_") == Some(rest),
            None => java == name,
        })
    })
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

/// The suites to use in order of preference, in Java names.
fn cipher_suites(names: Option<&[String]>) -> Result<Vec<String>, String> {
    let (tls12, tls13) = system_suites()?;
    let allowed = |java: &str| match openssl_name(java) {
        Ok(Some(name)) if is_tls13(java) => tls13.as_ref().is_none_or(|t| t.contains(&name)),
        Ok(Some(name)) => tls12.contains(&name),
        _ => false,
    };
    // Red Hat's policy leaves these out for OpenSSL but not for Java.
    let supported = |java: &str| {
        allowed(java)
            || java.strip_suffix("_AES_256_CBC_SHA384").is_some_and(|k| allowed(&format!("{k}_AES_256_CBC_SHA")))
    };
    let Some(names) = names else {
        return Ok(JDK_ORDER.iter().filter(|n| supported(n)).map(|n| (*n).to_owned()).collect());
    };
    let mut suites = Vec::new();
    for name in java_hash_order(names) {
        // Java still accepts the SSL 3 names of suites that TLS renamed.
        let standard = name.strip_prefix("SSL_").map_or_else(|| name.clone(), |rest| format!("TLS_{rest}"));
        if JDK_ORDER.contains(&standard.as_str()) && supported(&standard) {
            suites.push(standard);
        } else if is_registered(&standard) {
            tracing::warn!("Cipher suite {name} is not supported by this bridge and is not used");
        } else {
            // Java accepts the configuration, then fails every handshake.
            return Err(format!("http.ssl.enabled.cipher.suites: '{name}' is not a cipher suite"));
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
fn groups(names: Option<&[String]>) -> Result<Vec<Group>, String> {
    // In FIPS mode OpenSSL has fewer groups.
    let mut probe = SslContextBuilder::new(SslMethod::tls_server()).map_err(|e| e.to_string())?;
    let mut available = |group: &Group| probe.set_groups_list(group.0).is_ok();
    let Some(names) = names else { return Ok(GROUPS.iter().filter(|g| available(g)).copied().collect()) };
    let mut groups: Vec<Group> = Vec::new();
    for name in names {
        match GROUPS.iter().find(|g| g.0.eq_ignore_ascii_case(name)).filter(|g| available(g)) {
            Some(group) if !groups.contains(group) => groups.push(*group),
            Some(_) => {}
            None => tracing::warn!("Named group '{name}' is unknown or not supported by this bridge and is not used"),
        }
    }
    if groups.is_empty() {
        let known: Vec<&str> = GROUPS.iter().map(|g| g.0).collect();
        return Err(format!(
            "http.ssl.named.groups: none is supported by this bridge, which knows {}",
            known.join(", ")
        ));
    }
    Ok(groups)
}

/// Lowest and highest version. One without any of its suites cannot be negotiated; Java answers such clients with
/// protocol_version.
fn versions(tls: &Tls, suites: &[String]) -> Result<(SslVersion, SslVersion), String> {
    let tls13 = tls.tls13 && suites.iter().any(|s| is_tls13(s));
    let tls12 = tls.tls12 && suites.iter().any(|s| !is_tls13(s));
    match (tls12, tls13) {
        (true, true) => Ok((SslVersion::TLS1_2, SslVersion::TLS1_3)),
        (true, false) => Ok((SslVersion::TLS1_2, SslVersion::TLS1_2)),
        (false, true) => Ok((SslVersion::TLS1_3, SslVersion::TLS1_3)),
        (false, false) => {
            Err("http.ssl.enabled.protocols and http.ssl.enabled.cipher.suites have no TLS version in common".into())
        }
    }
}

unsafe extern "C" {
    fn SSL_CTX_ctrl(ctx: *mut c_void, cmd: c_int, larg: c_long, parg: *mut c_void) -> c_long;
    fn SSL_ctrl(ssl: *mut c_void, cmd: c_int, larg: c_long, parg: *mut c_void) -> c_long;
    fn SSL_client_hello_get0_ext(ssl: *mut c_void, kind: c_uint, out: *mut *const c_uchar, len: *mut usize) -> c_int;
}

const SSL_CTRL_SET_GROUPS_LIST: c_int = 92;
const SSL_CTRL_SET_DH_AUTO: c_int = 118;
const SUPPORTED_GROUPS: c_uint = 10;

/// Numbers of the groups in a `supported_groups` extension: a length, then two bytes each.
fn parse_groups(extension: &[u8]) -> Vec<u16> {
    extension.get(2..).unwrap_or_default().chunks_exact(2).map(|c| u16::from_be_bytes([c[0], c[1]])).collect()
}

/// Groups both sides have, in the client's order, as an OpenSSL list.
fn in_client_order(groups: &[Group], client: &[u16]) -> Option<CString> {
    let common: Vec<&str> = client.iter().filter_map(|id| groups.iter().find(|g| g.1 == *id)).map(|g| g.0).collect();
    if common.is_empty() { None } else { CString::new(common.join(":")).ok() }
}

/// The option that makes the server's order of suites decide does the same for groups, where the JDK follows the client.
/// Each connection therefore gets the groups in the order of its client.
fn follow_client_groups(ssl: &mut SslRef, groups: &[Group]) {
    let ssl = ssl.as_ptr().cast::<c_void>();
    let (mut data, mut len) = (std::ptr::null(), 0);
    // SAFETY: called from the client hello callback, as SSL_client_hello_get0_ext requires; the extension belongs to
    // the connection and is copied before the next call, and OpenSSL copies the list.
    unsafe {
        if SSL_client_hello_get0_ext(ssl, SUPPORTED_GROUPS, &mut data, &mut len) != 1 || data.is_null() {
            return;
        }
        let client = parse_groups(std::slice::from_raw_parts(data, len));
        if let Some(list) = in_client_order(groups, &client) {
            SSL_ctrl(ssl, SSL_CTRL_SET_GROUPS_LIST, 0, list.as_ptr().cast::<c_char>().cast_mut().cast());
        }
    }
}

fn server_context(tls: &Tls) -> Result<SslContext, String> {
    let suites = cipher_suites(tls.cipher_suites.as_deref())?;
    let groups = groups(tls.named_groups.as_deref())?;
    let (min, max) = versions(tls, &suites)?;
    let chain = X509::stack_from_pem(&tls.cert_pem).map_err(|e| format!("invalid TLS certificate: {e}"))?;
    let mut chain = chain.into_iter();
    let certificate = chain.next().ok_or("invalid TLS certificate: no certificate found")?;
    // The callback refuses encrypted keys; without it OpenSSL asks for the password on the terminal.
    let key = PKey::private_key_from_pem_callback(&tls.key_pem, |_| Err(ErrorStack::get()))
        .map_err(|e| format!("invalid TLS private key: {e}"))?;
    let list = |tls13: bool| {
        let names = suites.iter().filter(|s| is_tls13(s) == tls13).filter_map(|s| openssl_name(s).ok().flatten());
        names.collect::<Vec<_>>().join(":")
    };
    let build = || -> Result<SslContextBuilder, ErrorStack> {
        // A new context has the settings of the system and the restrictions of the Kafka clients: replace them all.
        let mut c = SslContextBuilder::new(SslMethod::tls_server())?;
        c.set_min_proto_version(None)?;
        c.set_max_proto_version(Some(max))?;
        c.set_min_proto_version(Some(min))?;
        c.set_ciphersuites(&list(true))?;
        if min == SslVersion::TLS1_2 {
            c.set_cipher_list(&list(false))?;
        }
        c.set_groups_list(&groups.iter().map(|g| g.0).collect::<Vec<_>>().join(":"))?;
        // Like the JDK, the server's order of cipher suites decides.
        c.set_options(SslOptions::CIPHER_SERVER_PREFERENCE | SslOptions::NO_RENEGOTIATION);
        // Idle connections keep no buffers.
        c.set_mode(SslMode::RELEASE_BUFFERS | SslMode::ENABLE_PARTIAL_WRITE | SslMode::ACCEPT_MOVING_WRITE_BUFFER);
        c.set_session_cache_size(1024);
        // SAFETY: a plain setting of a live context. DHE suites need it.
        unsafe { SSL_CTX_ctrl(c.as_ptr().cast(), SSL_CTRL_SET_DH_AUTO, 1, std::ptr::null_mut()) };
        c.set_alpn_select_callback(|_, client| {
            ssl::select_next_proto(b"\x02h2\x08http/1.1", client).ok_or(AlpnError::ALERT_FATAL)
        });
        Ok(c)
    };
    let mut context = build().map_err(|e| format!("OpenSSL refused the TLS settings of the API server: {e}"))?;
    context.set_client_hello_callback(move |ssl, _| {
        follow_client_groups(ssl, &groups);
        Ok(ClientHelloResponse::SUCCESS)
    });
    let mut pair = || -> Result<(), ErrorStack> {
        context.set_certificate(&certificate)?;
        for issuer in chain.by_ref() {
            context.add_extra_chain_cert(issuer)?;
        }
        context.set_private_key(&key)?;
        context.check_private_key()
    };
    pair().map_err(|e| format!("TLS certificate and key do not work together: {e}"))?;
    Ok(context.build())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(list: &str) -> Vec<String> {
        list.split(',').map(str::to_owned).collect()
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
        assert_eq!(cipher_suites(None).unwrap(), JDK_ORDER);
        let chosen = |list: &str| cipher_suites(Some(&names(list)));
        assert_eq!(
            chosen("TLS_AES_256_GCM_SHA384,TLS_ECDH_RSA_WITH_AES_128_GCM_SHA256").unwrap(),
            ["TLS_AES_256_GCM_SHA384"]
        );
        assert_eq!(chosen("SSL_RSA_WITH_AES_128_CBC_SHA").unwrap(), ["TLS_RSA_WITH_AES_128_CBC_SHA"]);
        for bad in ["BOGUS", "TLS_AES_256_GCM_SHA384, TLS_AES_128_GCM_SHA256", "TLS_RSA_WITH_NULL_SHA"] {
            assert!(chosen(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn named_groups() {
        assert_eq!(groups(None).unwrap(), GROUPS);
        let chosen = groups(Some(&names("secp384r1,bogus, x25519,X25519MLKEM768,ffdhe2048,secp384r1"))).unwrap();
        assert_eq!(chosen.iter().map(|g| g.0).collect::<Vec<_>>(), ["secp384r1", "X25519MLKEM768", "ffdhe2048"]);
        assert!(groups(Some(&names("sect163k1"))).is_err());
    }

    #[test]
    fn client_order_of_groups() {
        assert_eq!(parse_groups(&[0, 4, 0, 23, 0, 29]), [23, 29]);
        assert!(parse_groups(&[0]).is_empty());
        let chosen = groups(Some(&names("x25519,secp256r1"))).unwrap();
        assert_eq!(in_client_order(&chosen, &[24, 23, 29]).as_deref(), Some(c"secp256r1:x25519"));
        assert_eq!(in_client_order(&chosen, &[24]), None);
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
        let (v12, v13) = (SslVersion::TLS1_2, SslVersion::TLS1_3);
        let tls13_only = names("TLS_AES_256_GCM_SHA384");
        let both = cipher_suites(None).unwrap();
        assert!(versions(&tls(true, true), &tls13_only).unwrap() == (v13, v13));
        assert!(versions(&tls(true, true), &both).unwrap() == (v12, v13));
        assert!(versions(&tls(true, false), &both).unwrap() == (v12, v12));
        assert!(versions(&tls(true, false), &tls13_only).err().unwrap().contains("no TLS version in common"));
    }
}
