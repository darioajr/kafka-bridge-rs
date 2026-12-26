//! Form posts to token endpoints, blocking. Each request runs on a thread of its own, so that it can be made from
//! the server's runtime, from a blocking task or from a librdkafka thread alike.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::client::WebPkiServerVerifier;
use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio_rustls::rustls::{
    self, CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};

/// How the token endpoint's certificate is checked.
#[derive(Clone, Debug)]
pub struct Trust {
    /// PEM certificates; `None` uses those of the system, as Java uses those of the JDK.
    pub certificates: Option<String>,
    pub check_hostname: bool,
}

impl Trust {
    /// From Java truststore settings named `<prefix>truststore.location`, `.type`, `.certificates` and
    /// `<prefix>endpoint.identification.algorithm`, where an empty algorithm turns the host name check off.
    pub fn from_settings(get: impl Fn(&str) -> Option<String>, prefix: &str) -> Result<Self, String> {
        let key = |k: &str| format!("{prefix}{k}");
        let certificates = match (get(&key("truststore.certificates")), get(&key("truststore.location"))) {
            (Some(pem), _) => Some(pem),
            (None, Some(path)) => match get(&key("truststore.type")) {
                Some(t) if t.trim().eq_ignore_ascii_case("PEM") => Some(
                    std::fs::read_to_string(&path)
                        .map_err(|e| format!("{}: cannot read {path}: {e}", key("truststore.location")))?,
                ),
                kind => {
                    let kind = kind.unwrap_or_else(|| "JKS".into());
                    let password = get(&key("truststore.password"));
                    Some(crate::stores::load(&path, kind.trim(), password.as_deref(), None)?.trusted_pem())
                }
            },
            (None, None) => None,
        };
        let algorithm = get(&key("endpoint.identification.algorithm"));
        Ok(Trust { certificates, check_hostname: algorithm.is_none_or(|a| !a.trim().is_empty()) })
    }

    fn client_config(&self) -> Result<ClientConfig, String> {
        let mut roots = RootCertStore::empty();
        let pem = match &self.certificates {
            Some(pem) => pem.clone(),
            None => system_certificates()?,
        };
        roots.add_parsable_certificates(CertificateDer::pem_slice_iter(pem.as_bytes()).filter_map(Result::ok));
        if roots.is_empty() {
            return Err("no trusted certificate for the token endpoint".into());
        }
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?;
        let config = if self.check_hostname {
            builder.with_root_certificates(roots).with_no_client_auth()
        } else {
            let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| e.to_string())?;
            builder.dangerous().with_custom_certificate_verifier(Arc::new(AnyHost(verifier))).with_no_client_auth()
        };
        Ok(config)
    }
}

/// The CA bundle of the system; `SSL_CERT_FILE` overrides it as for OpenSSL.
fn system_certificates() -> Result<String, String> {
    let candidates = std::env::var("SSL_CERT_FILE").into_iter().chain(
        ["/etc/pki/tls/certs/ca-bundle.crt", "/etc/ssl/certs/ca-certificates.crt", "/etc/ssl/cert.pem"]
            .map(String::from),
    );
    candidates
        .into_iter()
        .find_map(|path| std::fs::read_to_string(path).ok())
        .ok_or_else(|| "no CA bundle of the system found; set a truststore for the token endpoint".into())
}

/// Checks the certificate chain but not the host name, like an empty `ssl.endpoint.identification.algorithm` in Java.
#[derive(Debug)]
struct AnyHost(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for AnyHost {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.0.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

pub struct Request<'a> {
    pub url: &'a str,
    pub headers: Vec<(&'static str, String)>,
    pub body: String,
    pub trust: &'a Trust,
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
}

/// Status and body of the answer. An error means that there was no answer.
pub fn post(request: &Request<'_>) -> Result<(u16, String), String> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let runtime =
                    tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(|e| e.to_string())?;
                runtime.block_on(send(request))
            })
            .join()
            .unwrap_or_else(|_| Err("the request to the token endpoint failed unexpectedly".into()))
    })
}

async fn send(request: &Request<'_>) -> Result<(u16, String), String> {
    let url = request.url;
    let uri: hyper::Uri = url.parse().map_err(|e| format!("invalid URL {url}: {e}"))?;
    let https = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("https") => true,
        Some(s) if s.eq_ignore_ascii_case("http") => false,
        _ => return Err(format!("{url} is not an http or https URL")),
    };
    let host = uri.host().ok_or_else(|| format!("{url} has no host"))?.trim_matches(['[', ']']).to_owned();
    let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
    let authority = uri.authority().map_or(host.clone(), |a| a.to_string());
    let path = uri.path_and_query().map_or("/", |p| p.as_str());

    let connect = TcpStream::connect((host.as_str(), port));
    let tcp = match request.connect_timeout {
        Some(limit) => tokio::time::timeout(limit, connect).await.map_err(|_| format!("Connect timed out: {url}"))?,
        None => connect.await,
    }
    .map_err(|e| format!("Failed to connect to: {url}: {e}"))?;
    let _ = tcp.set_nodelay(true);

    let exchange = async {
        let mut http = hyper::Request::post(path)
            .header("Host", &authority)
            .header("Content-Length", request.body.len().to_string());
        for (name, value) in &request.headers {
            http = http.header(*name, value);
        }
        let http = http.body(Full::new(Bytes::from(request.body.clone()))).map_err(|e| e.to_string())?;
        let response = if https {
            let name = ServerName::try_from(host.clone()).map_err(|e| format!("{url}: {e}"))?;
            let tls = TlsConnector::from(Arc::new(request.trust.client_config()?));
            let stream = tls.connect(name, tcp).await.map_err(|e| format!("TLS with {url} failed: {e}"))?;
            exchange(stream, http).await?
        } else {
            exchange(tcp, http).await?
        };
        Ok::<_, String>(response)
    };
    match request.read_timeout {
        Some(limit) => tokio::time::timeout(limit, exchange).await.map_err(|_| format!("Read timed out: {url}"))?,
        None => exchange.await,
    }
}

async fn exchange<S>(stream: S, request: hyper::Request<Full<Bytes>>) -> Result<(u16, String), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
    tokio::spawn(connection);
    let response = sender.send_request(request).await.map_err(|e| e.to_string())?;
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.map_err(|e| e.to_string())?.to_bytes();
    Ok((status, String::from_utf8_lossy(&body).into_owned()))
}

/// `java.net.URLEncoder.encode(value, UTF_8)`: form encoding, with `+` for spaces.
pub fn form_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => out.push(byte as char),
            b' ' => out.push('+'),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoding_like_java() {
        assert_eq!(form_encode("a b+c/d:é*~"), "a+b%2Bc%2Fd%3A%C3%A9*%7E");
    }

    #[test]
    fn trust_settings() {
        let get = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.to_string())
        };
        let t = Trust::from_settings(
            get(&[("x.truststore.certificates", "PEM"), ("x.endpoint.identification.algorithm", "")]),
            "x.",
        )
        .unwrap();
        assert_eq!(t.certificates.as_deref(), Some("PEM"));
        assert!(!t.check_hostname);
        assert!(Trust::from_settings(get(&[]), "x.").unwrap().check_hostname);
        assert!(Trust::from_settings(get(&[("x.truststore.location", "/a.p12")]), "x.").is_err());
    }

    #[test]
    fn answers_and_failures() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            let mut request = vec![0; 4096];
            let n = socket.read(&mut request).unwrap();
            socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 7\r\n\r\n{\"e\":1}").unwrap();
            String::from_utf8_lossy(&request[..n]).into_owned()
        });
        let trust = Trust { certificates: None, check_hostname: true };
        let url = format!("http://127.0.0.1:{port}/token?x=1");
        let request = Request {
            url: &url,
            headers: vec![("Content-Type", "application/x-www-form-urlencoded".into())],
            body: "grant_type=client_credentials".into(),
            trust: &trust,
            connect_timeout: Some(Duration::from_secs(5)),
            read_timeout: Some(Duration::from_secs(5)),
        };
        assert_eq!(post(&request).unwrap(), (401, "{\"e\":1}".into()));
        let sent = server.join().unwrap();
        assert!(sent.starts_with("POST /token?x=1 HTTP/1.1\r\n"), "{sent}");
        assert!(sent.ends_with("\r\n\r\ngrant_type=client_credentials"), "{sent}");
        // Not the port above: tests that run at the same time may be given it again.
        let closed = "http://127.0.0.1:1/token";
        assert!(post(&Request { url: closed, ..request }).unwrap_err().starts_with("Failed to connect to:"));
    }
}
