//! TLS settings of the Kafka clients in the names of the Java client.
//!
//! librdkafka passes `ssl.cipher.suites` to OpenSSL as a cipher list, which only covers TLS 1.2 and older, and has no
//! setting for TLS 1.3 cipher suites or protocol versions. Those are applied to the whole process instead, through
//! the `system_default` section of an OpenSSL configuration derived from the system one, which OpenSSL applies to
//! every TLS context it creates. The API server (see tls.rs) sets versions, suites and groups on its own context, so that
//! these restrictions do not reach it.

use std::ffi::{CStr, CString, c_char, c_int, c_long, c_void};
use std::fmt::Write as _;
use std::path::PathBuf;

use crate::config::Props;

unsafe extern "C" {
    fn OPENSSL_cipher_name(rfc_name: *const c_char) -> *const c_char;
    fn OPENSSL_INIT_new() -> *mut c_void;
    fn OPENSSL_INIT_set_config_filename(settings: *mut c_void, name: *const c_char) -> c_int;
    fn OPENSSL_INIT_set_config_file_flags(settings: *mut c_void, flags: u64);
    fn OPENSSL_INIT_free(settings: *mut c_void);
    fn OPENSSL_init_ssl(opts: u64, settings: *const c_void) -> c_int;
    fn CONF_get1_default_config_file() -> *mut c_char;
    fn CRYPTO_free(ptr: *mut c_void, file: *const c_char, line: c_int);
    fn NCONF_new(method: *mut c_void) -> *mut c_void;
    fn NCONF_free(conf: *mut c_void);
    fn NCONF_load(conf: *mut c_void, file: *const c_char, eline: *mut c_long) -> c_int;
    fn NCONF_get_string(conf: *const c_void, group: *const c_char, name: *const c_char) -> *mut c_char;
    fn NCONF_get_section(conf: *const c_void, section: *const c_char) -> *mut c_void;
    fn OPENSSL_sk_num(stack: *const c_void) -> c_int;
    fn OPENSSL_sk_value(stack: *const c_void, index: c_int) -> *mut c_void;
    fn ERR_clear_error();
    fn TLS_client_method() -> *const c_void;
    fn SSL_CTX_new(method: *const c_void) -> *mut c_void;
    fn SSL_CTX_free(ctx: *mut c_void);
    fn SSL_CTX_ctrl(ctx: *mut c_void, cmd: c_int, larg: c_long, parg: *mut c_void) -> c_long;
    fn SSL_CTX_get_ciphers(ctx: *const c_void) -> *mut c_void;
    fn SSL_CIPHER_get_name(cipher: *const c_void) -> *const c_char;
    fn SSL_CIPHER_get_version(cipher: *const c_void) -> *const c_char;
}

#[repr(C)]
struct ConfValue {
    section: *mut c_char,
    name: *mut c_char,
    value: *mut c_char,
}

const OPENSSL_INIT_LOAD_CONFIG: u64 = 0x40;
const CONF_MFLAGS_DEFAULT_SECTION: u64 = 0x20;
const SSL_CTRL_GET_MIN_PROTO_VERSION: c_int = 130;
const SSL_CTRL_GET_MAX_PROTO_VERSION: c_int = 131;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Version {
    Tls1,
    Tls11,
    Tls12,
    Tls13,
}

impl Version {
    /// Java protocol name, also understood by OpenSSL.
    fn parse(name: &str) -> Option<Self> {
        match name {
            "TLSv1" => Some(Version::Tls1),
            "TLSv1.1" => Some(Version::Tls11),
            "TLSv1.2" => Some(Version::Tls12),
            "TLSv1.3" => Some(Version::Tls13),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Version::Tls1 => "TLSv1",
            Version::Tls11 => "TLSv1.1",
            Version::Tls12 => "TLSv1.2",
            Version::Tls13 => "TLSv1.3",
        }
    }

    /// Protocol number in OpenSSL, such as `TLS1_2_VERSION`.
    fn number(self) -> c_long {
        0x0301 + self as c_long
    }
}

/// Restrictions that only OpenSSL itself can apply, for all clients of the process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limits {
    pub min: Version,
    pub max: Version,
    /// TLS 1.3 cipher suites. `None` keeps those of the system.
    pub suites13: Option<Vec<String>>,
}

/// Name of a cipher suite in OpenSSL, from its IANA name as Java uses it. `None` for signaling values, which OpenSSL
/// sends on its own.
pub fn openssl_name(java: &str) -> Result<Option<String>, String> {
    if matches!(java, "TLS_EMPTY_RENEGOTIATION_INFO_SCSV" | "TLS_FALLBACK_SCSV") {
        return Ok(None);
    }
    // Java still accepts the SSL 3 names of suites that TLS renamed.
    let standard = java.strip_prefix("SSL_").map_or_else(|| java.to_owned(), |rest| format!("TLS_{rest}"));
    let unknown = || format!("ssl.cipher.suites: {java} is not a cipher suite known to OpenSSL");
    let c = CString::new(standard).map_err(|_| unknown())?;
    // SAFETY: a lookup in static tables of libssl; the result is a static string.
    let name = unsafe { CStr::from_ptr(OPENSSL_cipher_name(c.as_ptr())) }.to_string_lossy().into_owned();
    if name == "(NONE)" { Err(unknown()) } else { Ok(Some(name)) }
}

/// TLS 1.3 suites have no key exchange in their name.
pub fn is_tls13(java: &str) -> bool {
    !java.contains("_WITH_")
}

/// The Java list split into TLS 1.2 suites, in OpenSSL names, and TLS 1.3 suites. `None` without a list.
/// TLS 1.2 suites in OpenSSL names, TLS 1.3 suites.
type Suites = (Vec<String>, Vec<String>);

fn cipher_suites(props: &Props) -> Result<Option<Suites>, String> {
    let Some(list) = props.get("ssl.cipher.suites") else { return Ok(None) };
    let names: Vec<&str> = list.split(',').map(str::trim).filter(|n| !n.is_empty()).collect();
    if names.is_empty() {
        return Ok(None);
    }
    let (mut tls12, mut tls13) = (Vec::new(), Vec::new());
    for name in names {
        if let Some(openssl) = openssl_name(name)? {
            if is_tls13(name) { tls13.push(openssl) } else { tls12.push(openssl) }
        }
    }
    Ok(Some((tls12, tls13)))
}

/// Value of librdkafka's `ssl.cipher.suites`: the TLS 1.2 part of the Java list. `None` leaves the system default.
pub fn cipher_list(props: &Props) -> Result<Option<String>, String> {
    Ok(cipher_suites(props)?.map(|(tls12, _)| tls12.join(":")).filter(|l| !l.is_empty()))
}

fn uses_tls(props: &Props) -> bool {
    props.get("security.protocol").is_some_and(|p| matches!(p.trim().to_ascii_uppercase().as_str(), "SSL" | "SASL_SSL"))
}

/// Process-wide restrictions asked for by one client. `None` keeps the system defaults, which match those of Java.
pub fn limits(props: &Props) -> Result<Option<Limits>, String> {
    let enabled = match props.get("ssl.enabled.protocols") {
        None => vec![Version::Tls12, Version::Tls13],
        Some(list) => list
            .split(',')
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .map(|n| Version::parse(n).ok_or(format!("ssl.enabled.protocols: {n} is not supported")))
            .collect::<Result<_, _>>()?,
    };
    let (Some(&lowest), Some(&highest)) = (enabled.iter().min(), enabled.iter().max()) else {
        return Err("ssl.enabled.protocols is empty".into());
    };
    let (mut min, mut max) = (lowest, highest);
    // OpenSSL only knows a range of versions.
    if let Some(gap) = [Version::Tls1, Version::Tls11, Version::Tls12, Version::Tls13]
        .into_iter()
        .find(|v| (min..=max).contains(v) && !enabled.contains(v))
    {
        return Err(format!("ssl.enabled.protocols: a list without {} in between is not supported", gap.name()));
    }
    // With TLSv1.2 Java does not use TLS 1.3, even when it is enabled.
    if let Some(protocol) = props.get("ssl.protocol").map(|p| p.trim()) {
        let cap = match protocol {
            "TLS" => Version::Tls13,
            other => Version::parse(other).ok_or(format!("ssl.protocol: {other} is not supported"))?,
        };
        max = max.min(cap);
    }
    let mut suites13 = None;
    if let Some((tls12, tls13)) = cipher_suites(props)? {
        // A version without any of its suites cannot be negotiated.
        if tls13.is_empty() {
            max = max.min(Version::Tls12);
        } else {
            suites13 = Some(tls13);
        }
        if tls12.is_empty() {
            min = min.max(Version::Tls13);
        }
    }
    let limits = Limits { min, max, suites13 };
    let default = Limits { min: Version::Tls12, max: Version::Tls13, suites13: None };
    Ok((limits != default).then_some(limits))
}

/// Applies the restrictions of the clients in use to OpenSSL. Must run before the first Kafka client is created.
pub fn configure(clients: &[(&str, &Props)]) -> Result<(), String> {
    let mut chosen: Option<(&str, Option<Limits>)> = None;
    for (scope, props) in clients.iter().filter(|(_, p)| uses_tls(p)) {
        let wanted = limits(props).map_err(|e| format!("kafka.{scope}{e}"))?;
        match &chosen {
            None => chosen = Some((scope, wanted)),
            Some((first, limits)) if *limits != wanted => {
                return Err(format!(
                    "kafka.{first}* and kafka.{scope}* ask for different TLS versions or TLS 1.3 cipher suites; \
                     this bridge applies one choice to all Kafka clients"
                ));
            }
            Some(_) => {}
        }
    }
    let Some((_, Some(limits))) = chosen else { return Ok(()) };
    load(&limits)?;
    verify(&limits)?;
    tracing::info!(
        "Kafka clients use {} to {}{}",
        limits.min.name(),
        limits.max.name(),
        limits.suites13.as_ref().map_or(String::new(), |s| format!(", TLS 1.3 cipher suites {}", s.join(":")))
    );
    Ok(())
}

/// The system configuration file, the section that holds its default TLS settings and these settings.
struct System {
    file: Option<String>,
    init_section: Option<String>,
    tls: Vec<(String, String)>,
}

fn system() -> System {
    let mut system = System { file: None, init_section: None, tls: Vec::new() };
    // SAFETY: plain calls into libcrypto; strings returned by NCONF belong to `conf` and are copied before it is freed.
    unsafe {
        let file = CONF_get1_default_config_file();
        if file.is_null() {
            return system;
        }
        let path = CStr::from_ptr(file).to_owned();
        CRYPTO_free(file.cast(), c"openssl.rs".as_ptr(), 0);
        let conf = NCONF_new(std::ptr::null_mut());
        let mut line: c_long = 0;
        if !conf.is_null() && NCONF_load(conf, path.as_ptr(), &mut line) == 1 {
            system.file = Some(path.to_string_lossy().into_owned());
            let get = |group: Option<&CStr>, name: &CStr| {
                let v = NCONF_get_string(conf, group.map_or(std::ptr::null(), CStr::as_ptr), name.as_ptr());
                (!v.is_null()).then(|| CStr::from_ptr(v).to_owned())
            };
            let init = get(None, c"openssl_conf");
            let ssl = init.as_deref().and_then(|i| get(Some(i), c"ssl_conf"));
            let tls = ssl.as_deref().and_then(|s| get(Some(s), c"system_default"));
            if let Some(tls) = tls {
                let values = NCONF_get_section(conf, tls.as_ptr());
                for i in 0..if values.is_null() { 0 } else { OPENSSL_sk_num(values) } {
                    let v = &*OPENSSL_sk_value(values, i).cast::<ConfValue>();
                    let text = |p: *mut c_char| CStr::from_ptr(p).to_string_lossy().into_owned();
                    system.tls.push((text(v.name), text(v.value)));
                }
            }
            system.init_section = init.map(|i| i.to_string_lossy().into_owned());
        }
        if !conf.is_null() {
            NCONF_free(conf);
        }
        // Lookups of missing names leave errors behind, which would be reported with the next real one.
        ERR_clear_error();
    }
    system
}

/// Escapes a value for an OpenSSL configuration file.
fn escape(value: &str) -> String {
    value.chars().fold(String::new(), |mut out, c| {
        if matches!(c, '\\' | '"' | '\'' | '$' | '#') {
            out.push('\\');
        }
        out.push(c);
        out
    })
}

/// The system configuration with its default TLS settings replaced by a copy carrying the restrictions.
fn derived_config(system: &System, limits: &Limits) -> String {
    let mut out = String::from("# Generated by kafka-bridge-rs\n");
    if let Some(file) = &system.file {
        let _ = writeln!(out, ".include {}", escape(file));
    }
    match &system.init_section {
        Some(init) => {
            let _ = writeln!(out, "[ {init} ]");
        }
        None => out.push_str("[ default ]\nopenssl_conf = kbrs_init\n[ kbrs_init ]\n"),
    }
    out.push_str("ssl_conf = kbrs_ssl\n[ kbrs_ssl ]\nsystem_default = kbrs_tls\n[ kbrs_tls ]\n");
    let replaced = |name: &str| {
        let name = name.strip_prefix("TLS.").unwrap_or(name);
        ["MinProtocol", "MaxProtocol"].iter().any(|r| r.eq_ignore_ascii_case(name))
            || (limits.suites13.is_some() && name.eq_ignore_ascii_case("Ciphersuites"))
    };
    for (name, value) in system.tls.iter().filter(|(n, _)| !replaced(n)) {
        let _ = writeln!(out, "{name} = {}", escape(value));
    }
    let _ = writeln!(out, "MinProtocol = {}\nMaxProtocol = {}", limits.min.name(), limits.max.name());
    if let Some(suites) = &limits.suites13 {
        let _ = writeln!(out, "Ciphersuites = {}", suites.join(":"));
    }
    out
}

fn load(limits: &Limits) -> Result<(), String> {
    let text = derived_config(&system(), limits);
    let path: PathBuf = std::env::temp_dir().join(format!("kafka-bridge-rs-openssl-{}.cnf", uuid::Uuid::new_v4()));
    std::fs::write(&path, text).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    let name = CString::new(path.to_string_lossy().as_bytes()).map_err(|e| e.to_string())?;
    // SAFETY: OpenSSL reads the file during the call; `settings` is freed afterwards.
    let loaded = unsafe {
        let settings = OPENSSL_INIT_new();
        if settings.is_null() {
            0
        } else {
            OPENSSL_INIT_set_config_filename(settings, name.as_ptr());
            OPENSSL_INIT_set_config_file_flags(settings, CONF_MFLAGS_DEFAULT_SECTION);
            let loaded = OPENSSL_init_ssl(OPENSSL_INIT_LOAD_CONFIG, settings);
            OPENSSL_INIT_free(settings);
            ERR_clear_error();
            loaded
        }
    };
    let _ = std::fs::remove_file(&path);
    if loaded == 1 { Ok(()) } else { Err("OpenSSL refused the TLS settings of the Kafka clients".into()) }
}

/// Suites that the system's crypto policy allows, in OpenSSL names. Those of TLS 1.3 are read from the configuration, as
/// new contexts may carry the restrictions of the Kafka clients; `None` allows all.
pub fn system_suites() -> Result<(Vec<String>, Option<Vec<String>>), String> {
    let tls12 = context_settings()?.3;
    let tls13 = system()
        .tls
        .into_iter()
        .find(|(name, _)| name.strip_prefix("TLS.").unwrap_or(name).eq_ignore_ascii_case("Ciphersuites"));
    Ok((tls12, tls13.map(|(_, list)| list.split(':').map(|s| s.trim().to_owned()).collect())))
}

/// Versions, TLS 1.3 suites and other suites.
type Settings = (c_long, c_long, Vec<String>, Vec<String>);

/// What a new TLS context gets.
fn context_settings() -> Result<Settings, String> {
    // SAFETY: the context is created and freed here; cipher names are static strings.
    unsafe {
        let ctx = SSL_CTX_new(TLS_client_method());
        if ctx.is_null() {
            ERR_clear_error();
            return Err("OpenSSL cannot create a TLS context".into());
        }
        let min = SSL_CTX_ctrl(ctx, SSL_CTRL_GET_MIN_PROTO_VERSION, 0, std::ptr::null_mut());
        let max = SSL_CTX_ctrl(ctx, SSL_CTRL_GET_MAX_PROTO_VERSION, 0, std::ptr::null_mut());
        let ciphers = SSL_CTX_get_ciphers(ctx);
        let (mut tls13, mut others) = (Vec::new(), Vec::new());
        for i in 0..if ciphers.is_null() { 0 } else { OPENSSL_sk_num(ciphers) } {
            let cipher = OPENSSL_sk_value(ciphers, i);
            let name = CStr::from_ptr(SSL_CIPHER_get_name(cipher)).to_string_lossy().into_owned();
            let is_tls13 = CStr::from_ptr(SSL_CIPHER_get_version(cipher)) == c"TLSv1.3";
            if is_tls13 { tls13.push(name) } else { others.push(name) }
        }
        SSL_CTX_free(ctx);
        Ok((min, max, tls13, others))
    }
}

/// OpenSSL loads its configuration once: it fails to apply the restrictions if something initialized it before.
fn verify(limits: &Limits) -> Result<(), String> {
    let (min, max, tls13, _) = context_settings()?;
    let suites_ok = limits.suites13.as_ref().is_none_or(|wanted| {
        let mut got = tls13.clone();
        let mut wanted = wanted.clone();
        got.sort();
        wanted.sort();
        got == wanted
    });
    if min != limits.min.number() || max != limits.max.number() || !suites_ok {
        return Err(format!(
            "OpenSSL did not apply the TLS settings of the Kafka clients (versions {min:#x} to {max:#x}, TLS 1.3 \
             suites {tls13:?})"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(items: &[(&str, &str)]) -> Props {
        items.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn cipher_names() {
        let p = props(&[(
            "ssl.cipher.suites",
            "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, TLS_AES_256_GCM_SHA384,SSL_RSA_WITH_AES_128_CBC_SHA,\
             TLS_EMPTY_RENEGOTIATION_INFO_SCSV",
        )]);
        assert_eq!(cipher_list(&p).unwrap().as_deref(), Some("ECDHE-RSA-AES128-GCM-SHA256:AES128-SHA"));
        assert_eq!(cipher_list(&props(&[("ssl.cipher.suites", "TLS_AES_128_GCM_SHA256")])).unwrap(), None);
        assert_eq!(cipher_list(&props(&[("ssl.cipher.suites", "")])).unwrap(), None);
        assert!(cipher_list(&props(&[("ssl.cipher.suites", "ECDHE-RSA-AES128-GCM-SHA256")])).is_err());
    }

    #[test]
    fn limits_follow_java() {
        let limits = |p: &[(&str, &str)]| limits(&props(p)).unwrap();
        let range = |min, max, suites13: Option<&[&str]>| {
            Some(Limits { min, max, suites13: suites13.map(|s| s.iter().map(|x| x.to_string()).collect()) })
        };
        assert_eq!(limits(&[]), None);
        assert_eq!(limits(&[("ssl.enabled.protocols", "TLSv1.3,TLSv1.2"), ("ssl.protocol", "TLSv1.3")]), None);
        assert_eq!(limits(&[("ssl.enabled.protocols", "TLSv1.2")]), range(Version::Tls12, Version::Tls12, None));
        assert_eq!(limits(&[("ssl.protocol", "TLSv1.2")]), range(Version::Tls12, Version::Tls12, None));
        assert_eq!(
            limits(&[("ssl.cipher.suites", "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384")]),
            range(Version::Tls12, Version::Tls12, None)
        );
        assert_eq!(
            limits(&[("ssl.cipher.suites", "TLS_AES_256_GCM_SHA384")]),
            range(Version::Tls13, Version::Tls13, Some(&["TLS_AES_256_GCM_SHA384"]))
        );
        // Nothing can be negotiated, as in Java, where the handshake fails.
        assert_eq!(
            limits(&[("ssl.enabled.protocols", "TLSv1.3"), ("ssl.cipher.suites", "TLS_RSA_WITH_AES_128_GCM_SHA256")]),
            range(Version::Tls13, Version::Tls12, None)
        );
        for bad in [
            ("ssl.enabled.protocols", "SSLv3"),
            ("ssl.enabled.protocols", "TLSv1.1,TLSv1.3"),
            ("ssl.enabled.protocols", ""),
            ("ssl.protocol", "SSL"),
            ("ssl.cipher.suites", "NOT_A_SUITE"),
        ] {
            assert!(super::limits(&props(&[bad])).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn clients_must_agree() {
        let tls = |extra: &[(&str, &str)]| {
            let mut p = props(&[("security.protocol", "SSL")]);
            p.extend(props(extra));
            p
        };
        let tls12 = tls(&[("ssl.enabled.protocols", "TLSv1.2")]);
        let plain = props(&[("ssl.enabled.protocols", "TLSv1.3")]);
        let error = configure(&[("producer.", &tls12), ("consumer.", &tls(&[]))]).unwrap_err();
        assert!(error.contains("kafka.producer.* and kafka.consumer.*"), "{error}");
        // Clients without TLS and clients with the default settings leave OpenSSL alone.
        assert!(configure(&[("producer.", &tls(&[])), ("admin.", &plain)]).is_ok());
    }

    #[test]
    fn derived_configuration() {
        let system = System {
            file: Some("/etc/pki/tls/openssl.cnf".into()),
            init_section: Some("openssl_init".into()),
            tls: vec![
                ("CipherString".into(), "@SECLEVEL=2:kEECDH".into()),
                ("Ciphersuites".into(), "TLS_AES_256_GCM_SHA384".into()),
                ("TLS.MinProtocol".into(), "TLSv1.2".into()),
                ("Groups".into(), "*X25519:secp256r1".into()),
            ],
        };
        let limits =
            Limits { min: Version::Tls13, max: Version::Tls13, suites13: Some(vec!["TLS_AES_128_GCM_SHA256".into()]) };
        assert_eq!(
            derived_config(&system, &limits),
            "# Generated by kafka-bridge-rs\n.include /etc/pki/tls/openssl.cnf\n[ openssl_init ]\nssl_conf = kbrs_ssl\n\
             [ kbrs_ssl ]\nsystem_default = kbrs_tls\n[ kbrs_tls ]\nCipherString = @SECLEVEL=2:kEECDH\n\
             Groups = *X25519:secp256r1\nMinProtocol = TLSv1.3\nMaxProtocol = TLSv1.3\n\
             Ciphersuites = TLS_AES_128_GCM_SHA256\n"
        );
        let bare = System { file: None, init_section: None, tls: Vec::new() };
        assert!(derived_config(&bare, &limits).contains("[ default ]\nopenssl_conf = kbrs_init\n[ kbrs_init ]\n"));
        assert_eq!(escape(r#"a$b#c"d\"#), r#"a\$b\#c\"d\\"#);
    }

    /// OpenSSL is configured once per process, so this runs in a process of its own.
    #[test]
    fn openssl_applies_limits() {
        const CHILD: &str = "KBRS_OPENSSL_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "openssl::tests::openssl_applies_limits", "--nocapture"])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let client = props(&[
            ("security.protocol", "SASL_SSL"),
            ("ssl.cipher.suites", "TLS_AES_128_GCM_SHA256,TLS_CHACHA20_POLY1305_SHA256"),
        ]);
        configure(&[("producer.", &client), ("admin.", &client)]).unwrap();
        let (min, max, mut tls13, _) = context_settings().unwrap();
        tls13.sort();
        assert_eq!((min, max), (Version::Tls13.number(), Version::Tls13.number()));
        assert_eq!(tls13, ["TLS_AES_128_GCM_SHA256", "TLS_CHACHA20_POLY1305_SHA256"]);
    }
}
