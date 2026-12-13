//! Java key stores and trust stores (JKS and PKCS#12), read into PEM for librdkafka and rustls.
//!
//! As in Java, where `keystore.type.compat` is on by default, the type names the store but the content decides how it is
//! read: a JKS file given as PKCS12 is read, and the other way round.

use std::ffi::{CString, c_char, c_int, c_long, c_uint, c_void};
use std::ptr;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;

/// A private key with its certificate chain, leaf first.
pub struct KeyEntry {
    /// PKCS#8, DER.
    pub key: Vec<u8>,
    pub chain: Vec<Vec<u8>>,
}

#[derive(Default)]
pub struct Store {
    /// Trusted certificates, DER.
    pub certificates: Vec<Vec<u8>>,
    pub keys: Vec<KeyEntry>,
}

impl Store {
    /// The certificates a trust store trusts, as Java's trust managers take them: its trusted entries and the first
    /// certificate of each key entry.
    pub fn trusted_pem(&self) -> String {
        let leaves = self.keys.iter().flat_map(|k| k.chain.first());
        self.certificates.iter().chain(leaves).map(|c| pem("CERTIFICATE", c)).collect()
    }
}

pub fn pem(label: &str, der: &[u8]) -> String {
    let body = STANDARD.encode(der);
    let lines: Vec<&str> = body.as_bytes().chunks(64).map(|c| std::str::from_utf8(c).unwrap_or_default()).collect();
    format!("-----BEGIN {label}-----\n{}\n-----END {label}-----\n", lines.join("\n"))
}

/// Reads the store at `path`. `password` is the store's; `key_password` that of its keys, which defaults to it.
pub fn load(path: &str, kind: &str, password: Option<&str>, key_password: Option<&str>) -> Result<Store, String> {
    let data = std::fs::read(path).map_err(|e| format!("Failed to load SSL keystore {path} of type {kind}: {e}"))?;
    parse(&data, password, key_password).map_err(|e| format!("Failed to load SSL keystore {path} of type {kind}: {e}"))
}

pub fn parse(data: &[u8], password: Option<&str>, key_password: Option<&str>) -> Result<Store, String> {
    match data.get(..4) {
        Some([0xFE, 0xED, 0xFE, 0xED]) => jks(data, password, key_password.or(password)),
        Some([0xCE, 0xCE, 0xCE, 0xCE]) => Err("JCEKS key stores are not supported, use JKS or PKCS12".into()),
        Some([0x30, ..]) => pkcs12(data, password),
        _ => Err("Invalid keystore format".into()),
    }
}

// -- JKS ---------------------------------------------------------------------------------------------------------------

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.at.checked_add(n).filter(|&e| e <= self.data.len()).ok_or("Invalid keystore format")?;
        let out = &self.data[self.at..end];
        self.at = end;
        Ok(out)
    }

    fn u16(&mut self) -> Result<usize, String> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap_or_default()) as usize)
    }

    fn u32(&mut self) -> Result<usize, String> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap_or_default()) as usize)
    }

    /// A string as `DataOutputStream.writeUTF` writes it.
    fn utf(&mut self) -> Result<&'a [u8], String> {
        let n = self.u16()?;
        self.take(n)
    }

    fn certificate(&mut self, version: usize) -> Result<Vec<u8>, String> {
        if version == 2 {
            let kind = self.utf()?;
            if kind != b"X.509" {
                return Err(format!("certificate type {} is not supported", String::from_utf8_lossy(kind)));
            }
        }
        let n = self.u32()?;
        Ok(self.take(n)?.to_vec())
    }
}

/// A password as Java turns it into bytes for JKS: each character as two bytes, big-endian.
fn utf16(password: &str) -> Vec<u8> {
    password.encode_utf16().flat_map(u16::to_be_bytes).collect()
}

fn jks(data: &[u8], password: Option<&str>, key_password: Option<&str>) -> Result<Store, String> {
    if data.len() < 20 {
        return Err("Invalid keystore format".into());
    }
    let (body, digest) = data.split_at(data.len() - 20);
    if let Some(password) = password {
        let mut input = utf16(password);
        input.extend_from_slice(b"Mighty Aphrodite");
        input.extend_from_slice(body);
        if sha1(&input)? != digest {
            return Err("Keystore was tampered with, or password was incorrect".into());
        }
    }
    let mut r = Reader { data: body, at: 4 };
    let version = r.u32()?;
    if version != 1 && version != 2 {
        return Err("Invalid keystore format".into());
    }
    let mut store = Store::default();
    for _ in 0..r.u32()? {
        let tag = r.u32()?;
        let alias = String::from_utf8_lossy(r.utf()?).into_owned();
        r.take(8)?; // creation time
        match tag {
            1 => {
                let n = r.u32()?;
                let protected = r.take(n)?;
                let chain = (0..r.u32()?).map(|_| r.certificate(version)).collect::<Result<Vec<_>, _>>()?;
                let Some(key_password) = key_password else {
                    return Err(format!("no password for the private key {alias}"));
                };
                let key = recover(protected, key_password).map_err(|e| format!("{e} ({alias})"))?;
                store.keys.push(KeyEntry { key, chain });
            }
            2 => store.certificates.push(r.certificate(version)?),
            _ => return Err("Invalid keystore format".into()),
        }
    }
    Ok(store)
}

/// Decrypts a key protected by Sun's `KeyProtector`, held in an `EncryptedPrivateKeyInfo`.
fn recover(protected: &[u8], password: &str) -> Result<Vec<u8>, String> {
    const KEY_PROTECTOR: &[u8] = &[0x2B, 0x06, 0x01, 0x04, 0x01, 0x2A, 0x02, 0x11, 0x01, 0x01];
    let mut info = Der::new(protected).sequence()?;
    let mut algorithm = info.sequence()?;
    if algorithm.element(0x06)? != KEY_PROTECTOR {
        return Err("Cannot recover key: unsupported protection algorithm".into());
    }
    let encrypted = info.element(0x04)?;
    if encrypted.len() < 40 {
        return Err("Cannot recover key".into());
    }
    let (salt, rest) = encrypted.split_at(20);
    let (cipher, check) = rest.split_at(rest.len() - 20);
    let password = utf16(password);
    let plain = key_protector(&password, salt, cipher)?;
    let mut input = password.clone();
    input.extend_from_slice(&plain);
    if sha1(&input)? != check {
        return Err("Cannot recover key".into());
    }
    Ok(plain)
}

/// XORs `data` with the key stream SHA-1(password || previous digest), starting from the salt.
fn key_protector(password: &[u8], salt: &[u8], data: &[u8]) -> Result<Vec<u8>, String> {
    let mut digest = salt.to_vec();
    let mut out = Vec::with_capacity(data.len());
    for chunk in data.chunks(20) {
        let mut input = password.to_vec();
        input.extend_from_slice(&digest);
        digest = sha1(&input)?;
        out.extend(chunk.iter().zip(&digest).map(|(a, b)| a ^ b));
    }
    Ok(out)
}

/// Just enough DER to walk an `EncryptedPrivateKeyInfo`.
struct Der<'a> {
    data: &'a [u8],
}

impl<'a> Der<'a> {
    fn new(data: &'a [u8]) -> Self {
        Der { data }
    }

    fn element(&mut self, tag: u8) -> Result<&'a [u8], String> {
        let bad = || "Cannot recover key: invalid encoding".to_owned();
        let (&found, rest) = self.data.split_first().ok_or_else(bad)?;
        let (&first, mut rest) = rest.split_first().ok_or_else(bad)?;
        let len = if first < 0x80 {
            first as usize
        } else {
            let n = (first & 0x7F) as usize;
            if n == 0 || n > 4 || rest.len() < n {
                return Err(bad());
            }
            let len = rest[..n].iter().fold(0usize, |a, &b| a << 8 | b as usize);
            rest = &rest[n..];
            len
        };
        if found != tag || rest.len() < len {
            return Err(bad());
        }
        self.data = &rest[len..];
        Ok(&rest[..len])
    }

    fn sequence(&mut self) -> Result<Der<'a>, String> {
        self.element(0x30).map(Der::new)
    }
}

// -- OpenSSL -----------------------------------------------------------------------------------------------------------

unsafe extern "C" {
    fn EVP_sha1() -> *const c_void;
    fn EVP_Digest(
        data: *const c_void,
        count: usize,
        md: *mut u8,
        size: *mut c_uint,
        kind: *const c_void,
        engine: *mut c_void,
    ) -> c_int;
    fn d2i_PKCS12(out: *mut *mut c_void, data: *mut *const u8, len: c_long) -> *mut c_void;
    fn PKCS12_free(p12: *mut c_void);
    fn PKCS12_parse(
        p12: *mut c_void,
        pass: *const c_char,
        key: *mut *mut c_void,
        cert: *mut *mut c_void,
        ca: *mut *mut c_void,
    ) -> c_int;
    fn OPENSSL_sk_num(stack: *const c_void) -> c_int;
    fn OPENSSL_sk_value(stack: *const c_void, i: c_int) -> *mut c_void;
    fn OPENSSL_sk_free(stack: *mut c_void);
    fn X509_free(cert: *mut c_void);
    fn i2d_X509(cert: *mut c_void, out: *mut *mut u8) -> c_int;
    fn EVP_PKEY_free(key: *mut c_void);
    fn EVP_PKEY2PKCS8(key: *const c_void) -> *mut c_void;
    fn i2d_PKCS8_PRIV_KEY_INFO(info: *mut c_void, out: *mut *mut u8) -> c_int;
    fn PKCS8_PRIV_KEY_INFO_free(info: *mut c_void);
    fn OSSL_PROVIDER_try_load(ctx: *mut c_void, name: *const c_char, retain_fallbacks: c_int) -> *mut c_void;
    fn ERR_get_error() -> std::ffi::c_ulong;
    fn ERR_reason_error_string(e: std::ffi::c_ulong) -> *const c_char;
    fn ERR_clear_error();
}

fn sha1(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut md = [0u8; 20];
    let mut size: c_uint = 0;
    // SAFETY: the buffers outlive the call; SHA-1 writes 20 bytes.
    let ok = unsafe {
        EVP_Digest(data.as_ptr().cast(), data.len(), md.as_mut_ptr(), &mut size, EVP_sha1(), ptr::null_mut())
    };
    if ok != 1 || size != 20 {
        return Err("SHA-1 is not available".into());
    }
    Ok(md.to_vec())
}

/// The reason of OpenSSL's last error.
fn openssl_error() -> String {
    // SAFETY: the reason strings are static.
    unsafe {
        let mut last = 0;
        loop {
            match ERR_get_error() {
                0 => break,
                e => last = e,
            }
        }
        let reason = if last == 0 { ptr::null() } else { ERR_reason_error_string(last) };
        if reason.is_null() {
            "unknown error".into()
        } else {
            std::ffi::CStr::from_ptr(reason).to_string_lossy().into_owned()
        }
    }
}

/// DER of an OpenSSL object, through its `i2d` function.
unsafe fn der(object: *mut c_void, i2d: unsafe extern "C" fn(*mut c_void, *mut *mut u8) -> c_int) -> Vec<u8> {
    // SAFETY: the caller passes a valid object; the buffer is as long as the first call says.
    unsafe {
        let len = i2d(object, ptr::null_mut());
        if len <= 0 {
            return Vec::new();
        }
        let mut out = vec![0u8; len as usize];
        let mut at = out.as_mut_ptr();
        i2d(object, &mut at);
        out
    }
}

fn pkcs12(data: &[u8], password: Option<&str>) -> Result<Store, String> {
    match pkcs12_once(data, password) {
        Ok(store) => Ok(store),
        // Stores written by older JDKs encrypt with RC2 or 3DES, which OpenSSL 3 keeps in its legacy provider.
        Err(e) if e.contains("unsupported") || e.contains("decrypt") || e.contains("fetch") => {
            let name = CString::new("legacy").unwrap_or_default();
            // SAFETY: plain call; a provider that is missing (FIPS systems) leaves the first error standing.
            if unsafe { OSSL_PROVIDER_try_load(ptr::null_mut(), name.as_ptr(), 1) }.is_null() {
                return Err(e);
            }
            pkcs12_once(data, password)
        }
        Err(e) => Err(e),
    }
}

fn pkcs12_once(data: &[u8], password: Option<&str>) -> Result<Store, String> {
    let pass = password.map(|p| CString::new(p).map_err(|_| "the password contains a NUL character".to_owned()));
    let pass = pass.transpose()?;
    // SAFETY: every object OpenSSL returns is freed once, after its DER is copied out.
    unsafe {
        ERR_clear_error();
        let mut at = data.as_ptr();
        let p12 = d2i_PKCS12(ptr::null_mut(), &mut at, data.len() as c_long);
        if p12.is_null() {
            return Err("Invalid keystore format".into());
        }
        let (mut key, mut cert, mut ca) = (ptr::null_mut(), ptr::null_mut(), ptr::null_mut());
        let ok = PKCS12_parse(p12, pass.as_ref().map_or(ptr::null(), |p| p.as_ptr()), &mut key, &mut cert, &mut ca);
        PKCS12_free(p12);
        if ok != 1 {
            let reason = openssl_error();
            return Err(match (reason.contains("mac verify"), password) {
                // Java reads such a store without its password, but gets none of its encrypted certificates.
                (true, None) => "the store is protected by a password, which is not set".into(),
                (true, Some(_)) => "keystore password was incorrect".into(),
                _ => reason,
            });
        }
        let mut others = Vec::new();
        if !ca.is_null() {
            for i in 0..OPENSSL_sk_num(ca) {
                let c = OPENSSL_sk_value(ca, i);
                others.push(der(c, i2d_X509));
                X509_free(c);
            }
            OPENSSL_sk_free(ca);
        }
        let mut store = Store::default();
        if key.is_null() {
            if !cert.is_null() {
                store.certificates.push(der(cert, i2d_X509));
            }
            store.certificates.extend(others);
        } else {
            let info = EVP_PKEY2PKCS8(key);
            let pkcs8 = if info.is_null() { Vec::new() } else { der(info, i2d_PKCS8_PRIV_KEY_INFO) };
            if !info.is_null() {
                PKCS8_PRIV_KEY_INFO_free(info);
            }
            if pkcs8.is_empty() {
                return Err(format!("cannot read the private key: {}", openssl_error()));
            }
            let mut chain = Vec::new();
            if !cert.is_null() {
                chain.push(der(cert, i2d_X509));
            }
            chain.extend(others);
            store.keys.push(KeyEntry { key: pkcs8, chain });
        }
        if !cert.is_null() {
            X509_free(cert);
        }
        if !key.is_null() {
            EVP_PKEY_free(key);
        }
        Ok(store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn openssl(args: &[&str]) {
        let out = std::process::Command::new("openssl").args(args).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }

    fn der_of(path: &str, kind: &str) -> Vec<u8> {
        let out = std::process::Command::new("openssl").args([kind, "-in", path, "-outform", "DER"]).output().unwrap();
        out.stdout
    }

    /// Writes a JKS store the way `sun.security.provider.JavaKeyStore` does.
    fn write_jks(password: &str, key_password: &str, key: &[u8], chain: &[Vec<u8>], trusted: &[Vec<u8>]) -> Vec<u8> {
        let utf = |out: &mut Vec<u8>, s: &str| {
            out.extend((s.len() as u16).to_be_bytes());
            out.extend(s.as_bytes());
        };
        let cert = |out: &mut Vec<u8>, c: &[u8]| {
            utf(out, "X.509");
            out.extend((c.len() as u32).to_be_bytes());
            out.extend(c);
        };
        let mut out = vec![0xFE, 0xED, 0xFE, 0xED, 0, 0, 0, 2];
        out.extend((1 + trusted.len() as u32).to_be_bytes());
        // The key entry.
        out.extend(1u32.to_be_bytes());
        utf(&mut out, "client");
        out.extend(0u64.to_be_bytes());
        let salt = [7u8; 20];
        let pw = utf16(key_password);
        let mut protected = salt.to_vec();
        protected.extend(key_protector(&pw, &salt, key).unwrap());
        protected.extend(sha1(&[pw.clone(), key.to_vec()].concat()).unwrap());
        let oid = [0x06, 0x0A, 0x2B, 0x06, 0x01, 0x04, 0x01, 0x2A, 0x02, 0x11, 0x01, 0x01, 0x05, 0x00];
        let mut octets = vec![0x04, 0x82];
        octets.extend((protected.len() as u16).to_be_bytes());
        octets.extend(&protected);
        let mut inner = vec![0x30, oid.len() as u8];
        inner.extend(oid);
        inner.extend(octets);
        let mut info = vec![0x30, 0x82];
        info.extend((inner.len() as u16).to_be_bytes());
        info.extend(inner);
        out.extend((info.len() as u32).to_be_bytes());
        out.extend(&info);
        out.extend((chain.len() as u32).to_be_bytes());
        for c in chain {
            cert(&mut out, c);
        }
        for (i, t) in trusted.iter().enumerate() {
            out.extend(2u32.to_be_bytes());
            utf(&mut out, &format!("ca{i}"));
            out.extend(0u64.to_be_bytes());
            cert(&mut out, t);
        }
        let digest = sha1(&[utf16(password), b"Mighty Aphrodite".to_vec(), out.clone()].concat()).unwrap();
        out.extend(digest);
        out
    }

    #[test]
    fn stores() {
        let dir = std::env::temp_dir().join(format!("kbrs-stores-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = |name: &str| dir.join(name).to_string_lossy().into_owned();
        openssl(&[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-subj",
            "/CN=ca",
            "-keyout",
            &path("ca.key"),
            "-out",
            &path("ca.crt"),
            "-days",
            "2",
        ]);
        openssl(&[
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-subj",
            "/CN=client",
            "-keyout",
            &path("client.key"),
            "-out",
            &path("client.crt"),
            "-days",
            "2",
        ]);
        let ca = der_of(&path("ca.crt"), "x509");
        let client = der_of(&path("client.crt"), "x509");
        let key = std::process::Command::new("openssl")
            .args(["pkcs8", "-topk8", "-nocrypt", "-in", &path("client.key"), "-outform", "DER"])
            .output()
            .unwrap()
            .stdout;

        // JKS: keys, trusted certificates, the integrity check and key passwords.
        let jks = write_jks("store-pw", "key-pw", &key, std::slice::from_ref(&client), std::slice::from_ref(&ca));
        let s = parse(&jks, Some("store-pw"), Some("key-pw")).unwrap();
        assert_eq!((s.keys.len(), s.keys[0].key == key, s.keys[0].chain == [client.clone()]), (1, true, true));
        assert_eq!(s.certificates, std::slice::from_ref(&ca));
        assert_eq!(s.trusted_pem(), pem("CERTIFICATE", &ca) + &pem("CERTIFICATE", &client));
        assert!(parse(&jks, Some("wrong"), Some("key-pw")).err().unwrap().contains("tampered"));
        assert!(parse(&jks, Some("store-pw"), None).err().unwrap().contains("Cannot recover key"));
        let same = write_jks("pw", "pw", &key, std::slice::from_ref(&client), &[]);
        assert_eq!(parse(&same, Some("pw"), None).unwrap().keys.len(), 1);
        // No password: Java reads trusted entries without checking integrity.
        assert_eq!(parse(&jks, None, Some("key-pw")).unwrap().certificates.len(), 1);

        // PKCS#12: a key store, a trust store, and the encryption of older JDKs.
        openssl(&[
            "pkcs12",
            "-export",
            "-inkey",
            &path("client.key"),
            "-in",
            &path("client.crt"),
            "-certfile",
            &path("ca.crt"),
            "-passout",
            "pass:p12-pw",
            "-out",
            &path("client.p12"),
        ]);
        let s = parse(&std::fs::read(path("client.p12")).unwrap(), Some("p12-pw"), None).unwrap();
        assert_eq!((s.keys.len(), s.keys[0].chain == [client.clone(), ca.clone()]), (1, true));
        assert_eq!(s.keys[0].key, key);
        assert!(
            parse(&std::fs::read(path("client.p12")).unwrap(), Some("x"), None).err().unwrap().contains("incorrect")
        );
        openssl(&[
            "pkcs12",
            "-export",
            "-nokeys",
            "-in",
            &path("ca.crt"),
            "-passout",
            "pass:t",
            "-out",
            &path("trust.p12"),
        ]);
        let s = parse(&std::fs::read(path("trust.p12")).unwrap(), Some("t"), None).unwrap();
        assert!(parse(&std::fs::read(path("trust.p12")).unwrap(), None, None).err().unwrap().contains("not set"));
        assert_eq!((s.keys.len(), s.certificates == [ca.clone()]), (0, true));
        openssl(&[
            "pkcs12",
            "-export",
            "-legacy",
            "-inkey",
            &path("client.key"),
            "-in",
            &path("client.crt"),
            "-passout",
            "pass:old",
            "-out",
            &path("legacy.p12"),
        ]);
        assert_eq!(parse(&std::fs::read(path("legacy.p12")).unwrap(), Some("old"), None).unwrap().keys.len(), 1);

        assert!(parse(b"-----BEGIN CERTIFICATE-----", None, None).err().unwrap().contains("Invalid keystore format"));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
