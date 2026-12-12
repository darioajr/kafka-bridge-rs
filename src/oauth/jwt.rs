//! JSON Web Tokens: reading claims without checking signatures, as clients do, and signing assertions.

use std::ffi::{c_int, c_long, c_void};

use base64::Engine;
use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
use serde_json::{Map, Value};

/// Decodes base64url with or without padding.
fn decode(part: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(part.trim_end_matches('=')).ok().or_else(|| URL_SAFE.decode(part).ok())
}

/// Header and payload of a compact JWS, or `None` for anything else, such as an opaque token.
pub fn parse(token: &str) -> Option<(Map<String, Value>, Map<String, Value>)> {
    let mut parts = token.split('.');
    let (header, payload, _signature) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let object = |part: &str| match serde_json::from_slice(&decode(part)?).ok()? {
        Value::Object(map) => Some(map),
        _ => None,
    };
    Some((object(header)?, object(payload)?))
}

/// Claims of a JWT.
pub fn claims(token: &str) -> Option<Map<String, Value>> {
    parse(token).map(|(_, payload)| payload)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algorithm {
    Rs256,
    Es256,
}

impl Algorithm {
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "RS256" => Some(Algorithm::Rs256),
            "ES256" => Some(Algorithm::Es256),
            _ => None,
        }
    }
}

unsafe extern "C" {
    fn BIO_new_mem_buf(buf: *const c_void, len: c_int) -> *mut c_void;
    fn BIO_free(bio: *mut c_void) -> c_int;
    fn PEM_read_bio_PrivateKey(bio: *mut c_void, x: *mut *mut c_void, cb: *mut c_void, u: *mut c_void) -> *mut c_void;
    fn EVP_PKEY_free(key: *mut c_void);
    fn EVP_PKEY_is_a(key: *const c_void, name: *const std::ffi::c_char) -> c_int;
    fn EVP_MD_CTX_new() -> *mut c_void;
    fn EVP_MD_CTX_free(ctx: *mut c_void);
    fn EVP_sha256() -> *const c_void;
    fn EVP_DigestSignInit(
        ctx: *mut c_void,
        pctx: *mut *mut c_void,
        md: *const c_void,
        engine: *mut c_void,
        key: *mut c_void,
    ) -> c_int;
    fn EVP_DigestSign(ctx: *mut c_void, sig: *mut u8, siglen: *mut usize, data: *const u8, len: usize) -> c_int;
    fn d2i_ECDSA_SIG(sig: *mut *mut c_void, pp: *mut *const u8, len: c_long) -> *mut c_void;
    fn ECDSA_SIG_get0(sig: *const c_void, r: *mut *const c_void, s: *mut *const c_void);
    fn ECDSA_SIG_free(sig: *mut c_void);
    fn BN_bn2binpad(bn: *const c_void, to: *mut u8, len: c_int) -> c_int;
    fn ERR_clear_error();
}

/// Signs `data` with a PEM private key, encrypted (PKCS#8) with `passphrase` or not, as RS256 or ES256. ES256
/// signatures are R and S of 32 bytes each, as JWS requires.
pub fn sign(algorithm: Algorithm, key_pem: &str, passphrase: Option<&str>, data: &[u8]) -> Result<Vec<u8>, String> {
    let passphrase = passphrase.map(|p| std::ffi::CString::new(p).map_err(|e| e.to_string())).transpose()?;
    // SAFETY: every object is created and freed here; OpenSSL copies nothing it keeps.
    unsafe {
        let bio = BIO_new_mem_buf(key_pem.as_ptr().cast(), c_int::try_from(key_pem.len()).map_err(|e| e.to_string())?);
        if bio.is_null() {
            return Err("cannot read the private key".into());
        }
        let pass = passphrase.as_ref().map_or(c"".as_ptr(), |p| p.as_ptr());
        let key = PEM_read_bio_PrivateKey(bio, std::ptr::null_mut(), std::ptr::null_mut(), pass.cast_mut().cast());
        BIO_free(bio);
        if key.is_null() {
            ERR_clear_error();
            return Err("the private key cannot be read: not PEM, or a wrong passphrase".into());
        }
        let kind = match algorithm {
            Algorithm::Rs256 => c"RSA",
            Algorithm::Es256 => c"EC",
        };
        let result = if EVP_PKEY_is_a(key, kind.as_ptr()) == 1 {
            digest_sign(key, data)
        } else {
            Err(format!("the private key is not a {} key", kind.to_string_lossy()))
        };
        EVP_PKEY_free(key);
        ERR_clear_error();
        let signature = result?;
        match algorithm {
            Algorithm::Rs256 => Ok(signature),
            Algorithm::Es256 => der_to_raw(&signature),
        }
    }
}

unsafe fn digest_sign(key: *mut c_void, data: &[u8]) -> Result<Vec<u8>, String> {
    // SAFETY: see `sign`.
    unsafe {
        let ctx = EVP_MD_CTX_new();
        if ctx.is_null() {
            return Err("cannot sign".into());
        }
        let mut len = 0usize;
        let mut signature = Vec::new();
        let ok = EVP_DigestSignInit(ctx, std::ptr::null_mut(), EVP_sha256(), std::ptr::null_mut(), key) == 1
            && EVP_DigestSign(ctx, std::ptr::null_mut(), &mut len, data.as_ptr(), data.len()) == 1
            && {
                signature.resize(len, 0);
                EVP_DigestSign(ctx, signature.as_mut_ptr(), &mut len, data.as_ptr(), data.len()) == 1
            };
        EVP_MD_CTX_free(ctx);
        signature.truncate(len);
        if ok { Ok(signature) } else { Err("signing the assertion failed".into()) }
    }
}

fn der_to_raw(der: &[u8]) -> Result<Vec<u8>, String> {
    // SAFETY: `sig` is created from `der` and freed here; r and s belong to it.
    unsafe {
        let mut p = der.as_ptr();
        let sig = d2i_ECDSA_SIG(std::ptr::null_mut(), &mut p, der.len() as c_long);
        if sig.is_null() {
            return Err("unexpected ECDSA signature".into());
        }
        let (mut r, mut s) = (std::ptr::null(), std::ptr::null());
        ECDSA_SIG_get0(sig, &mut r, &mut s);
        let mut raw = vec![0u8; 64];
        let ok = BN_bn2binpad(r, raw.as_mut_ptr(), 32) == 32 && BN_bn2binpad(s, raw[32..].as_mut_ptr(), 32) == 32;
        ECDSA_SIG_free(sig);
        if ok { Ok(raw) } else { Err("the EC key is not a P-256 key".into()) }
    }
}

/// `header.payload.signature`, each part base64url without padding.
pub fn signed(
    algorithm: Algorithm,
    header: &Map<String, Value>,
    payload: &Map<String, Value>,
    key_pem: &str,
    passphrase: Option<&str>,
) -> Result<String, String> {
    let part = |v: &Map<String, Value>| URL_SAFE_NO_PAD.encode(Value::Object(v.clone()).to_string());
    let content = format!("{}.{}", part(header), part(payload));
    let signature = sign(algorithm, key_pem, passphrase, content.as_bytes())?;
    Ok(format!("{content}.{}", URL_SAFE_NO_PAD.encode(signature)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn openssl(args: &[&str]) -> String {
        let out = std::process::Command::new("openssl").args(args).output().expect("openssl");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap()
    }

    #[test]
    fn reading() {
        let token = format!(
            "{}.{}.sig",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"RS256"}"#),
            URL_SAFE.encode(r#"{"sub":"a","exp":17}"#)
        );
        let found = claims(&token).unwrap();
        assert_eq!(found["sub"], "a");
        assert_eq!(found["exp"], 17);
        assert!(claims("opaque").is_none());
        assert!(claims("a.b.c").is_none());
    }

    /// Signatures are checked with the OpenSSL command line, independently of this code.
    #[test]
    fn signatures() {
        let dir = std::env::temp_dir().join(format!("kbrs-jwt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = |name: &str| dir.join(name).to_string_lossy().into_owned();
        openssl(&["genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048", "-out", &path("rsa.pem")]);
        openssl(&["genpkey", "-algorithm", "EC", "-pkeyopt", "ec_paramgen_curve:P-256", "-out", &path("ec.pem")]);
        openssl(&["pkcs8", "-topk8", "-in", &path("ec.pem"), "-out", &path("ec-enc.pem"), "-passout", "pass:secret"]);
        for (algorithm, key, pass) in [
            (Algorithm::Rs256, "rsa.pem", None),
            (Algorithm::Es256, "ec.pem", None),
            (Algorithm::Es256, "ec-enc.pem", Some("secret")),
        ] {
            let pem = std::fs::read_to_string(path(key)).unwrap();
            let mut signature = sign(algorithm, &pem, pass, b"content").unwrap();
            if algorithm == Algorithm::Es256 {
                assert_eq!(signature.len(), 64);
                // Back to DER for the command line: SEQUENCE of two INTEGERs.
                let int = |b: &[u8]| {
                    let b: Vec<u8> = b.iter().copied().skip_while(|x| *x == 0).collect();
                    let b = if b[0] & 0x80 != 0 { [vec![0], b].concat() } else { b };
                    [vec![2, b.len() as u8], b].concat()
                };
                let body = [int(&signature[..32]), int(&signature[32..])].concat();
                signature = [vec![0x30, body.len() as u8], body].concat();
            }
            std::fs::write(dir.join("sig"), &signature).unwrap();
            std::fs::write(dir.join("data"), b"content").unwrap();
            let public = openssl(&["pkey", "-in", &path(key), "-pubout", "-passin", "pass:secret"]);
            std::fs::write(dir.join("pub.pem"), public).unwrap();
            let verified =
                openssl(&["dgst", "-sha256", "-verify", &path("pub.pem"), "-signature", &path("sig"), &path("data")]);
            assert!(verified.contains("Verified OK"), "{key}: {verified}");
        }
        let rsa = std::fs::read_to_string(path("rsa.pem")).unwrap();
        assert!(sign(Algorithm::Es256, &rsa, None, b"x").unwrap_err().contains("not a EC key"));
        let encrypted = std::fs::read_to_string(path("ec-enc.pem")).unwrap();
        assert!(sign(Algorithm::Es256, &encrypted, Some("wrong"), b"x").is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
