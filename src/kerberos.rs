//! Kerberos (SASL/GSSAPI) logins, configured as for the Java client: the options of
//! `com.sun.security.auth.module.Krb5LoginModule` in `sasl.jaas.config` become librdkafka's `sasl.kerberos.*`
//! settings. librdkafka gets its tickets by running `kinit` with the key table into the credentials cache of the
//! process, and again every `sasl.kerberos.min.time.before.relogin` milliseconds; Java keeps them in memory.

use std::collections::BTreeSet;
use std::process::Command;
use std::sync::{Mutex, PoisonError};

use rdkafka::ClientConfig;

use crate::config::Props;
use crate::jaas::{self, Jaas};

/// The Java client's message when no login module is configured.
const NO_JAAS: &str = "Could not find a 'KafkaClient' entry in the JAAS configuration. System property \
                       'java.security.auth.login.config' is not set";

/// Sets up a client that logs in with GSSAPI.
pub fn configure(c: &mut ClientConfig, props: &Props) -> Result<(), String> {
    let jaas = login_module(props)?;
    c.set("sasl.kerberos.service.name", service_name(&jaas, props)?);
    let flag = |key: &str| jaas.get(key).is_some_and(|v| v.eq_ignore_ascii_case("true"));
    if flag("useKeyTab") {
        let principal = jaas
            .get("principal")
            .ok_or("sasl.jaas.config: Krb5LoginModule needs a principal to log in with a key table")?;
        // Java's setting is the path of kinit, which it runs to renew tickets of the cache; librdkafka's is the command.
        let kinit = props.get("sasl.kerberos.kinit.cmd").map_or("kinit", |k| k.trim());
        // Without keyTab, the default key table of krb5.conf.
        let keytab = jaas.get("keyTab").map(|path| format!(" -t {}", quote(path))).unwrap_or_default();
        let command = format!("{} -k{keytab} {}", quote(kinit), quote(principal));
        #[cfg(not(test))]
        login(&command)?;
        c.set("sasl.kerberos.principal", principal).set("sasl.kerberos.kinit.cmd", command);
        if let Some(ms) = props.get("sasl.kerberos.min.time.before.relogin") {
            c.set("sasl.kerberos.min.time.before.relogin", ms.trim());
        }
    } else if flag("useTicketCache") {
        // Tickets that someone else obtains and renews: librdkafka does not run kinit.
        c.set("sasl.kerberos.min.time.before.relogin", "0");
    } else {
        // Java asks its callback handler for a password, which the Kafka client's cannot give.
        return Err("sasl.jaas.config: Krb5LoginModule needs useKeyTab=true or useTicketCache=true \
                    (Unable to obtain password from user)"
            .into());
    }
    Ok(())
}

/// Runs a login command when the first client that uses it starts. librdkafka runs it again in the background, and
/// only logs its failure; checked here, a login that cannot work stops the start, as an OAuth login does.
#[cfg_attr(test, allow(dead_code))]
fn login(command: &str) -> Result<(), String> {
    static DONE: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let mut done = DONE.lock().unwrap_or_else(PoisonError::into_inner);
    if done.contains(command) {
        return Ok(());
    }
    let out = Command::new("/bin/sh").arg("-c").arg(command).output().map_err(|e| format!("kinit: {e}"))?;
    if !out.status.success() {
        let error = String::from_utf8_lossy(&out.stderr);
        return Err(format!("Kerberos login failed: {}", error.trim()));
    }
    done.insert(command.to_owned());
    Ok(())
}

fn login_module(props: &Props) -> Result<Jaas, String> {
    let line = props.get("sasl.jaas.config").ok_or(NO_JAAS)?;
    let jaas = jaas::parse(line).map_err(|e| format!("sasl.jaas.config: {e}"))?;
    if jaas.module_name() != "Krb5LoginModule" {
        return Err(format!("sasl.jaas.config: GSSAPI needs the Krb5LoginModule login module, not {}", jaas.module));
    }
    Ok(jaas)
}

/// The Kerberos service of the brokers, which the Java client takes from either place but needs in one.
fn service_name<'a>(jaas: &'a Jaas, props: &'a Props) -> Result<&'a str, String> {
    let config = props.get("sasl.kerberos.service.name").map(|s| s.trim()).filter(|s| !s.is_empty());
    match (jaas.get("serviceName"), config) {
        (Some(j), Some(k)) if j != k => Err(format!(
            "Conflicting serviceName values found in JAAS and Kafka configs value in JAAS file {j}, value in Kafka config {k}"
        )),
        (j, k) => j.or(k).ok_or_else(|| "No serviceName defined in either JAAS or Kafka config".into()),
    }
}

/// Quotes a word for the shell that librdkafka runs kinit with.
fn quote(word: &str) -> String {
    format!("'{}'", word.replace('\'', r"'\''"))
}

/// Settings for the Kerberos library of the process, from the Java system properties and login options that hold
/// them for the JVM. Called before any thread starts, since they are environment variables.
pub fn environment(clients: &[(&str, &Props)]) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(path) = jaas::system_property("java.security.krb5.conf") {
        set("KRB5_CONFIG", &path);
    }
    if jaas::system_property("sun.security.krb5.debug").is_some_and(|v| v == "true") {
        set("KRB5_TRACE", "/dev/stderr");
    }
    let caches: Vec<String> = clients
        .iter()
        .filter(|(_, p)| p.get("sasl.mechanism").is_some_and(|m| m.trim() == "GSSAPI"))
        .filter_map(|(_, p)| jaas::parse(p.get("sasl.jaas.config")?).ok()?.get("ticketCache").map(str::to_owned))
        .collect();
    if let Some(cache) = caches.first() {
        if caches.iter().any(|c| c != cache) {
            warnings.push(format!("Kerberos ticketCache differs between Kafka clients, all of them use {cache}"));
        }
        set("KRB5CCNAME", cache);
    }
    warnings
}

fn set(key: &str, value: &str) {
    // SAFETY: called from main before the runtime and the Kafka clients start threads that read the environment.
    unsafe { std::env::set_var(key, value) };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props(pairs: &[(&str, &str)]) -> Props {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    fn krb5(options: &str) -> String {
        format!("com.sun.security.auth.module.Krb5LoginModule required {options};")
    }

    #[test]
    fn key_table() {
        let jaas = krb5(r#"useKeyTab=true storeKey=true keyTab="/k/bridge.keytab" principal="bridge@KBRS.TEST""#);
        let mut c = ClientConfig::new();
        let p = props(&[("sasl.kerberos.service.name", "kafka"), ("sasl.jaas.config", &jaas)]);
        configure(&mut c, &p).unwrap();
        assert_eq!(c.get("sasl.kerberos.service.name"), Some("kafka"));
        assert_eq!(c.get("sasl.kerberos.principal"), Some("bridge@KBRS.TEST"));
        assert_eq!(c.get("sasl.kerberos.kinit.cmd"), Some("'kinit' -k -t '/k/bridge.keytab' 'bridge@KBRS.TEST'"));
        let jaas = krb5(r#"useKeyTab=true principal="it's@R" serviceName="kafka""#);
        let mut c = ClientConfig::new();
        let p = props(&[("sasl.jaas.config", &jaas), ("sasl.kerberos.kinit.cmd", "/usr/bin/kinit")]);
        configure(&mut c, &p).unwrap();
        assert_eq!(c.get("sasl.kerberos.kinit.cmd"), Some(r#"'/usr/bin/kinit' -k 'it'\''s@R'"#));
    }

    #[test]
    fn refusals() {
        let check = |pairs: &[(&str, &str)]| configure(&mut ClientConfig::new(), &props(pairs)).unwrap_err();
        assert_eq!(check(&[]), NO_JAAS);
        let cache = krb5("useTicketCache=true");
        assert_eq!(check(&[("sasl.jaas.config", &cache)]), "No serviceName defined in either JAAS or Kafka config");
        let named = krb5(r#"useTicketCache=true serviceName="a""#);
        assert!(check(&[("sasl.jaas.config", &named), ("sasl.kerberos.service.name", "b")]).starts_with("Conflicting"));
        let password = krb5(r#"principal="p" serviceName="kafka""#);
        assert!(check(&[("sasl.jaas.config", &password)]).contains("Unable to obtain password"));
        let plain = r#"org.apache.kafka.common.security.plain.PlainLoginModule required username="u" password="p";"#;
        assert!(check(&[("sasl.jaas.config", plain)]).contains("Krb5LoginModule"));
    }

    #[test]
    fn ticket_cache() {
        let mut c = ClientConfig::new();
        let p = props(&[("sasl.jaas.config", &krb5(r#"useTicketCache=true serviceName="kafka""#))]);
        configure(&mut c, &p).unwrap();
        assert_eq!(c.get("sasl.kerberos.min.time.before.relogin"), Some("0"));
        assert_eq!(c.get("sasl.kerberos.principal"), None);
    }
}
