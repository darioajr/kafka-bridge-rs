//! `sasl.jaas.config` lines and Java system properties, the two places where Java Kafka clients take settings from
//! besides their configuration.

/// One JAAS login module entry: `<class> <flag> key=value ...;`.
#[derive(Debug, PartialEq, Eq)]
pub struct Jaas {
    pub module: String,
    pub options: Vec<(String, String)>,
}

impl Jaas {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.options.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    /// Simple name of the login module class.
    pub fn module_name(&self) -> &str {
        self.module.rsplit('.').next().unwrap_or(&self.module)
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Token {
    Word(String),
    Quoted(String),
    Equals,
    End,
}

fn tokens(text: &str) -> Result<Vec<Token>, String> {
    let mut out = Vec::new();
    let mut chars = text.chars().peekable();
    while let Some(&c) = chars.peek() {
        match c {
            c if c.is_whitespace() => {
                chars.next();
            }
            '=' => {
                chars.next();
                out.push(Token::Equals);
            }
            ';' => {
                chars.next();
                out.push(Token::End);
            }
            '"' | '\'' => {
                chars.next();
                let mut value = String::new();
                loop {
                    match chars.next() {
                        Some('\\') => value.extend(chars.next()),
                        Some(q) if q == c => break,
                        Some(other) => value.push(other),
                        None => return Err("sasl.jaas.config: a quoted value is not closed".into()),
                    }
                }
                out.push(Token::Quoted(value));
            }
            _ => {
                let mut word = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_whitespace() || matches!(c, '=' | ';' | '"' | '\'') {
                        break;
                    }
                    word.push(c);
                    chars.next();
                }
                out.push(Token::Word(word));
            }
        }
    }
    Ok(out)
}

/// Parses the single login module entry that Kafka clients accept in `sasl.jaas.config`.
pub fn parse(text: &str) -> Result<Jaas, String> {
    let bad = |why: &str| format!("sasl.jaas.config: {why}");
    let mut tokens = tokens(text)?.into_iter();
    let Some(Token::Word(module)) = tokens.next() else { return Err(bad("expected a login module class")) };
    match tokens.next() {
        Some(Token::Word(flag)) if ["required", "requisite", "sufficient", "optional"].contains(&flag.as_str()) => {}
        _ => return Err(bad("expected a control flag such as 'required' after the login module")),
    }
    let mut options = Vec::new();
    loop {
        match tokens.next() {
            Some(Token::End) => break,
            Some(Token::Word(key)) => {
                if tokens.next() != Some(Token::Equals) {
                    return Err(bad(&format!("expected '=' after {key}")));
                }
                match tokens.next() {
                    Some(Token::Word(value) | Token::Quoted(value)) => options.push((key, value)),
                    _ => return Err(bad(&format!("expected a value for {key}"))),
                }
            }
            _ => return Err(bad("expected an option or ';'")),
        }
    }
    if tokens.next().is_some() {
        return Err(bad("only one login module is supported"));
    }
    Ok(Jaas { module, options })
}

/// A Java system property given to the Java bridge as `-Dkey=value`: in `JAVA_OPTS`, which its start script passes to
/// the JVM, or in `STRIMZI_JAVA_SYSTEM_PROPERTIES`, which the Strimzi operator sets from `jvmOptions`.
pub fn system_property(key: &str) -> Option<String> {
    ["STRIMZI_JAVA_SYSTEM_PROPERTIES", "JAVA_OPTS"]
        .iter()
        .filter_map(|var| std::env::var(var).ok())
        .flat_map(|opts| {
            opts.split_whitespace()
                .filter_map(|o| o.strip_prefix("-D")?.split_once('=').map(|(k, v)| (k.to_owned(), v.to_owned())))
                .collect::<Vec<_>>()
        })
        // The JVM keeps the last value given.
        .fold(None, |found, (k, v)| if k == key { Some(v) } else { found })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries() {
        let jaas = parse(
            r#"org.apache.kafka.common.security.scram.ScramLoginModule required username="my-user" password="p\"a;s s";"#,
        )
        .unwrap();
        assert_eq!(jaas.module_name(), "ScramLoginModule");
        assert_eq!(jaas.get("username"), Some("my-user"));
        assert_eq!(jaas.get("password"), Some("p\"a;s s"));
        let jaas = parse("x required password=b username = 'a' oauth.client.id=c-1 ;  ").unwrap();
        assert_eq!(
            jaas.options,
            [
                ("password".into(), "b".into()),
                ("username".into(), "a".into()),
                ("oauth.client.id".into(), "c-1".into())
            ]
        );
        assert_eq!(parse("m required;").unwrap().options, []);
        for bad in
            ["", "m", "m always;", "m required a;", "m required a=;", "m required a=\"b;", "m required;n required;"]
        {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
}
