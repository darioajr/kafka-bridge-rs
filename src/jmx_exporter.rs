//! The Prometheus JMX exporter (1.7) of the Java bridge, applied to the MBeans that the Java Kafka clients register.
//!
//! The Java bridge reads the exporter's configuration from `bridge.metrics.exporter.config.path`, or uses its own
//! `jmx_metrics_config.yaml`. The same configuration applies here, with the exporter's rules: the first rule whose
//! pattern matches `domain<key=value, ...><>attribute: value` names the sample, a rule without a name uses the
//! default format, and names follow Prometheus' Java library (counters end in `_total`, other types lose it).

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use fancy_regex::{Captures, Regex};
use yaml_rust2::{Yaml, YamlLoader};

/// One attribute of an MBean.
#[derive(Debug, Clone)]
pub struct Bean {
    /// Such as `kafka.consumer`.
    pub domain: String,
    /// Key properties, in the order of the object name, with values as the object name has them.
    pub properties: Vec<(String, String)>,
    pub attribute: String,
    pub value: f64,
    /// The value as Java writes it, for patterns that match it.
    pub text: String,
    pub description: String,
}

/// A JMX object name pattern, such as `kafka.consumer:type=consumer-metrics,*`.
#[derive(Debug, Clone)]
struct ObjectPattern {
    domain: String,
    properties: Vec<(String, String)>,
    /// With `*` among the properties: others may be present.
    open: bool,
}

impl ObjectPattern {
    fn parse(name: &str) -> Result<Self, String> {
        let malformed = |why: &str| format!("Invalid object name '{name}': {why}");
        let (domain, list) = name.split_once(':').ok_or_else(|| malformed("Domain part must be specified"))?;
        if list.is_empty() {
            return Err(malformed("Key properties cannot be empty"));
        }
        let mut properties = Vec::new();
        let mut open = false;
        for part in split_properties(list) {
            if part == "*" {
                open = true;
                continue;
            }
            let (k, v) = part.split_once('=').ok_or_else(|| malformed("Unterminated key property part"))?;
            if k.is_empty() || v.is_empty() {
                return Err(malformed("Invalid key property"));
            }
            properties.push((k.to_owned(), v.to_owned()));
        }
        Ok(ObjectPattern { domain: domain.to_owned(), properties, open })
    }

    fn matches(&self, bean: &Bean) -> bool {
        glob(&self.domain, &bean.domain)
            && (self.open || self.properties.len() == bean.properties.len())
            && self.properties.iter().all(|(k, v)| bean.properties.iter().any(|(bk, bv)| bk == k && glob(v, bv)))
    }
}

/// Splits key properties at commas outside quoted values.
fn split_properties(list: &str) -> Vec<&str> {
    let (mut parts, mut start, mut quoted, mut escaped) = (Vec::new(), 0, false, false);
    for (i, c) in list.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            ',' if !quoted => {
                parts.push(&list[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&list[start..]);
    parts
}

/// `*` and `?` wildcards, as in object name patterns.
fn glob(pattern: &str, text: &str) -> bool {
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti, mut star, mut mark) = (0, 0, None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

#[derive(Debug)]
struct Rule {
    pattern: Option<Regex>,
    name: Option<String>,
    value: Option<String>,
    value_factor: f64,
    help: Option<String>,
    snake_case: bool,
    cache: bool,
    kind: String,
    labels: Vec<(String, String)>,
}

impl Default for Rule {
    fn default() -> Self {
        Rule {
            pattern: None,
            name: None,
            value: None,
            value_factor: 1.0,
            help: None,
            snake_case: false,
            cache: false,
            kind: "UNKNOWN".into(),
            labels: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct Exporter {
    lowercase_name: bool,
    lowercase_labels: bool,
    infer_counters: bool,
    /// Empty for all MBeans.
    include: Vec<ObjectPattern>,
    exclude: Vec<ObjectPattern>,
    include_attributes: Vec<(ObjectPattern, Vec<String>)>,
    exclude_attributes: Vec<(ObjectPattern, Vec<String>)>,
    rules: Vec<Rule>,
}

/// A YAML scalar as Java's `String.valueOf` writes what SnakeYAML read.
fn text(y: &Yaml) -> String {
    match y {
        Yaml::String(s) | Yaml::Real(s) => s.clone(),
        Yaml::Integer(i) => i.to_string(),
        Yaml::Boolean(b) => b.to_string(),
        Yaml::Null | Yaml::BadValue => "null".into(),
        other => java_map_value(other),
    }
}

/// A YAML value as Java's `Map.toString` writes it, for error messages.
fn java_map_value(y: &Yaml) -> String {
    match y {
        Yaml::Hash(h) => {
            let entries: Vec<String> = h.iter().map(|(k, v)| format!("{}={}", text(k), java_map_value(v))).collect();
            format!("{{{}}}", entries.join(", "))
        }
        Yaml::Array(a) => format!("[{}]", a.iter().map(java_map_value).collect::<Vec<_>>().join(", ")),
        other => text(other),
    }
}

impl Exporter {
    /// The configuration of the Java bridge when none is given.
    pub fn java_default() -> Self {
        Self::parse(include_str!("jmx_metrics_config.yaml")).expect("valid default configuration")
    }

    /// Reads a configuration in YAML (or JSON, as the operator writes it).
    pub fn parse(source: &str) -> Result<Self, String> {
        let docs = YamlLoader::load_from_str(source).map_err(|e| e.to_string())?;
        let empty = Yaml::Hash(Default::default());
        let root = match docs.first() {
            None | Some(Yaml::Null) => &empty,
            Some(y @ Yaml::Hash(_)) => y,
            Some(other) => return Err(format!("the configuration is not a map: {}", java_map_value(other))),
        };
        let get = |k: &str| root.as_hash().and_then(|h| h.get(&Yaml::String(k.into())));
        let flag = |y: Option<&Yaml>, k: &str| match y {
            None => Ok(None),
            Some(Yaml::Boolean(b)) => Ok(Some(*b)),
            Some(other) => Err(format!("{k}: {} is not a boolean", text(other))),
        };
        let names = |keys: &[&str]| -> Result<Option<Vec<ObjectPattern>>, String> {
            let Some(list) = keys.iter().find_map(|k| get(k)) else { return Ok(None) };
            let items = list.as_vec().ok_or_else(|| format!("{}: not a list", keys[0]))?;
            items.iter().map(|n| ObjectPattern::parse(&text(n))).collect::<Result<_, _>>().map(Some)
        };
        let attributes = |key: &str| -> Result<Vec<(ObjectPattern, Vec<String>)>, String> {
            let Some(map) = get(key) else { return Ok(Vec::new()) };
            let map = map.as_hash().ok_or_else(|| format!("{key}: not a map"))?;
            map.iter()
                .map(|(name, list)| {
                    let list = list.as_vec().ok_or_else(|| format!("{key}: {} is not a list", text(name)))?;
                    Ok((ObjectPattern::parse(&text(name))?, list.iter().map(text).collect()))
                })
                .collect()
        };
        for ignored in ["hostPort", "jmxUrl", "metricCustomizers"] {
            if get(ignored).is_some() {
                tracing::warn!("JMX exporter setting '{ignored}' is not supported and is ignored");
            }
        }
        let mut exporter = Exporter {
            lowercase_name: flag(get("lowercaseOutputName"), "lowercaseOutputName")?.unwrap_or(false),
            lowercase_labels: flag(get("lowercaseOutputLabelNames"), "lowercaseOutputLabelNames")?.unwrap_or(false),
            infer_counters: flag(get("inferCounterTypeFromName"), "inferCounterTypeFromName")?.unwrap_or(false),
            include: names(&["includeObjectNames", "whitelistObjectNames"])?.unwrap_or_default(),
            exclude: names(&["excludeObjectNames", "blacklistObjectNames"])?.unwrap_or_default(),
            include_attributes: attributes("includeObjectNameAttributes")?,
            exclude_attributes: attributes("excludeObjectNameAttributes")?,
            rules: Vec::new(),
        };
        let Some(rules) = get("rules") else {
            // A single rule: everything in the default format.
            exporter.rules.push(Rule::default());
            return Ok(exporter);
        };
        let rules = rules.as_vec().ok_or("rules: not a list")?;
        for yaml in rules {
            let map = yaml.as_hash().ok_or_else(|| format!("rules: {} is not a map", java_map_value(yaml)))?;
            let field = |k: &str| map.get(&Yaml::String(k.into()));
            let string = |k: &str| -> Result<Option<String>, String> {
                match field(k) {
                    None | Some(Yaml::Null) => Ok(None),
                    Some(Yaml::String(s)) => Ok(Some(s.clone())),
                    Some(other) => Err(format!("{k}: {} is not a string", text(other))),
                }
            };
            let mut rule = Rule::default();
            if let Some(p) = field("pattern") {
                let p = text(p);
                rule.pattern = Some(Regex::new(&format!("^.*(?:{p}).*$")).map_err(|e| format!("pattern {p}: {e}"))?);
            }
            rule.name = string("name")?;
            rule.value = field("value").map(text);
            if let Some(f) = field("valueFactor") {
                rule.value_factor =
                    java_double_value(&text(f)).ok_or("Invalid number provided for valueFactor".to_owned())?;
            }
            rule.snake_case = flag(field("attrNameSnakeCase"), "attrNameSnakeCase")?.unwrap_or(false);
            rule.cache = flag(field("cache"), "cache")?.unwrap_or(false);
            if let Some(kind) = string("type")? {
                // Prometheus' data model calls it unknown.
                rule.kind = if kind == "UNTYPED" { "UNKNOWN".into() } else { kind };
            }
            rule.help = string("help")?;
            let has_labels = field("labels").is_some();
            if let Some(labels) = field("labels") {
                let labels = labels.as_hash().ok_or("labels: not a map")?;
                let mut sorted: BTreeMap<String, String> = BTreeMap::new();
                for (k, v) in labels {
                    let Yaml::String(v) = v else {
                        return Err(format!("labels: {} is not a string", text(v)));
                    };
                    sorted.insert(text(k), v.clone());
                }
                rule.labels = sorted.into_iter().collect();
            }
            if (has_labels || rule.help.is_some()) && rule.name.is_none() {
                return Err(format!("Must provide name, if help or labels are given: {}", java_map_value(yaml)));
            }
            if rule.name.is_some() && rule.pattern.is_none() {
                return Err(format!("Must provide pattern, if name is given: {}", java_map_value(yaml)));
            }
            exporter.rules.push(rule);
        }
        Ok(exporter)
    }

    fn exported(&self, bean: &Bean) -> bool {
        (self.include.is_empty() || self.include.iter().any(|p| p.matches(bean)))
            && !self.exclude.iter().any(|p| p.matches(bean))
            && !self.exclude_attributes.iter().any(|(p, a)| p.matches(bean) && a.contains(&bean.attribute))
            && self.include_attributes.iter().filter(|(p, _)| p.matches(bean)).all(|(_, a)| a.contains(&bean.attribute))
    }

    /// The samples of one attribute, by the first rule that takes it.
    fn record(&self, bean: &Bean, out: &mut Vec<Matched>) {
        let name = bean.properties.iter().find(|(k, _)| k == "name").map_or("null", |(_, v)| v.as_str());
        let kind = bean.properties.iter().find(|(k, _)| k == "type").map_or("null", |(_, v)| v.as_str());
        let mut help = format!("{}:name={name},type={kind},attribute={}", bean.domain, bean.attribute);
        if !bean.description.is_empty() && bean.description != bean.attribute {
            help = format!("{} {help}", bean.description);
        }
        let properties: Vec<String> = bean.properties.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let object = format!("{}<{}><>", bean.domain, properties.join(", "));
        for rule in &self.rules {
            let attribute = if rule.snake_case { snake_case(&bean.attribute) } else { bean.attribute.clone() };
            let mut target = format!("{object}{attribute}: ");
            let mut captures = None;
            if let Some(pattern) = &rule.pattern {
                target.push_str(if rule.cache { "<cache>" } else { &bean.text });
                match pattern.captures(&target) {
                    Ok(Some(c)) => captures = Some(c),
                    _ => continue,
                }
            }
            let fill = |template: &str| captures.as_ref().map_or(String::new(), |c| replace(template, c));
            let mut value = bean.value;
            if let Some(v) = rule.value.as_deref().filter(|v| !v.is_empty()) {
                match java_double_value(&fill(v)) {
                    Some(v) => value = v,
                    None => return,
                }
            }
            value *= rule.value_factor;
            let Some(template) = &rule.name else {
                out.push(self.default_export(bean, &attribute, help, value, &rule.kind, target));
                return;
            };
            let mut name = safe_name(&fill(template));
            if name.is_empty() {
                return;
            }
            if self.lowercase_name {
                name = name.to_lowercase();
            }
            let mut kind = rule.kind.clone();
            if self.infer_counters && name.ends_with("_total") {
                kind = "COUNTER".into();
            }
            if let Some(h) = &rule.help {
                help = fill(h);
            }
            let mut labels = Vec::new();
            for (k, v) in &rule.labels {
                let mut label = safe_name(&fill(k));
                let value = fill(v);
                if self.lowercase_labels {
                    label = label.to_lowercase();
                }
                if !label.is_empty() && !value.is_empty() {
                    labels.push((label, value));
                }
            }
            out.push(Matched { name, kind, help, labels, value, target });
            return;
        }
    }

    fn default_export(
        &self,
        bean: &Bean,
        attribute: &str,
        help: String,
        value: f64,
        kind: &str,
        target: String,
    ) -> Matched {
        let mut name = bean.domain.clone();
        if let Some((_, first)) = bean.properties.first() {
            name.push('_');
            name.push_str(first);
        }
        name.push('_');
        name.push_str(attribute);
        let mut name = safe_name(&name);
        if self.lowercase_name {
            name = name.to_lowercase();
        }
        let mut kind = kind.to_owned();
        if self.infer_counters && name.ends_with("_total") {
            kind = "COUNTER".into();
        }
        let labels = bean
            .properties
            .iter()
            .skip(1)
            .map(|(k, v)| {
                let k = safe_name(k);
                (if self.lowercase_labels { k.to_lowercase() } else { k }, v.clone())
            })
            .collect();
        Matched { name, kind, help, labels, value, target }
    }

    /// The samples of the MBeans, in the text format.
    pub fn render(&self, beans: &[Bean]) -> String {
        let mut matched = Vec::new();
        for bean in beans.iter().filter(|b| self.exported(b)) {
            self.record(bean, &mut matched);
        }
        let mut families: BTreeMap<String, Vec<Matched>> = BTreeMap::new();
        for m in matched {
            families.entry(m.name.clone()).or_default().push(m);
        }
        let mut out = String::new();
        for (name, samples) in families {
            let name = metric_name(&name);
            let first = &samples[0];
            let kind = if samples.iter().all(|s| s.kind == first.kind) { first.kind.as_str() } else { "UNKNOWN" };
            let (name, kind) = match kind {
                "COUNTER" => (format!("{name}_total"), "counter"),
                "GAUGE" => (name, "gauge"),
                _ => (name, "untyped"),
            };
            // Samples that the labels do not tell apart get the attribute they come from.
            let mut seen = HashMap::new();
            let unique = samples.iter().all(|s| seen.insert(sorted(&s.labels), ()).is_none());
            let _ = writeln!(out, "# HELP {name} {}\n# TYPE {name} {kind}", escape_help(&first.help));
            let mut lines: Vec<String> = samples
                .iter()
                .map(|s| {
                    let mut labels = s.labels.clone();
                    if !unique {
                        let object = s.target.rsplit_once(':').map_or(s.target.as_str(), |(o, _)| o);
                        labels.push(("_objectname".into(), object.to_owned()));
                    }
                    format!("{name}{} {}", label_text(&labels), crate::kafka_metrics::java_double(s.value))
                })
                .collect();
            lines.sort();
            for line in lines {
                out.push_str(&line);
                out.push('\n');
            }
        }
        out
    }
}

#[derive(Debug)]
struct Matched {
    name: String,
    kind: String,
    help: String,
    labels: Vec<(String, String)>,
    value: f64,
    /// What the rule matched.
    target: String,
}

fn sorted(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut l = labels.to_vec();
    l.sort();
    l
}

fn label_text(labels: &[(String, String)]) -> String {
    let labels = sorted(labels);
    if labels.is_empty() {
        return String::new();
    }
    let inner: Vec<String> = labels
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")))
        .collect();
    format!("{{{}}}", inner.join(","))
}

fn escape_help(help: &str) -> String {
    help.replace('\\', "\\\\").replace('\n', "\\n")
}

/// The name of a snapshot in Prometheus' Java library, which reserves some suffixes.
fn metric_name(name: &str) -> String {
    let mut name = name.to_owned();
    loop {
        let Some(suffix) = ["_total", "_created", "_bucket", "_info"].into_iter().find(|s| name.ends_with(s)) else {
            return name;
        };
        if name == suffix {
            return "_".into();
        }
        name.truncate(name.len() - suffix.len());
    }
}

/// Java's `Matcher.replaceAll` replacement: `$n`, `${name}` and `\` escapes.
fn replace(template: &str, captures: &Captures<'_>) -> String {
    let mut out = String::new();
    let chars: Vec<char> = template.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '\\' if i + 1 < chars.len() => {
                out.push(chars[i + 1]);
                i += 2;
            }
            '$' if chars.get(i + 1) == Some(&'{') => {
                let end = chars[i + 2..].iter().position(|c| *c == '}').map(|p| i + 2 + p);
                let Some(end) = end else { break };
                let group: String = chars[i + 2..end].iter().collect();
                out.push_str(captures.name(&group).map_or("", |m| m.as_str()));
                i = end + 1;
            }
            '$' if chars.get(i + 1).is_some_and(char::is_ascii_digit) => {
                // As Java: more digits while the number is still a group.
                let mut n = chars[i + 1].to_digit(10).unwrap_or(0) as usize;
                i += 2;
                while let Some(d) = chars.get(i).and_then(|c| c.to_digit(10)) {
                    let next = n * 10 + d as usize;
                    if next >= captures.len() {
                        break;
                    }
                    n = next;
                    i += 1;
                }
                out.push_str(captures.get(n).map_or("", |m| m.as_str()));
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    out
}

/// The exporter's safe name: characters other than `[a-zA-Z0-9:_]` become `_`, without repeats, and a leading digit
/// gets a `_` in front.
pub fn safe_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 1);
    if name.starts_with(|c: char| c.is_ascii_digit()) {
        out.push('_');
    }
    let mut underscore = false;
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == ':' {
            out.push(c);
            underscore = false;
        } else if !underscore {
            out.push('_');
            underscore = true;
        }
    }
    out
}

fn snake_case(name: &str) -> String {
    let mut chars = name.chars();
    let Some(first) = chars.next() else { return String::new() };
    let mut out: String = first.to_lowercase().collect();
    let mut previous = first.is_uppercase() || first == '_';
    for c in chars {
        if !previous && c.is_uppercase() {
            out.push('_');
        }
        out.extend(c.to_lowercase());
        previous = c.is_uppercase() || c == '_';
    }
    out
}

/// Java's `Double.valueOf`, for the forms that configurations use.
fn java_double_value(s: &str) -> Option<f64> {
    let s = s.trim().trim_end_matches(['d', 'D', 'f', 'F']);
    match s {
        "NaN" => Some(f64::NAN),
        "Infinity" | "+Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ if s.contains(|c: char| c.is_ascii_alphabetic() && c != 'e' && c != 'E') => None,
        _ => s.parse().ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bean(properties: &[(&str, &str)], attribute: &str, value: f64) -> Bean {
        Bean {
            domain: "kafka.consumer".into(),
            properties: properties.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect(),
            attribute: attribute.into(),
            value,
            text: crate::kafka_metrics::java_double(value),
            description: format!("The {attribute}."),
        }
    }

    #[test]
    fn rules_like_the_exporter() {
        let exporter = Exporter::parse(
            r#"
lowercaseOutputLabelNames: true
excludeObjectNames: ["kafka.consumer:type=consumer-node-metrics,*"]
rules:
  - pattern: kafka.consumer<type=consumer-fetch-manager-metrics, client-id=(.+)><>records-consumed-total
    name: Bridge_Consumed
    type: COUNTER
    help: consumed by $1
    labels: {Client: "$1", empty: ""}
  - pattern: "kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>assigned-partitions: (.+)"
    name: assigned_x
    value: "$2"
    valueFactor: 10
    type: UNTYPED
  - pattern: kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>([a-z-]+)-total
    name: dup
    type: GAUGE
  - pattern: kafka.consumer<type=consumer-coordinator-metrics, client-id=(.+)><>([a-z-]+)-rate
    name: dup
    type: COUNTER
  - pattern: kafka.consumer<type=consumer-metrics, client-id=(.+)><>(request)-total
  - pattern: kafka.consumer<type=consumer-metrics, client-id=(.+)><>connection-count
    name: 9count-$1
  - pattern: kafka.consumer<type=app-info, client-id=(.+)><>.*
    name: ""
"#,
        )
        .unwrap();
        let c1 = ("client-id", "c1");
        let fetch = ("type", "consumer-fetch-manager-metrics");
        let coordinator = ("type", "consumer-coordinator-metrics");
        let out = exporter.render(&[
            bean(&[fetch, c1], "records-consumed-total", 10.0),
            bean(&[fetch, c1, ("topic", "t")], "records-consumed-total", 10.0),
            bean(&[coordinator, c1], "assigned-partitions", 2.0),
            bean(&[coordinator, c1], "commit-total", 2.0),
            bean(&[coordinator, c1], "commit-rate", 0.5),
            bean(&[("type", "consumer-metrics"), c1], "request-total", 30.0),
            bean(&[("type", "consumer-metrics"), c1], "connection-count", 3.0),
            bean(&[("type", "app-info"), c1], "start-time-ms", 1.0),
            bean(&[("type", "consumer-node-metrics"), c1, ("node-id", "node-1")], "request-total", 1.0),
        ]);
        let expected = r#"# HELP Bridge_Consumed_total consumed by c1
# TYPE Bridge_Consumed_total counter
Bridge_Consumed_total{client="c1"} 10.0
Bridge_Consumed_total{client="c1, topic=t"} 10.0
# HELP _9count_c1 The connection-count. kafka.consumer:name=null,type=consumer-metrics,attribute=connection-count
# TYPE _9count_c1 untyped
_9count_c1 3.0
# HELP assigned_x The assigned-partitions. kafka.consumer:name=null,type=consumer-coordinator-metrics,attribute=assigned-partitions
# TYPE assigned_x untyped
assigned_x 20.0
# HELP dup The commit-total. kafka.consumer:name=null,type=consumer-coordinator-metrics,attribute=commit-total
# TYPE dup untyped
dup{_objectname="kafka.consumer<type=consumer-coordinator-metrics, client-id=c1><>commit-rate"} 0.5
dup{_objectname="kafka.consumer<type=consumer-coordinator-metrics, client-id=c1><>commit-total"} 2.0
# HELP kafka_consumer_consumer_metrics_request The request-total. kafka.consumer:name=null,type=consumer-metrics,attribute=request-total
# TYPE kafka_consumer_consumer_metrics_request untyped
kafka_consumer_consumer_metrics_request{client_id="c1"} 30.0
"#;
        assert_eq!(out, expected);
    }

    #[test]
    fn validation_like_the_exporter() {
        assert_eq!(
            Exporter::parse("rules:\n  - name: x\n").unwrap_err(),
            "Must provide pattern, if name is given: {name=x}"
        );
        assert_eq!(
            Exporter::parse("rules:\n  - pattern: x\n    help: h\n").unwrap_err(),
            "Must provide name, if help or labels are given: {pattern=x, help=h}"
        );
        assert!(Exporter::parse("rules:\n  - pattern: x\n    valueFactor: abc\n").is_err());
        // The operator writes JSON.
        assert!(Exporter::parse(r#"{"lowercaseOutputName":true,"rules":[{"pattern":"x","name":"y"}]}"#).is_ok());
        assert!(Exporter::parse("").unwrap().rules.len() == 1);
    }

    #[test]
    fn names_and_patterns() {
        assert_eq!(
            safe_name("kafka.consumer_consumer-metrics_request-total"),
            "kafka_consumer_consumer_metrics_request_total"
        );
        assert_eq!(safe_name("9a--b"), "_9a_b");
        assert_eq!(metric_name("x_total_info"), "x");
        assert_eq!(snake_case("StartTimeMs"), "start_time_ms");
        assert!(glob("kafka.*", "kafka.consumer"));
        assert!(!glob("kafka.p?", "kafka.consumer"));
        let p = ObjectPattern::parse("kafka.consumer:type=consumer-*,*").unwrap();
        assert!(p.matches(&bean(&[("type", "consumer-metrics"), ("client-id", "c1")], "a", 1.0)));
        let exact = ObjectPattern::parse("kafka.consumer:type=consumer-metrics").unwrap();
        assert!(!exact.matches(&bean(&[("type", "consumer-metrics"), ("client-id", "c1")], "a", 1.0)));
    }
}
