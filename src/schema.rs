//! Request validation against the OpenAPI contract.
//!
//! Implements the JSON Schema keywords the contract uses, reporting failures with the texts and in the order of the
//! Vert.x validator, because they are part of the API (`validation_errors`).

use std::collections::HashMap;

use serde_json::{Map, Value};

#[derive(Debug, Default)]
struct Node {
    reference: Option<usize>,
    types: Vec<String>,
    one_of: Vec<Node>,
    required: Vec<String>,
    properties: Vec<(String, Node)>,
    closed: bool,
    items: Option<Box<Node>>,
    format: Option<Format>,
    minimum: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Int32,
    Int64,
    Byte,
}

pub struct Schemas {
    nodes: Vec<Node>,
    names: HashMap<String, usize>,
}

/// Handle to a named schema of the contract.
#[derive(Clone, Copy, Debug)]
pub struct SchemaId(usize);

impl Schemas {
    /// Loads `components.schemas` of an OpenAPI document.
    pub fn from_openapi(doc: &Value) -> Result<Self, String> {
        let defs = doc.pointer("/components/schemas").and_then(Value::as_object).ok_or("no components.schemas")?;
        let names: HashMap<String, usize> = defs.keys().enumerate().map(|(i, k)| (k.clone(), i)).collect();
        let nodes = defs.values().map(|v| compile(v, &names)).collect::<Result<_, _>>()?;
        Ok(Schemas { nodes, names })
    }

    pub fn id(&self, name: &str) -> Result<SchemaId, String> {
        self.names.get(name).map(|i| SchemaId(*i)).ok_or_else(|| format!("schema {name} is not in the contract"))
    }

    /// Returns the list of errors, empty when the value is valid.
    pub fn validate(&self, id: SchemaId, value: &Value) -> Vec<String> {
        let node = &self.nodes[id.0];
        // The common case is a valid document: errors are only collected in a second pass.
        if self.check(node, value, None) {
            return Vec::new();
        }
        let mut errors = Vec::new();
        self.check(node, value, Some(&mut errors));
        errors
    }

    fn check(&self, node: &Node, value: &Value, mut errors: Option<&mut Vec<String>>) -> bool {
        let mut valid = true;
        // Without an error list the first failure settles the answer.
        macro_rules! fail {
            ($($message:tt)*) => {{
                valid = false;
                match errors.as_deref_mut() {
                    Some(e) => e.push(format!($($message)*)),
                    None => return false,
                }
            }};
        }
        // Runs a nested check, placing its own errors after the given introduction.
        macro_rules! nested {
            ($node:expr, $value:expr, $($message:tt)*) => {{
                let mut inner = Vec::new();
                let ok = self.check($node, $value, errors.is_some().then_some(&mut inner));
                if !ok {
                    fail!($($message)*);
                    if let Some(e) = errors.as_deref_mut() {
                        e.append(&mut inner);
                    }
                }
                ok
            }};
        }

        if let Some(target) = node.reference {
            nested!(&self.nodes[target], value, "A subschema had errors");
        }
        if !node.types.is_empty() && !node.types.iter().any(|t| has_type(value, t)) {
            fail!("Instance type {} is invalid. Expected {}", type_of(value), node.types.join(", "));
        }
        if !node.one_of.is_empty() {
            let mut inner = Vec::new();
            let matches =
                node.one_of.iter().filter(|n| self.check(n, value, errors.is_some().then_some(&mut inner))).count();
            if matches != 1 {
                fail!("Instance does not match exactly one subschema ({matches} matches)");
                if let Some(e) = errors.as_deref_mut() {
                    e.append(&mut inner);
                }
            }
        }
        match value {
            Value::Object(object) => {
                for key in &node.required {
                    if !object.contains_key(key) {
                        fail!("Instance does not have required property \"{key}\"");
                    }
                }
                let mut invalid: Vec<&str> = Vec::new();
                for (key, property) in &node.properties {
                    if let Some(v) = object.get(key)
                        && !nested!(property, v, "Property \"{key}\" does not match schema")
                    {
                        invalid.push(key);
                    }
                }
                if node.closed {
                    for key in object.keys() {
                        if !node.properties.iter().any(|(k, _)| k == key) || invalid.contains(&key.as_str()) {
                            fail!("Property \"{key}\" does not match additional properties schema");
                        }
                    }
                }
            }
            Value::Array(array) => {
                if let Some(items) = &node.items {
                    for v in array {
                        nested!(items, v, "Items did not match schema");
                    }
                }
            }
            Value::Number(n) => {
                if let Some(minimum) = node.minimum
                    && n.as_f64().is_some_and(|f| f < minimum as f64)
                {
                    fail!("{n} is less than {minimum}");
                }
            }
            Value::String(s) if node.format == Some(Format::Byte) && !is_padded_base64(s) => {
                fail!("String does not match format \"byte\"");
            }
            _ => {}
        }
        match node.format {
            Some(Format::Int32) if !integer(value).is_some_and(|i| i32::try_from(i).is_ok()) => {
                fail!("Integer does not match the format \"int32\"");
            }
            Some(Format::Int64) if integer(value).is_none() => {
                fail!("Integer does not match the format \"int64\"");
            }
            _ => {}
        }
        valid
    }
}

/// Validates a path or query parameter. Vert.x reads it as JSON when possible and as a string otherwise.
pub fn check_parameter(raw: &str, expected: &str, minimum: Option<i64>) -> Result<(), String> {
    let value = serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned()));
    if !has_type(&value, expected) {
        return Err(format!("Instance type {} is invalid. Expected {expected}", type_of(&value)));
    }
    match (value.as_f64(), minimum) {
        (Some(n), Some(minimum)) if n < minimum as f64 => Err(format!("{value} is less than {minimum}")),
        _ => Ok(()),
    }
}

fn compile(v: &Value, names: &HashMap<String, usize>) -> Result<Node, String> {
    let mut node = Node::default();
    let empty = Map::new();
    for (key, v) in v.as_object().unwrap_or(&empty) {
        let strings = |v: &Value| -> Vec<String> {
            v.as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned).collect()
        };
        match key.as_str() {
            "$ref" => {
                let name = v.as_str().and_then(|r| r.strip_prefix("#/components/schemas/")).unwrap_or_default();
                node.reference = Some(*names.get(name).ok_or_else(|| format!("unresolved reference {v}"))?);
            }
            "type" => node.types = v.as_str().map_or_else(|| strings(v), |t| vec![t.to_owned()]),
            "required" => node.required = strings(v),
            "properties" => {
                for (name, p) in v.as_object().into_iter().flatten() {
                    node.properties.push((name.clone(), compile(p, names)?));
                }
            }
            // Only responses use a schema here.
            "additionalProperties" => node.closed = v == &Value::Bool(false),
            "items" => node.items = Some(Box::new(compile(v, names)?)),
            "oneOf" => {
                node.one_of =
                    v.as_array().into_iter().flatten().map(|s| compile(s, names)).collect::<Result<_, _>>()?;
            }
            "format" => {
                node.format = match v.as_str() {
                    Some("int32") => Some(Format::Int32),
                    Some("int64") => Some(Format::Int64),
                    Some("byte") => Some(Format::Byte),
                    _ => return Err(format!("unsupported format {v}")),
                };
            }
            "minimum" => node.minimum = v.as_i64(),
            "title" | "description" | "example" | "examples" => {}
            other => return Err(format!("unsupported schema keyword {other}")),
        }
    }
    Ok(node)
}

fn type_of(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn has_type(v: &Value, t: &str) -> bool {
    match t {
        "integer" => v.as_number().is_some_and(|n| {
            let s = n.as_str();
            !s.contains(['.', 'e', 'E']) || s.parse::<f64>().is_ok_and(|f| f % 1.0 == 0.0)
        }),
        _ => type_of(v) == t,
    }
}

/// Integer as the Java JSON parser types it: `1.0` is a double.
fn integer(v: &Value) -> Option<i64> {
    v.as_number().and_then(|n| n.as_str().parse().ok())
}

fn is_padded_base64(s: &str) -> bool {
    let body = s.strip_suffix("==").or_else(|| s.strip_suffix('=')).unwrap_or(s);
    !s.is_empty()
        && s.len().is_multiple_of(4)
        && body.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn errors(schema: &str, json: &str) -> Vec<String> {
        let doc = serde_json::from_str(include_str!("../resources/openapi.json")).unwrap();
        let schemas = Schemas::from_openapi(&doc).unwrap();
        schemas.validate(schemas.id(schema).unwrap(), &serde_json::from_str(json).unwrap())
    }

    /// Expected lists captured from strimzi/kafka-bridge:1.3.0.
    #[test]
    fn reference_error_lists() {
        assert!(
            errors("ProducerRecordList", r#"{"records":[{"key":"a","value":{"b":[1]},"partition":0}]}"#).is_empty()
        );
        assert_eq!(errors("ProducerRecordList", "[]"), ["Instance type array is invalid. Expected object"]);
        assert_eq!(
            errors("ProducerRecordList", r#"{"records":[{"foo":1},{"value":5,"partition":"a"}],"bar":2}"#),
            [
                "Property \"records\" does not match schema",
                "Items did not match schema",
                "A subschema had errors",
                "Instance does not have required property \"value\"",
                "Property \"foo\" does not match additional properties schema",
                "Items did not match schema",
                "A subschema had errors",
                "Property \"value\" does not match schema",
                "A subschema had errors",
                "Instance does not match exactly one subschema (0 matches)",
                "Instance type number is invalid. Expected array",
                "Instance type number is invalid. Expected object",
                "Instance type number is invalid. Expected string",
                "Instance type number is invalid. Expected null",
                "Property \"partition\" does not match schema",
                "Instance type string is invalid. Expected integer",
                "Integer does not match the format \"int32\"",
                "Property \"value\" does not match additional properties schema",
                "Property \"partition\" does not match additional properties schema",
                "Property \"records\" does not match additional properties schema",
                "Property \"bar\" does not match additional properties schema",
            ]
        );
        assert_eq!(
            errors("NewTopic", r#"{"topic_name":"t","partitions_count":"x"}"#)[1],
            "Instance type string is invalid. Expected integer, null"
        );
    }

    #[test]
    fn parameters() {
        assert!(check_parameter("3", "integer", Some(0)).is_ok());
        assert!(check_parameter("true", "boolean", None).is_ok());
        assert_eq!(check_parameter("-1", "integer", Some(0)).unwrap_err(), "-1 is less than 0");
        assert_eq!(
            check_parameter("1.5", "integer", None).unwrap_err(),
            "Instance type number is invalid. Expected integer"
        );
        assert_eq!(
            check_parameter("maybe", "boolean", None).unwrap_err(),
            "Instance type string is invalid. Expected boolean"
        );
    }
}
