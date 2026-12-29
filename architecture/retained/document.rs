//! Deliberately closed TD 1.1 document subset. Unsupported vocabulary or
//! shape fails admission. No fetching, protocol selection or implicit credentials.
use super::*;
use fluent_uri::Uri;
use serde::de::{self, DeserializeSeed, Visitor};
use std::fmt;

const BAD: Failure = Failure::InvalidDescription;
const UNSUPPORTED: Failure = Failure::Unsupported;
const JSON: &str = "application/json";
const CONTEXT: &str = "https://www.w3.org/2022/wot/td/v1.1";

// Use the JSON decoder for syntax and escapes. Inspect keys before insertion,
// including inside arrays. Numeric schemas and values are outside this slice.
#[derive(Clone, Copy)]
struct Tree(usize);
impl<'de> DeserializeSeed<'de> for Tree {
    type Value = Value;
    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> std::result::Result<Value, D::Error> {
        if self.0 == 0 {
            return Err(de::Error::custom("document depth exceeded"));
        }
        d.deserialize_any(Tree(self.0 - 1))
    }
}
impl<'de> Visitor<'de> for Tree {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("TD string, boolean, array or object")
    }
    fn visit_bool<E>(self, v: bool) -> std::result::Result<Value, E> {
        Ok(Value::Bool(v))
    }
    fn visit_str<E>(self, s: &str) -> std::result::Result<Value, E> {
        Ok(Value::Text(s.into()))
    }
    fn visit_seq<A: de::SeqAccess<'de>>(self, mut a: A) -> std::result::Result<Value, A::Error> {
        let mut values = vec![];
        while let Some(v) = a.next_element_seed(self)? {
            values.push(v);
        }
        Ok(Value::Array(values))
    }
    fn visit_map<A: de::MapAccess<'de>>(self, mut a: A) -> std::result::Result<Value, A::Error> {
        let mut fields = Map::new();
        while let Some(key) = a.next_key::<String>()? {
            if fields.contains_key(key.as_str()) {
                return Err(de::Error::custom("duplicate key"));
            }
            fields.insert(key.into(), a.next_value_seed(self)?);
        }
        Ok(Value::Object(fields))
    }
}

pub(super) fn parse(bytes: &[u8], depth: usize) -> Result<Map<Value>> {
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let Value::Object(root) = Tree(depth).deserialize(&mut decoder).map_err(|_| BAD)? else {
        return Err(BAD);
    };
    decoder.end().map_err(|_| BAD)?;
    Ok(root)
}

pub(super) fn serialize(source: &Map<Value>) -> Result<Vec<u8>> {
    fn encode(v: &Value) -> Result<serde_json::Value> {
        Ok(match v {
            Value::Bool(b) => (*b).into(),
            Value::Text(s) => s.as_ref().into(),
            Value::Object(map) => serde_json::Value::Object(
                map.iter()
                    .map(|(k, v)| Ok((k.to_string(), encode(v)?)))
                    .collect::<Result<_>>()?,
            ),
            Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(encode).collect::<Result<_>>()?)
            }
            _ => return Err(UNSUPPORTED),
        })
    }
    serde_json::to_vec(&encode(&Value::Object(source.clone()))?).map_err(|_| BAD)
}

type Fields = Map<Value>;
fn only(m: &Fields, terms: &[&str]) -> Result<()> {
    if m.keys().any(|k| !terms.contains(&k.as_ref())) {
        Err(UNSUPPORTED)
    } else {
        Ok(())
    }
}
fn object(v: &Value) -> Result<&Fields> {
    if let Value::Object(m) = v {
        Ok(m)
    } else {
        Err(BAD)
    }
}
fn list(v: &Value) -> Result<&[Value]> {
    if let Value::Array(items) = v
        && !items.is_empty()
    {
        Ok(items)
    } else {
        Err(BAD)
    }
}
fn text(v: &Value) -> Result<Name> {
    if let Value::Text(s) = v
        && !s.is_empty()
    {
        Ok(s.clone())
    } else {
        Err(BAD)
    }
}
fn required(m: &Fields, k: &str) -> Result<Name> {
    text(m.get(k).ok_or(BAD)?)
}
fn flag(m: &Fields, k: &str) -> Result<bool> {
    match m.get(k) {
        None => Ok(false),
        Some(Value::Bool(v)) => Ok(*v),
        _ => Err(BAD),
    }
}
fn names(v: &Value) -> Result<Vec<Name>> {
    if matches!(v, Value::Text(_)) {
        Ok(vec![text(v)?])
    } else {
        list(v)?.iter().map(text).collect()
    }
}

fn string(m: &Fields) -> Result<Schema> {
    let ty = required(m, "type")?;
    if ty.as_ref() != "string" {
        return Err(UNSUPPORTED);
    }
    let mut terms = Map::from([("type".into(), Value::Text(ty))]);
    if let Some(unit) = m.get("unit") {
        terms.insert("unit".into(), Value::Text(text(unit)?));
    }
    let schema = Schema {
        terms,
        read_only: flag(m, "readOnly")?,
        write_only: flag(m, "writeOnly")?,
        alternatives: vec![],
        properties: Map::new(),
        items: vec![],
    };
    if schema.read_only && schema.write_only {
        return Err(BAD);
    }
    Ok(schema)
}
fn simple(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}
fn schemas(v: Option<&Value>) -> Result<Map<Schema>> {
    let mut result = Map::new();
    if let Some(v) = v {
        for (name, value) in object(v)? {
            if !simple(name) {
                return Err(UNSUPPORTED);
            }
            let m = object(value)?;
            only(m, &["type"])?;
            result.insert(name.clone(), string(m)?);
        }
    }
    Ok(result)
}
fn schemes(value: &Value) -> Result<Map<SecurityScheme>> {
    let mut definitions = Map::new();
    for (id, entry) in object(value)? {
        let m = object(entry)?;
        let scheme = required(m, "scheme")?;
        match scheme.as_ref() {
            "nosec" => only(m, &["scheme"])?,
            "apikey" => {
                only(m, &["scheme", "in", "name"])?;
                if required(m, "in")?.as_ref() != "header" || !simple(&required(m, "name")?) {
                    return Err(UNSUPPORTED);
                }
            }
            _ => return Err(UNSUPPORTED),
        }
        let mut parameters = m.clone();
        parameters.remove("scheme");
        definitions.insert(id.clone(), SecurityScheme::Scheme { scheme, parameters });
    }
    Ok(definitions)
}

// This slice handles hierarchical URIs with simple path segments and
// whole-segment variables. Leave scheme eligibility to actual bindings.
fn origin(uri: &str) -> Result<(&str, &str)> {
    let parsed = Uri::parse(uri).map_err(|_| BAD)?;
    let authority = parsed.authority().ok_or(UNSUPPORTED)?;
    if authority.userinfo().is_some() || authority.host().is_empty() || parsed.fragment().is_some()
    {
        return Err(UNSUPPORTED);
    }
    let (scheme, tail) = uri.split_once("://").ok_or(UNSUPPORTED)?;
    let prefix = tail.split(['/', '?']).next().ok_or(BAD)?;
    Ok((scheme, prefix))
}
fn resolve(
    href: &str,
    base: Option<&str>,
    local: &Map<Schema>,
    global: &Map<Schema>,
) -> Result<(Name, Name, Vec<Name>)> {
    let url = if href.starts_with('/') {
        let (scheme, authority) = origin(base.ok_or(UNSUPPORTED)?)?;
        format!("{scheme}://{authority}{href}")
    } else {
        href.to_owned()
    };
    let (_, tail) = url.split_once("://").ok_or(UNSUPPORTED)?;
    let (_, path) = tail.split_once('/').ok_or(UNSUPPORTED)?;
    // URI template braces are legal only in the path grammar below.
    let prefix = &url[..url.len() - path.len()];
    if prefix.contains('?') {
        return Err(UNSUPPORTED);
    }
    let (scheme, _) = origin(prefix)?;
    let mut variables = vec![];
    for segment in path.split('/') {
        if let Some(key) = segment.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
            if !local.contains_key(key) && !global.contains_key(key) {
                return Err(BAD);
            }
            if !variables.iter().any(|n: &Name| n.as_ref() == key) {
                variables.push(key.into());
            }
        } else if !simple(segment) {
            return Err(UNSUPPORTED);
        }
    }
    Ok((url.as_str().into(), scheme.into(), variables))
}

fn response(m: &Fields, default: &Name, primary: bool) -> Result<ExpectedResponse> {
    if primary {
        only(m, &["contentType"])?;
    } else {
        only(m, &["success", "contentType", "schema"])?;
    }
    Ok(ExpectedResponse {
        media_type: m
            .get("contentType")
            .map(text)
            .transpose()?
            .unwrap_or_else(|| default.clone()),
        schema: m.get("schema").map(text).transpose()?,
        success: primary || flag(m, "success")?,
        terms: m.clone(),
    })
}

pub(super) fn project(
    root: &Fields,
    origin: Option<Name>,
) -> Result<(Structure, Metadata, Vec<OccurrenceTerms>)> {
    only(
        root,
        &[
            "@context",
            "title",
            "base",
            "profile",
            "securityDefinitions",
            "security",
            "uriVariables",
            "properties",
            "schemaDefinitions",
        ],
    )?;
    if required(root, "@context")?.as_ref() != CONTEXT {
        return Err(UNSUPPORTED);
    }
    let metadata = Metadata {
        id: None,
        title: required(root, "title")?,
        base: root.get("base").map(text).transpose()?,
        retrieved_from: origin,
    };
    if let Some(base) = &metadata.base {
        self::origin(base)?;
    }
    let profiles = root
        .get("profile")
        .map(names)
        .transpose()?
        .unwrap_or_default();
    if profiles.iter().any(|p| Uri::parse(p.as_ref()).is_err()) {
        return Err(UNSUPPORTED);
    }
    let mut s = Structure {
        edition: Edition::Td11,
        contexts: Map::new(),
        profiles,
        links: vec![],
        schemas: schemas(root.get("schemaDefinitions"))?,
        security_definitions: schemes(root.get("securityDefinitions").ok_or(BAD)?)?,
        security: names(root.get("security").ok_or(BAD)?)?,
        variables: schemas(root.get("uriVariables"))?,
        properties: Map::new(),
        actions: Map::new(),
        events: Map::new(),
        forms: vec![],
        operations: BTreeMap::new(),
    };
    let mut occurrences = vec![];
    for (name, value) in object(root.get("properties").ok_or(UNSUPPORTED)?)? {
        if !simple(name) {
            return Err(UNSUPPORTED);
        }
        let property = object(value)?;
        only(
            property,
            &[
                "type",
                "unit",
                "readOnly",
                "writeOnly",
                "uriVariables",
                "forms",
            ],
        )?;
        let schema = Arc::new(string(property)?);
        let local = schemas(property.get("uriVariables"))?;
        for item in list(property.get("forms").ok_or(BAD)?)? {
            let f = object(item)?;
            only(
                f,
                &[
                    "href",
                    "op",
                    "contentType",
                    "security",
                    "response",
                    "additionalResponses",
                ],
            )?;
            let operations = f
                .get("op")
                .map(names)
                .transpose()?
                .unwrap_or_default()
                .iter()
                .map(|op| match op.as_ref() {
                    "readproperty" if !schema.write_only => Ok(Operation::ReadProperty),
                    "writeproperty" if !schema.read_only => Ok(Operation::WriteProperty),
                    _ => Err(UNSUPPORTED),
                })
                .collect::<Result<Vec<_>>>()?;
            let (href, scheme, ordinary_variables) = resolve(
                &required(f, "href")?,
                metadata
                    .base
                    .as_deref()
                    .or(metadata.retrieved_from.as_deref()),
                &local,
                &s.variables,
            )?;
            occurrences.push(OccurrenceTerms {
                href,
                scheme,
                declared: f.clone(),
                expanded: Map::new(),
                ordinary_variables,
            });
            let media_type = f
                .get("contentType")
                .map(text)
                .transpose()?
                .unwrap_or_else(|| JSON.into());
            let primary = match f.get("response") {
                Some(v) => {
                    let m = object(v)?;
                    required(m, "contentType")?;
                    response(m, &media_type, true)?
                }
                None => response(&Map::new(), &media_type, true)?,
            };
            let additional = match f.get("additionalResponses") {
                Some(v) => list(v)?
                    .iter()
                    .map(|item| response(object(item)?, &media_type, false))
                    .collect::<Result<_>>()?,
                None => vec![],
            };
            s.forms.push(FormTerms {
                scope: Scope::Property(name.clone()),
                operations,
                media_type,
                coding: None,
                subprotocol: None,
                declared_security: f.get("security").map(names).transpose()?,
                scopes: vec![],
                response: primary,
                additional,
            });
        }
        s.properties.insert(
            name.clone(),
            InteractionAffordance {
                kind: AffordanceKind::Property {
                    schema,
                    observable: false,
                },
                variables: local,
                terms: property.clone(),
            },
        );
    }
    if occurrences.is_empty() {
        return Err(UNSUPPORTED);
    }
    Ok((s, metadata, occurrences))
}
