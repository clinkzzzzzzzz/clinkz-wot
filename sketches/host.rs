//! Phase 1 experiment. Only the TD 1.1 cases exercised by review.rs.
//! Trusted fixture documents, absolute targets, no credentials, JSON values.
//! No network document loader, general TD validation or production API.
#![forbid(unsafe_code)]

use serde_json::Value;
use std::{collections::BTreeMap, future::Future, pin::Pin};

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Description,
    Unsupported,
    Security,
    Conflict,
    Input,
    Gone,
    Rejected,
    LostReply,
    Payload,
    Lagged(u64),
}
pub type Result<T> = std::result::Result<T, Error>;
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

// A reusable read/write definition. Each call makes a fresh future.
// The closure and each future may borrow the consumed Thing and its binding.
pub type Call<'a, I, O> = Box<dyn Fn(I) -> BoxFuture<'a, O> + Send + Sync + 'a>;

#[derive(Clone, Copy)]
pub enum Read<'a> {
    Property(&'a str),
    All,
}

#[derive(Clone, Copy)]
pub enum Source<'a> {
    Property(&'a str),
    Event(&'a str),
}

pub enum Invocation {
    Complete(Option<Value>),
    Running(Box<dyn ActionControl>),
}

pub trait ActionControl: Send {
    fn status(&mut self) -> BoxFuture<'_, Value>;
    fn cancel(&mut self) -> BoxFuture<'_, ()>;
}

pub trait Subscription: Send {
    fn next(&mut self) -> BoxFuture<'_, Option<Value>>;
    fn stop(self: Box<Self>) -> BoxFuture<'static, ()>;
}

// The binding can inspect fields at all three levels. Nothing here knows
// the syntax of an HTTP extension, a broker topic or an observation token.
#[derive(Clone, Copy)]
pub struct Form<'a> {
    pub td: &'a Value,
    pub context: &'a Value,
    pub raw: &'a Value,
    pub href: &'a str,
    pub op: &'static str,
}

impl Form<'_> {
    // Action controls must be declared explicitly. The invocation default
    // alone cannot establish how to query or cancel a particular invocation.
    pub fn declares(&self, op: &str) -> Result<bool> {
        Ok(self.raw.get("op").is_some() && offers(self.context, self.raw, op)?)
    }
}

// No traffic during selection. None declines a candidate, Err stops selection.
// Invocation and subscription setup return unpolled futures. The resulting
// handles own the state they need to outlive the consumed Thing.
pub trait Binding: Send + Sync {
    fn reader<'a>(&'a self, _: Form<'a>) -> Result<Option<Call<'a, (), Value>>> {
        Ok(None)
    }
    fn writer<'a>(&'a self, _: Form<'a>) -> Result<Option<Call<'a, Value, ()>>> {
        Ok(None)
    }
    fn invoke<'a>(
        &'a self,
        _: Form<'a>,
        _: &'a Value,
    ) -> Result<Option<BoxFuture<'a, Invocation>>> {
        Ok(None)
    }
    fn listen<'a>(&'a self, _: Form<'a>) -> Result<Option<BoxFuture<'a, Box<dyn Subscription>>>> {
        Ok(None)
    }
}

#[derive(Default)]
pub struct Servient {
    clients: BTreeMap<&'static str, Box<dyn Binding>>,
}

pub const TD11: &str = "https://www.w3.org/2022/wot/td/v1.1";

impl Servient {
    pub fn register(&mut self, scheme: &'static str, client: impl Binding + 'static) -> Result<()> {
        if self.clients.contains_key(scheme) {
            return Err(Error::Conflict);
        }
        self.clients.insert(scheme, Box::new(client));
        Ok(())
    }

    pub fn consume(&self, text: &[u8]) -> Result<ConsumedThing<'_>> {
        let td: Value = serde_json::from_slice(text).map_err(|_| Error::Description)?;
        if td["@context"] != TD11 || !td["title"].is_string() || td.get("security").is_none() {
            return Err(Error::Description);
        }
        Ok(ConsumedThing { td, servient: self })
    }
}

pub struct ConsumedThing<'s> {
    td: Value,
    servient: &'s Servient,
}

impl ConsumedThing<'_> {
    // Static wrappers keep schema decisions on the application side of
    // the SPI. Only the binding call and its future are erased.
    pub fn reader(&self, target: Read<'_>) -> Result<impl AsyncFn() -> Result<Value> + '_> {
        let (context, op) = match target {
            Read::Property(p) => (&self.td["properties"][p], "readproperty"),
            Read::All => (&self.td, "readallproperties"),
        };
        let fetch = self.select(context, op, |b, f| b.reader(f))?;
        Ok(async move || {
            let value = fetch(()).await?;
            if op == "readproperty" {
                check_integer(context, &value).map_err(|_| Error::Payload)?;
            } else {
                // This model only has readable integer properties. Tolerate
                // additional members in the reply.
                for (name, schema) in context["properties"]
                    .as_object()
                    .ok_or(Error::Description)?
                {
                    check_integer(schema, &value[name]).map_err(|_| Error::Payload)?;
                }
            }
            Ok(value)
        })
    }

    pub fn writer(&self, name: &str) -> Result<impl AsyncFn(Value) -> Result<()> + '_> {
        let schema = &self.td["properties"][name];
        let send = self.select(schema, "writeproperty", |b, f| b.writer(f))?;
        Ok(async move |value: Value| {
            check_integer(schema, &value)?;
            send(value).await
        })
    }

    pub async fn invoke(&self, name: &str, input: Value) -> Result<Invocation> {
        let action = &self.td["actions"][name];
        check_integer(&action["input"], &input)?;
        self.select(action, "invokeaction", |b, f| b.invoke(f, &input))?
            .await
    }

    pub async fn observe(&self, name: &str) -> Result<Box<dyn Subscription>> {
        self.select(&self.td["properties"][name], "observeproperty", |b, f| {
            b.listen(f)
        })?
        .await
    }

    pub async fn subscribe(&self, name: &str) -> Result<Box<dyn Subscription>> {
        self.select(&self.td["events"][name], "subscribeevent", |b, f| {
            b.listen(f)
        })?
        .await
    }

    fn select<'a, T>(
        &'a self,
        context: &'a Value,
        op: &'static str,
        bind: impl Fn(&'a dyn Binding, Form<'a>) -> Result<Option<T>>,
    ) -> Result<T> {
        let forms = context["forms"].as_array().ok_or(Error::Description)?;
        for raw in forms {
            if !offers(context, raw, op)? {
                continue;
            }
            let href = raw["href"].as_str().ok_or(Error::Description)?;
            let (scheme, _) = href.split_once(':').ok_or(Error::Unsupported)?;
            let Some(binding) = self.servient.clients.get(scheme) else {
                continue;
            };
            let security = raw.get("security").unwrap_or(&self.td["security"]);
            let name = security.as_str().ok_or(Error::Security)?;
            if self.td["securityDefinitions"][name]["scheme"] != "nosec" {
                return Err(Error::Security);
            }
            let form = Form {
                td: &self.td,
                context,
                raw,
                href,
                op,
            };
            if let Some(bound) = bind(binding.as_ref(), form)? {
                return Ok(bound);
            }
        }
        Err(Error::Unsupported)
    }
}

// Exact subset for lamp.rs. A complete processor needs directional rules
// for objects, arrays and alternatives, including extra response fields.
fn check_integer(schema: &Value, value: &Value) -> Result<()> {
    if schema["type"] != "integer" {
        return Err(Error::Unsupported);
    }
    let n = value.as_i64().ok_or(Error::Input)?;
    if schema["minimum"].as_i64().is_some_and(|min| n < min)
        || schema["maximum"].as_i64().is_some_and(|max| n > max)
    {
        return Err(Error::Input);
    }
    Ok(())
}

fn offers(context: &Value, form: &Value, op: &str) -> Result<bool> {
    if (matches!(op, "readproperty" | "observeproperty") && context["writeOnly"] == true)
        || (op == "writeproperty" && context["readOnly"] == true)
    {
        return Ok(false);
    }
    match form.get("op") {
        Some(Value::String(s)) => Ok(s == op),
        Some(Value::Array(a)) => Ok(a.iter().any(|s| s == op)),
        Some(_) => Err(Error::Description),
        None if op == "readallproperties" => Err(Error::Description),
        None => Ok(matches!(
            op,
            "readproperty"
                | "writeproperty"
                | "invokeaction"
                | "subscribeevent"
                | "unsubscribeevent"
        )),
    }
}

// Application callback surface for the example producer. The deployment
// chooses which capabilities to expose.
pub trait Properties: Send + Sync {
    fn read(&self, target: Read<'_>) -> Result<Value>;
    fn write(&self, name: &str, value: Value) -> Result<()>;
}

pub trait Actions: Send + Sync {
    fn invoke(&self, name: &str, input: &Value) -> Result<Invocation>;
}

pub trait Notifications: Send + Sync {
    fn watch(&self, source: Source<'_>) -> Result<Box<dyn Subscription>>;
}
