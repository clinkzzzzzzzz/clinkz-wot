//! Runtime configuration with std. A document, a prepared interface and a live Thing
//! are independently usable values with different owners.
use crate::{ActionState, Failure, Operation};
pub use crate::{Branch, Error, Outcome, ResponseId, Termination};
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

pub mod binding;
pub mod consumer;
pub mod data;
pub mod description;
pub mod preparation;
pub mod producer;
pub mod provisioning;
pub mod runtime;

pub use consumer::{ConsumedThing, Consumer, Invocation, Subscription};
pub use description::{Processor, ThingDescription, ThingModel};
pub use producer::{Behavior, ExposedThing, Producer};
pub use runtime::{Builder, Servient};

pub type Name = Arc<str>;
pub type Map<T> = BTreeMap<Name, T>;
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type Result<T> = std::result::Result<T, Failure>;

/// Document numbers keep their lexical representation. Binary values are
/// available to payload codecs without a JSON round trip.
#[derive(Clone, PartialEq, Eq)]
pub enum Value {
    Null,
    Bool(bool),
    Number(Name),
    Text(Name),
    Bytes(Arc<[u8]>),
    Array(Vec<Value>),
    Object(Map<Value>),
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    pub op: Operation,
    pub name: Option<Name>, // None for a Thing-level form
}

impl Key {
    pub fn named(op: Operation, name: Name) -> Self {
        Self {
            op,
            name: Some(name),
        }
    }
    pub fn root(op: Operation) -> Self {
        Self { op, name: None }
    }
    pub fn related(&self, op: Operation) -> Self {
        Self {
            op,
            name: self.name.clone(),
        }
    }
}

pub enum Members {
    All,
    Selected(Vec<Name>),
}

/// One request for one form, including native collection operations.
pub enum Request {
    Read(Name),
    Write(Name, Value),
    ReadProperties(Members),
    WriteProperties { all: bool, values: Map<Value> },
    Invoke { action: Name, input: Option<Value> },
    QueryAllActions,
    Observe(Name),
    ObserveAll,
    Subscribe { event: Name, input: Option<Value> },
    SubscribeAll(Map<Value>),
}

impl Request {
    pub fn key(&self) -> Key {
        use Operation::*;
        match self {
            Self::Read(p) => Key::named(ReadProperty, p.clone()),
            Self::Write(p, _) => Key::named(WriteProperty, p.clone()),
            Self::ReadProperties(Members::All) => Key::root(ReadAllProperties),
            Self::ReadProperties(Members::Selected(_)) => Key::root(ReadMultipleProperties),
            Self::WriteProperties { all, .. } => Key::root(if *all {
                WriteAllProperties
            } else {
                WriteMultipleProperties
            }),
            Self::Invoke { action, .. } => Key::named(InvokeAction, action.clone()),
            Self::QueryAllActions => Key::root(QueryAllActions),
            Self::Observe(p) => Key::named(ObserveProperty, p.clone()),
            Self::ObserveAll => Key::root(ObserveAllProperties),
            Self::Subscribe { event, .. } => Key::named(SubscribeEvent, event.clone()),
            Self::SubscribeAll(_) => Key::root(SubscribeAllEvents),
        }
    }
}

/// Deployment inputs remain outside the TD. A caller can supply a TD alone.
pub struct TargetConfig {
    pub td: ThingDescription,
    pub principal: Option<Name>,
    pub credential_set: Option<Name>,
    pub routing: Map<Value>,
    /// Persistent URI operands scoped to one Form.
    pub variables: BTreeMap<usize, Map<Value>>,
}

impl From<ThingDescription> for TargetConfig {
    fn from(td: ThingDescription) -> Self {
        Self {
            td,
            principal: None,
            credential_set: None,
            routing: Map::new(),
            variables: BTreeMap::new(),
        }
    }
}

pub struct Options {
    pub variables: Map<Value>,
    pub deadline: std::time::Instant,
}

/// Even a declared error response is a reply. Retain its Form alongside
/// the branch when passing it to the application.
pub struct Reply {
    pub response: ResponseId,
    pub value: Option<Value>,
}

pub struct QueryResult {
    pub reply: Reply,
    /// A declared alternative can carry a diagnostic instead of a status.
    pub status: Option<Status>,
}

pub struct Status {
    pub state: ActionState,
    pub output: Option<Value>,
}

#[derive(Clone)]
pub struct Occurrence {
    pub member: Name,
    pub data: Option<Value>,
}
