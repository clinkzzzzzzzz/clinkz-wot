//! Exploratory Rust architecture for the Engine. No protocol or runtime implementation.
//! The operation vocabulary and lifetime rules apply to both deployment models.
#![cfg_attr(target_os = "none", no_std)]
#![forbid(unsafe_code)]

pub mod device;
#[cfg(not(target_os = "none"))]
pub mod host;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Property,
    Action,
    Event,
    Thing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Operation {
    ReadProperty,
    WriteProperty,
    ObserveProperty,
    UnobserveProperty,
    InvokeAction,
    QueryAction,
    CancelAction,
    SubscribeEvent,
    UnsubscribeEvent,
    ReadAllProperties,
    WriteAllProperties,
    ReadMultipleProperties,
    WriteMultipleProperties,
    ObserveAllProperties,
    UnobserveAllProperties,
    SubscribeAllEvents,
    UnsubscribeAllEvents,
    QueryAllActions,
}

impl Operation {
    pub fn target(self) -> Target {
        use Operation::*;
        match self {
            ReadProperty | WriteProperty | ObserveProperty | UnobserveProperty => Target::Property,
            InvokeAction | QueryAction | CancelAction => Target::Action,
            SubscribeEvent | UnsubscribeEvent => Target::Event,
            _ => Target::Thing,
        }
    }

    pub fn controls(self) -> &'static [Self] {
        use Operation::*;
        match self {
            InvokeAction => &[QueryAction, CancelAction],
            ObserveProperty => &[UnobserveProperty],
            ObserveAllProperties => &[UnobserveAllProperties],
            SubscribeEvent => &[UnsubscribeEvent],
            SubscribeAllEvents => &[UnsubscribeAllEvents],
            _ => &[],
        }
    }

    pub fn primary(self) -> Self {
        use Operation::*;
        match self {
            QueryAction | CancelAction => InvokeAction,
            UnobserveProperty => ObserveProperty,
            UnobserveAllProperties => ObserveAllProperties,
            UnsubscribeEvent => SubscribeEvent,
            UnsubscribeAllEvents => SubscribeAllEvents,
            _ => self,
        }
    }

    pub fn is_control(self) -> bool {
        self.primary() != self
    }
}

/// One declared operation on one Form, after interpreting TD defaults.
/// A provisioning tool can emit these directly from an admitted description.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FormOp<'a> {
    pub name: Option<&'a str>,
    pub op: Operation,
    pub form: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Consumer,
    Producer,
}

impl FormOp<'_> {
    /// A change or event can reach both its named and Thing-wide listeners.
    pub fn delivers(&self, member: &str, event: bool) -> bool {
        use Operation::*;
        match (event, self.op) {
            (true, SubscribeAllEvents) | (false, ObserveAllProperties) => true,
            (true, SubscribeEvent) | (false, ObserveProperty) => self.name == Some(member),
            _ => false,
        }
    }

    pub fn covers(&self, other: &FormOp<'_>, role: Role) -> bool {
        self.name == other.name
            && self.op == other.op
            && (role == Role::Consumer || self.form == other.form)
    }
}

/// Check relationships against the actual selected routes. Every primary
/// must have each declared kind of control. Every control needs an origin.
pub fn linked<'a, T: 'a>(
    routes: impl Iterator<Item = &'a T> + Clone,
    operation: impl Fn(&'a T) -> FormOp<'a>,
    connects: impl Fn(&T, &T) -> bool,
) -> bool {
    routes.clone().all(|route| {
        let current = operation(route);
        let operation = &operation;
        let related = |op| {
            routes.clone().filter(move |r| {
                let other = operation(r);
                other.name == current.name && other.op == op
            })
        };
        if current.op.is_control() {
            related(current.op.primary()).any(|start| connects(start, route))
        } else {
            current.op.controls().iter().all(|&op| {
                related(op).next().is_none() || related(op).any(|control| connects(route, control))
            })
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    NotSent,
    Unknown,
    Confirmed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    InvalidDescription,
    InvalidData,
    Unsupported,
    Denied,
    Capacity,
    Conflict,
    Retired,
    Cancelled,
    Deadline,
    Transport,
    DeliveryGap,
    Cleanup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionState {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}
