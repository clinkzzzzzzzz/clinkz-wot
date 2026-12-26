//! Exploratory Rust architecture for the Engine. No protocol or runtime implementation.
//! Shared WoT operations, coverage rules and evidence need only core.
#![cfg_attr(provisioned_only, no_std)]
#![forbid(unsafe_code)]

#[cfg(not(provisioned_only))]
pub mod host;
pub mod provisioned;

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

    pub fn subscription(self) -> bool {
        use Operation::*;
        matches!(
            self,
            ObserveProperty | ObserveAllProperties | SubscribeEvent | SubscribeAllEvents
        )
    }

    pub fn is_control(self) -> bool {
        self.primary() != self
    }
}

/// Successful answers that the installed behavior can produce. All mappings
/// also commit to declared alternative branches, including negative replies.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answers {
    Finish,
    Continue,
    Either,
}

impl Answers {
    pub fn possible(self, op: Operation) -> bool {
        if op.subscription() {
            self == Self::Continue
        } else {
            op == Operation::InvokeAction || self == Self::Finish
        }
    }

    pub fn continues(self) -> bool {
        self != Self::Finish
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

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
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

/// Each control needs a compatible origin. A terminal route never issues
/// a continuation. Other routes must support the declared controls.
pub fn linked<'a, T: 'a>(
    routes: impl Iterator<Item = &'a T> + Clone,
    operation: impl Fn(&'a T) -> FormOp<'a>,
    continues: impl Fn(&T) -> bool,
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
            related(current.op.primary()).any(|start| continues(start) && connects(start, route))
        } else {
            !continues(route)
                || current.op.controls().iter().all(|&op| {
                    related(op).next().is_none()
                        || related(op).any(|control| connects(route, control))
                })
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Evidence about handoff of this operation to the binding's delivery
/// service or the application handler. It says nothing about business effects.
pub enum Dispatch {
    Excluded,
    Possible,
    Accepted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Branch {
    Primary,
    Additional { index: usize, success: bool },
}

/// Coordinates within the original TD. An additional index is Form-local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coordinate {
    pub form: usize,
    pub branch: Branch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error<I = Coordinate> {
    pub cause: Failure,
    pub dispatch: Dispatch,
    pub response: Option<I>,
}

impl<I> Error<I> {
    pub fn before(cause: Failure) -> Self {
        Self {
            cause,
            dispatch: Dispatch::Excluded,
            response: None,
        }
    }

    pub fn uncertain(cause: Failure) -> Self {
        Self {
            cause,
            dispatch: Dispatch::Possible,
            response: None,
        }
    }

    pub fn accepted(cause: Failure) -> Self {
        Self {
            cause,
            dispatch: Dispatch::Accepted,
            response: None,
        }
    }
}

impl Coordinate {
    pub fn failed(self, cause: Failure) -> Error {
        Error {
            response: Some(self),
            ..Error::accepted(cause)
        }
    }
}

pub type Outcome<T> = core::result::Result<T, Error>;

/// What the binding knows about this receiver and its backing subscription.
/// An interrupted stop may leave the original control available for resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Termination {
    Receiving,
    Detached,
    Pending,
    Confirmed,
    Uncertain,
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
