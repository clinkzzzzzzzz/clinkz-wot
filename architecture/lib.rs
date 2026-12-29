//! One WoT interaction contract. Protocol recognition and native progress
//! belong to bindings. The contract and scoped execution require only core.
#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]

pub mod plan;
#[cfg(feature = "std")]
pub mod provisioning;
#[cfg(feature = "std")]
pub mod retained;
pub mod scoped;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

impl Branch {
    pub fn classify(
        index: Option<usize>,
        success: impl FnOnce(usize) -> Option<bool>,
    ) -> Result<Self, Failure> {
        Ok(match index {
            None => Self::Primary,
            Some(index) => Self::Additional {
                index,
                success: success(index).ok_or(Failure::InvalidData)?,
            },
        })
    }

    fn matches(self, success: impl FnOnce(usize) -> Option<bool>) -> bool {
        match self {
            Self::Primary => true,
            Self::Additional {
                index,
                success: got,
            } => success(index) == Some(got),
        }
    }

    pub fn negative(self) -> bool {
        matches!(self, Self::Additional { success: false, .. })
    }
}

/// The semantic envelope, after a binding has classified the wire response.
/// Checking the payload representation and the original work are separate obligations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyKind {
    Finished,
    Accepted,
    Subscribed,
    Query(Option<ActionState>),
    Control,
}

impl ReplyKind {
    pub fn allowed(self, op: Operation, answers: Answers, branch: Branch) -> bool {
        match self {
            Self::Finished => {
                !op.is_control() && (branch.negative() || answers != Answers::Continue)
            }
            Self::Accepted => {
                op == Operation::InvokeAction && answers.continues() && !branch.negative()
            }
            Self::Subscribed => op.subscription() && answers.continues() && !branch.negative(),
            Self::Query(status) => {
                op == Operation::QueryAction
                    && match status {
                        None => branch != Branch::Primary,
                        Some(_) => !branch.negative(),
                    }
            }
            Self::Control => op.is_control() && op != Operation::QueryAction,
        }
    }
}

impl<I> Error<I> {
    /// A foreign branch cannot identify this result. Preserve the independently
    /// reported handoff even if a collaborator supplied an inconsistent error.
    pub fn checked(self, owns: impl FnOnce(&I) -> bool) -> Self {
        if self
            .response
            .as_ref()
            .is_some_and(|r| self.dispatch != Dispatch::Accepted || !owns(r))
        {
            Self {
                cause: Failure::InvalidData,
                response: None,
                ..self
            }
        } else {
            self
        }
    }
}

/// The schedule a mapping commits to within one original invocation.
/// Independent requires native progress, including during a stalled Query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Controls {
    Serial,
    Independent,
}

impl Failure {
    /// Only with recognized acceptance, an independent token and declared
    /// controls. Never use an authorization or retirement failure for recovery.
    pub fn permits_recovery(self) -> bool {
        matches!(
            self,
            Self::InvalidData | Self::Transport | Self::Deadline | Self::Capacity
        )
    }
}
