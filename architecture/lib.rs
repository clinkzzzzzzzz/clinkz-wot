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

    pub fn is_control(self) -> bool {
        use Operation::*;
        matches!(
            self,
            QueryAction
                | CancelAction
                | UnobserveProperty
                | UnobserveAllProperties
                | UnsubscribeEvent
                | UnsubscribeAllEvents
        )
    }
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
