//! Independent binding authors' view of the public library.
//! Pool, Router and Session stand for libraries selected by the integrator.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use wot::host::{
    binding::*,
    description::{Identity, Interface},
    producer::*,
    runtime::*,
    *,
};
use wot::{Effect, Failure, Operation};

fn scheme<'a>(path: &'a PreparedForm, base_scheme: Option<&'a str>) -> Option<&'a str> {
    path.form
        .href
        .split_once(':')
        .map(|(scheme, _)| scheme)
        .or(base_scheme)
}

mod http;
mod mqtt;

pub use http::{Http, HttpPublisher, Listener};
pub use mqtt::Broker;
