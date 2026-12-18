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

fn scheme<'a>(instance: &'a Instance, path: &PreparedForm) -> Option<&'a str> {
    let href = &instance.td.endpoint(&path.form).href;
    href.split_once(':')
        .filter(|(prefix, _)| !prefix.contains(['/', '?', '#', '{']))
        .map(|(scheme, _)| scheme)
        .or_else(|| instance.td.identity().base_scheme())
}

mod http;
mod mqtt;

pub use http::{Http, HttpPublisher, Listener, StatusResource};
pub use mqtt::Broker;
