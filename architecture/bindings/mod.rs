//! Independent binding authors' view of the public library.
//! Pool, Router and Session stand for libraries selected by the integrator.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use wot::host::{binding::*, producer::*, runtime::*, *};
use wot::{Failure, Operation};

fn scheme<'a>(instance: &'a TargetConfig, path: &PreparedForm) -> Option<&'a str> {
    let href = &instance.td.endpoint(&path.form).href;
    href.split_once(':')
        .filter(|(prefix, _)| !prefix.contains(['/', '?', '#', '{']))
        .map(|(scheme, _)| scheme)
        .or_else(|| instance.td.metadata().base_scheme())
}

mod http;
mod mqtt;

pub use http::{ActionProfile, Http, HttpPublisher, Listener};
pub use mqtt::{Broker, Receiver, Session};
