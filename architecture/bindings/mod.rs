//! Independent binding authors' view of the public library.
//! Pool, Router and Session stand for libraries selected by the integrator.
#![cfg_attr(not(feature = "std"), no_std)]

pub mod meter;
#[cfg(feature = "std")]
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
#[cfg(feature = "std")]
use wot::retained::{binding::*, producer::*, *};
#[cfg(feature = "std")]
use wot::{Failure, Operation};

#[cfg(feature = "std")]
mod http;
#[cfg(feature = "std")]
mod mqtt;

#[cfg(feature = "std")]
pub use http::{
    ActionProfile, Http, HttpPayload, HttpPublisher, HttpReply, HttpServer, HttpService, Listener,
    Location, Pool,
};
#[cfg(feature = "std")]
pub use mqtt::{Broker, Joined, Receiver, Session};
