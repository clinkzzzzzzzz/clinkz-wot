//! External application and integration scenarios. Build wot with
//! --cfg architecture_examples for synthetic projections only.
use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};
use wot::{
    Failure, Operation,
    Operation::*,
    host::{
        binding::*,
        description::fixtures::{action, local},
        producer::*,
        *,
    },
};

mod broker;
mod device;
mod publication;
mod requests;
mod routing;

fn run<T>(future: impl Future<Output = T>) -> T {
    match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(t) => t,
        _ => panic!("unexpected suspension"),
    }
}
fn options() -> Options {
    Options {
        variables: Map::new(),
        deadline: Instant::now() + Duration::from_secs(5),
    }
}
fn peer() -> Peer {
    Peer::Anonymous {
        endpoint: "test".into(),
    }
}
fn prop() -> Scope {
    Scope::Property("x".into())
}
fn v(s: &str) -> Value {
    Value::Text(s.into())
}
struct Return;
impl ReturnPath for Return {
    fn deliver(self: Box<Self>, _: Origin, _: Answer) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async { Ok(()) })
    }
}
