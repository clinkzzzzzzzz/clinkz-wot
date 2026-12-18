//! Public extension points. Bindings supply protocol mappings and retain
//! their native clients, listeners, correlation state and connection pools.
use super::description::{Form, Identity, Interface};
use super::producer::{Ingress, Publication};
use super::runtime::{Exchange, Grant, Peer};
use super::*;

#[derive(Clone, Copy)]
pub enum Role {
    Consumer,
    Producer,
}

pub trait Codec: Send + Sync {
    fn supports(&self, media_type: &str, coding: Option<&str>) -> bool;
    fn encode(&self, value: &Value, media_type: &str) -> Result<Vec<u8>>;
    fn decode(&self, bytes: &[u8], media_type: &str) -> Result<Value>;
}

pub struct Representation {
    pub media_type: Name,
    pub codec: Arc<dyn Codec>,
}

/// Compile-time support for a single operation on one form. Codec selection
/// includes every declared response, even one representing application failure.
pub struct PreparedForm {
    pub key: Key,
    pub form: Arc<Form>,
    pub security: Vec<Name>, // references to definitions in the admitted interface
    pub request: Representation,
    pub primary: Representation,
    pub additional: Vec<Representation>,
}

pub struct Offer<'a> {
    pub interface: &'a Interface,
    pub primary: &'a PreparedForm,
    pub controls: &'a BTreeMap<Operation, Vec<Arc<PreparedForm>>>,
    pub base_scheme: Option<&'a str>,
}

pub struct Selection {
    pub method: Arc<dyn ClientMethod>,
    pub controls: BTreeMap<Operation, usize>, // one index per described control
}

pub trait ClientBinding: Send + Sync {
    /// No traffic. Decline if the primary and its control forms cannot
    /// address the same job or subscription. Errors abort preparation.
    fn compile(self: Arc<Self>, offer: &Offer<'_>) -> Result<Option<Selection>>;
}

pub trait ClientMethod: Send + Sync {
    fn check_instance(
        &self,
        td: &ThingDescription,
        primary: &PreparedForm,
        controls: &BTreeMap<Operation, Arc<PreparedForm>>,
    ) -> Result<()>;
    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>>;
}

pub enum Started {
    Finished(Reply),
    Accepted {
        acknowledgement: Reply,
        action: Option<Arc<dyn RemoteAction>>,
    },
    Subscribed {
        acknowledgement: Reply,
        source: Box<dyn Source>,
    },
}

/// The binding owns the invocation token or returned resource. Each control
/// uses its own form, policy decision and representation.
pub trait RemoteAction: Send + Sync {
    fn query(&self, call: Exchange) -> BoxFuture<'_, Outcome<Status>>;
    fn cancel(&self, call: Exchange) -> BoxFuture<'_, Outcome<Reply>>;
}

pub struct Delivery {
    pub peer: Peer,
    pub occurrence: Occurrence,
    pub respond: Option<Box<dyn Respond>>,
}

/// A one-use return path to this occurrence, including its original peer.
/// Dropping it abandons this reply only.
pub trait Respond: Send {
    fn destination(&self) -> &Peer;
    fn send(self: Box<Self>, grant: Grant, response: Value) -> BoxFuture<'static, Outcome<()>>;
}

/// The binding keeps physical membership separate from each logical receiver.
/// Drop detaches local interest. The driver completes any outstanding teardown.
pub trait Source: Send {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>>;
    fn stop(
        self: Box<Self>,
        control: Option<Exchange>,
        input: Option<Value>,
    ) -> BoxFuture<'static, Outcome<()>>;
}

pub trait ServerBinding: Send + Sync {
    /// A publisher can contribute concrete endpoints to an incomplete model.
    fn describe(&self, model: &ThingModel, identity: &Identity) -> Result<Map<Value>>;
    fn compile(
        &self,
        interface: &Interface,
        path: &PreparedForm,
        base_scheme: Option<&str>,
    ) -> Result<Option<Arc<dyn ServerMethod>>>;
}

pub trait ServerMethod: Send + Sync {
    /// Reserve the route on the actual facility. The ingress remains closed
    /// until all participants are ready. Drop must undo this exact reservation.
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>>;
}

pub trait Mount: Send + Sync {
    /// Enqueue independently for matching subscribers. Return pressure or
    /// rejection here. Completion and application replies use Publication.
    fn publish(&self, publication: Publication) -> Result<()>;
}

pub trait Executor: Send + Sync {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> Result<()>;
}

/// Optional, one per shared facility requiring supervision. SDKs with their
/// own progress model can start it directly. Shutdown includes joining tasks.
pub trait Driver: Send + Sync {
    fn start(self: Arc<Self>, executor: &dyn Executor) -> Result<()>;
    fn revoke(&self, registration: u64);
    fn close(&self);
    fn join(&self) -> BoxFuture<'_, Result<()>>;
}
