//! Public extension points. Bindings supply protocol mappings and retain
//! their native clients, listeners, correlation state and connection pools.
use super::description::{Form, Identity, Interface};
use super::producer::{Ingress, Publication};
use super::runtime::{Exchange, Grant, Peer};
use super::*;

pub use crate::Role;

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

/// Compile invariant work once per operation and Form. Actual addresses,
/// protocol extensions and facility eligibility are inputs to bind.
/// Ok(None) declines a candidate. Errors abort the entire preparation.
pub trait ClientBinding: Send + Sync {
    fn compile(
        self: Arc<Self>,
        interface: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMapping>>>;
}

pub trait ClientMapping: Send + Sync {
    /// No traffic. A compatible mapping may return itself as the method.
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ClientRoute>>;
}

pub enum ClientRoute {
    Start(Arc<dyn ClientMethod>, Option<Domain>),
    Control(Arc<dyn Control>, Domain),
}

pub trait ClientMethod: Send + Sync {
    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>>;
}

/// A native session or explicit profile supplies the relationship. Sharing
/// this object commits the participants to one interpretation of T. Each
/// binding also checks the actual instance before offering a route.
type Relation = dyn Fn(&Instance, &PreparedForm, &PreparedForm) -> bool + Send + Sync;
#[derive(Clone)]
pub struct Domain(Arc<Relation>);

impl Domain {
    pub(crate) fn connects(
        &self,
        other: &Self,
        instance: &Instance,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> bool {
        Arc::ptr_eq(&self.0, &other.0) && (self.0)(instance, start, control)
    }
}

pub struct Correlation<T> {
    domain: Domain,
    marker: std::marker::PhantomData<fn(T) -> T>,
}

/// Only a selected control from the same domain may interpret this value.
/// No protocol identifier is converted to an Engine-wide wire format.
#[derive(Clone)]
pub struct Continuation {
    domain: Domain,
    value: Arc<dyn std::any::Any + Send + Sync>,
}

impl<T: Send + Sync + 'static> Correlation<T> {
    pub fn new(
        relates: impl Fn(&Instance, &PreparedForm, &PreparedForm) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            domain: Domain(Arc::new(relates)),
            marker: std::marker::PhantomData,
        }
    }
    pub fn domain(&self) -> Domain {
        self.domain.clone()
    }
    pub fn capture(&self, value: T) -> Continuation {
        Continuation {
            domain: self.domain(),
            value: Arc::new(value),
        }
    }
    pub fn recover(&self, reference: Continuation) -> Result<Arc<T>> {
        if !Arc::ptr_eq(&reference.domain.0, &self.domain.0) {
            return Err(Failure::Conflict);
        }
        reference.value.downcast().map_err(|_| Failure::Conflict)
    }
}

pub enum Started {
    Finished(Reply),
    /// An ongoing invocation with declared controls must supply its identity.
    /// Missing mandatory wire evidence is a binding error with the original
    /// effect and response branch. It cannot be reported as a finished job.
    Accepted {
        acknowledgement: Reply,
        reference: Option<Continuation>,
    },
    /// A declared termination operation requires a continuation.
    Subscribed {
        acknowledgement: Reply,
        source: Box<dyn Source>,
        reference: Option<Continuation>,
    },
}

pub enum Controlled {
    Status(Status),
    Cancellation(Reply), // response to the request, possibly only an acknowledgement
    Stopped,
}

/// Use the selected control's own representation, policy and real destination.
/// A query and a cancellation can execute concurrently on the same reference.
pub trait Control: Send + Sync {
    fn run(
        &self,
        call: Exchange,
        reference: Continuation,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Controlled>>;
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
}

pub trait ServerBinding: Send + Sync {
    /// A publisher can contribute concrete endpoints to an incomplete model.
    fn describe(&self, model: &ThingModel, identity: &Identity) -> Result<Map<Value>>;
    fn compile(
        &self,
        interface: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ServerMapping>>>;
}

pub trait ServerMapping: Send + Sync {
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ServerRoute>>;
}

#[derive(Clone)]
pub struct ServerRoute {
    pub method: Arc<dyn ServerMethod>,
    /// Publishers in one domain share the service that retains and resolves
    /// the original Job or Interest under its registration and principal.
    pub domain: Option<Domain>,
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

/// Dropping a task handle detaches the observer. The executor continues
/// the task until it has processed close and released native resources.
pub trait Executor: Send + Sync {
    fn spawn(self: Arc<Self>, task: BoxFuture<'static, ()>) -> Result<Box<dyn Task>>;
}

pub trait Task: Send + Sync {
    /// Cancellation leaves completion observable on the same handle.
    fn join(&mut self) -> BoxFuture<'_, Result<()>>;
}

pub struct Capabilities {
    pub client: Option<Arc<dyn ClientBinding>>,
    pub server: Option<Arc<dyn ServerBinding>>,
}

/// Exclusive supervisor of one shared facility. Constructing it starts no work.
/// The deployment owns it before start, including on partial failure.
pub trait Facility: Send + Sync {
    /// Record any task handle in self before awaiting readiness. A cancelled
    /// start leaves enough state for close to finish the rollback.
    fn start(&mut self, executor: Arc<dyn Executor>) -> BoxFuture<'_, Result<Capabilities>>;
    /// Request closure even after a failed start. Background work owns
    /// everything required for eventual cleanup if the observer goes away.
    fn close(&self);
    /// Safe to resume after cancellation or failure. Ok means released.
    fn join(&mut self) -> BoxFuture<'_, Result<()>>;
}
