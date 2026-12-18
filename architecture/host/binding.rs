//! Extension surface for runtime-selected bindings. A direct adapter can
//! use its existing SDK and implement just bind and start for a finite call.
use super::description::{Form, Interface};
use super::producer::{Ingress, Publication};
use super::runtime::{Exchange, Grant, Peer};
use super::*;

pub use crate::Role;

pub trait Codec: Send + Sync {
    fn supports(&self, media_type: &str, coding: Option<&str>) -> bool;
    fn encode(&self, value: &Value, media_type: &str, coding: Option<&str>) -> Result<Vec<u8>>;
    fn decode(&self, bytes: &[u8], media_type: &str, coding: Option<&str>) -> Result<Value>;
}

pub struct Representation {
    pub media_type: Name,
    pub coding: Option<Name>,
    pub codec: Option<Arc<dyn Codec>>,
}

impl Representation {
    pub fn encode(&self, value: &Value) -> Result<Vec<u8>> {
        self.codec.as_ref().ok_or(Failure::Unsupported)?.encode(
            value,
            &self.media_type,
            self.coding.as_deref(),
        )
    }
    pub fn decode(&self, body: &[u8]) -> Result<Value> {
        self.codec.as_ref().ok_or(Failure::Unsupported)?.decode(
            body,
            &self.media_type,
            self.coding.as_deref(),
        )
    }
}

/// Every successful mapping must handle all applicable payloads, including
/// additional responses. Bodyless paths and native codecs need no registry hit.
pub struct PreparedForm {
    pub key: Key,
    pub form: Arc<Form>,
    pub security: Vec<Name>,
    pub request: Representation,
    pub primary: Representation,
    pub additional: Vec<Representation>,
}

impl PreparedForm {
    /// Conservative qualification for adapters using the structured codecs.
    pub fn has_codecs(&self, request_body: bool, response_body: bool) -> bool {
        (!request_body || self.request.codec.is_some())
            && (!response_body || self.primary.codec.is_some())
            && self.additional.iter().all(|r| r.codec.is_some())
    }
}

/// Optional compilation of invariant terms. The resulting binding can capture
/// expensive work once per operation/Form. Direct installation reuses the adapter.
pub type Compiler<B> = dyn Fn(&Interface, &PreparedForm) -> Result<Option<Arc<B>>> + Send + Sync;

/// Qualify actual operands, protocol terms, representation and authentication.
/// No traffic. None declines a candidate. Err aborts attachment.
pub trait ClientBinding: Send + Sync {
    fn bind(
        self: Arc<Self>,
        target: &TargetConfig,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMethod>>>;
}

pub trait ClientMethod: Send + Sync {
    /// An affirmative answer commits the method to providing this control
    /// on every applicable continuation. The adapter can delegate to another
    /// protocol under an explicit profile. Independent Forms alone prove nothing.
    fn supports_control(
        &self,
        target: &TargetConfig,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Authorize the actual destination before handoff, check disclosure
    /// before returning data and preserve dispatch and response evidence.
    /// Validate the selected branch, operation output and any profile envelope.
    /// Native representations owe the same checks as PreparedForm::reply.
    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>>;

    /// Optional design sketch. A mapping may also supply a bounded read.
    fn open(&self, call: Exchange) -> BoxFuture<'_, Outcome<super::data::Stream>> {
        Box::pin(async { Err(Error::before(Failure::Unsupported)) })
    }
}

pub enum Started {
    Finished(Reply),
    Accepted {
        acknowledgement: Reply,
        /// Required for declared controls. Missing required wire correlation
        /// is an error with the original response evidence.
        control: Option<Box<dyn ActionControl>>,
    },
    Subscribed {
        acknowledgement: Option<Reply>,
        source: Box<dyn Source>,
    },
}

/// Native invocation identity stays in this object. Each call supplies its
/// own selected Form, authorization and deadline. Apply the same dispatch,
/// response validation and disclosure rules as ClientMethod::start.
pub trait ActionControl: Send + Sync {
    fn query(&self, call: Exchange) -> BoxFuture<'_, Outcome<QueryResult>>;
    fn cancel(&self, call: Exchange) -> BoxFuture<'_, Outcome<Reply>>;
}

pub struct Delivery {
    pub peer: Peer,
    pub occurrence: Occurrence,
    pub respond: Option<Box<dyn Respond>>,
}

/// A one-use return path to this occurrence, including its original peer.
pub trait Respond: Send {
    fn destination(&self) -> &Peer;
    fn send(self: Box<Self>, grant: Grant, response: Value) -> BoxFuture<'static, Outcome<()>>;
}

/// Own one receiver. Drop detaches it and transfers pending physical cleanup
/// to the binding. A stop attempt must leave its progress in the receiver,
/// including when the returned future is abandoned. Never silently replay it.
pub trait Source: Send {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>>;
    fn termination(&self) -> Termination;
    fn stop(
        &mut self,
        call: Exchange,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Option<Reply>>>;
}

pub trait ServerBinding: Send + Sync {
    fn bind(
        self: Arc<Self>,
        target: &TargetConfig,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ServerMethod>>>;
}

/// Only cooperating publishers need a common resolver. Both routes must
/// use this same service to retain and recover the original job or interest.
pub trait Resolver: Send + Sync {
    fn connects(&self, target: &TargetConfig, start: &PreparedForm, control: &PreparedForm)
    -> bool;
}

pub trait ServerMethod: Send + Sync {
    /// True for routes which can create continuing work, even if no control
    /// is advertised. Terminal-only invocations have no live job to control.
    fn continues(&self) -> bool {
        false
    }
    fn resolver(&self) -> Option<Arc<dyn Resolver>> {
        None
    }

    /// Reserve the exact route. Cancellation rolls back provisional resources.
    /// Ingress stays closed until all mounts have succeeded.
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>>;
}

pub trait Mount: Send + Sync {
    /// Drop releases the reservation. Enqueue results are local to this Form.
    fn publish(&self, publication: Publication) -> Outcome<()> {
        Err(Error::before(Failure::Unsupported))
    }
}
