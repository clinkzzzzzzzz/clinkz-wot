//! Extension surface for runtime-selected bindings. A direct adapter can
//! use its existing SDK and implement just qualify and start for a finite call.
use super::description::Form;
use super::producer::{Ingress, Publication};

use super::*;

pub use crate::Role;

/// Capability descriptions stay fixed in a built role. The codec may have
/// runtime failures, but must not silently change the supported media types.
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

/// One operation on one Form. Only preparation can construct the association.
/// A binding can ignore the offered codecs if it meets the same data contract.
pub struct PreparedForm {
    pub(super) key: Key,
    pub(super) td: ThingDescription,
    pub(super) slot: usize,
    pub(super) request: Representation,
    pub(super) primary: Representation,
    pub(super) additional: Vec<Representation>,
}

impl PreparedForm {
    pub fn key(&self) -> &Key {
        &self.key
    }
    pub fn form(&self) -> Form<'_> {
        self.td.form(self.slot)
    }
    pub fn description(&self) -> &ThingDescription {
        &self.td
    }
    pub fn request(&self) -> &Representation {
        &self.request
    }
    pub fn primary(&self) -> &Representation {
        &self.primary
    }
    pub fn additional(&self) -> &[Representation] {
        &self.additional
    }
    pub(super) fn accepts_continuation(&self, continues: bool) -> bool {
        if self.key.op.subscription() {
            return continues;
        }
        !continues
            || (self.key.op == Operation::InvokeAction
                && !matches!(
                    self.form().affordance().map(|a| &a.kind),
                    Some(description::AffordanceKind::Action {
                        synchronous: Some(true),
                        ..
                    })
                ))
    }
    pub(super) fn declaration(&self) -> crate::FormOp<'_> {
        self.form().declaration(self.key.op)
    }
    pub fn has_codecs(&self, request_body: bool, response_body: bool) -> bool {
        (!request_body || self.request.codec.is_some())
            && (!response_body || self.primary.codec.is_some())
            && self.additional.iter().all(|r| r.codec.is_some())
    }
}

/// Ordered proposal for one start and one path per declared control.
/// A method commits to the entire tuple, including cross-protocol correlation.
pub struct Family<'a> {
    pub start: &'a PreparedForm,
    pub controls: &'a [Arc<PreparedForm>],
    pub fixed: &'a Fixed,
}

pub trait ClientBinding: Send + Sync {
    /// No traffic. Qualify representation, profile, security conjunction,
    /// credential and destination confinement together, including controls.
    /// None declines this tuple. Errors abort selection. Compile privately.
    fn qualify(self: Arc<Self>, family: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>>;

    /// Opt in only if positive AND negative answers are stable for this
    /// configuration and every selected method can be shared across attachments.
    /// Runtime credential, destination and session checks still apply.
    fn reusable(&self) -> bool {
        false
    }
}

pub trait ClientMethod: Send + Sync {
    /// Admit the local step at handoff. Protect the actual destination and
    /// any redirects, apply credentials privately, validate native envelopes
    /// and retain dispatch and response evidence through failure.
    fn start<'a>(&'a self, call: Exchange, request: &'a Request)
    -> BoxFuture<'a, Outcome<Started>>;
    fn open(&self, _call: Exchange) -> BoxFuture<'_, Outcome<super::data::Stream>> {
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
/// own selected Form, protocol checks and deadline. Apply the same dispatch,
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

/// A one-use return path to this occurrence. Retain and protect the original
/// destination privately, including any native expiry after detachment.
pub trait Respond: Send {
    fn send(self: Box<Self>, response: Value) -> BoxFuture<'static, Outcome<()>>;
}

/// A cancelled next must leave a recoverable item or signal a delivery gap.
/// After logical detachment do not yield any further occurrences.
/// Own one receiver. Drop detaches it and transfers pending physical cleanup
/// to the binding. A stop attempt must leave its progress in the receiver,
/// including when the returned future is abandoned. Never silently replay it.
pub trait Source: Send {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>>;
    fn termination(&self) -> Termination;
    /// Optional observation of a previously initiated cleanup. Never issue
    /// another stop or release application data through this path.
    fn settle(&mut self) -> BoxFuture<'_, Outcome<()>> {
        Box::pin(async { Err(Error::before(Failure::Unsupported)) })
    }
    fn stop(
        &mut self,
        call: Exchange,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Option<Reply>>>;
}

pub trait ServerBinding: Send + Sync {
    /// Commit to all advertised security alternatives and the full address
    /// domain of this Form. No reservation until mount.
    fn qualify(self: Arc<Self>, path: &PreparedForm) -> Result<Option<Arc<dyn ServerMethod>>>;
    /// Same stability pledge as ClientBinding, including resolver relationships.
    fn reusable(&self) -> bool {
        false
    }
}

/// Only cooperating publishers need a common resolver. Both routes must
/// use this same service to retain and recover the original job or interest.
pub trait Resolver: Send + Sync {
    fn connects(&self, start: &PreparedForm, control: &PreparedForm) -> bool;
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
    /// Drop releases this reservation. Enqueue results are local to this Form.
    /// Check Publication::admit for each actual delivery and enforce recipient
    /// access at the facility that owns the audience.
    fn publish(&self, _publication: Publication) -> Outcome<()> {
        Err(Error::before(Failure::Unsupported))
    }
}
