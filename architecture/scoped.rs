//! Work borrowed for a scope. A caller can supply a freshly prepared
//! interface or one kept in long-lived storage.
use crate::plan::{Plan, Route};
use crate::{
    ActionState, Answers, Coordinate, Error, Failure, FormOp, Operation, Outcome, ReplyKind, Role,
    Termination,
};
use core::task::{Context, Poll};

pub struct ConsumedThing<'a, B: Client> {
    client: &'a B,
    routes: &'a [Route<'a, B::Code>],
    peer: B::Peer,
    progress: crate::Controls,
}

impl<'a, B: Client> ConsumedThing<'a, B> {
    pub fn install(plan: Plan<'a, B::Code>, client: &'a B, peer: B::Peer) -> Result<Self, Failure> {
        let routes = plan.routes;
        plan.qualify(
            Role::Consumer,
            |r| client.supports(&peer, r),
            |a, b| client.connects(&peer, a, b),
        )?;
        Ok(Self {
            client,
            routes,
            peer,
            progress: client.progress(),
        })
    }

    pub fn route(&self, name: Option<&str>, op: Operation) -> Result<&Route<'a, B::Code>, Failure> {
        self.routes
            .iter()
            .find(|r| r.declaration.name == name && r.declaration.op == op)
            .ok_or(Failure::Unsupported)
    }
}

pub struct Buffers<'a> {
    pub input: &'a [u8],
    pub output: &'a mut [u8],
    pub scratch: &'a mut [u8],
}

impl<'a, B: Client> ConsumedThing<'a, B> {
    pub fn progress(&self) -> crate::Controls {
        self.progress
    }

    pub fn begin(
        &'a self,
        name: Option<&str>,
        op: Operation,
        buffers: Buffers<'a>,
    ) -> Outcome<Interaction<'a, B>> {
        if op.is_control() {
            return Err(Error::before(Failure::Unsupported));
        }
        let original = self.route(name, op).map_err(Error::before)?;
        let work = self
            .client
            .start(&self.peer, original, buffers)
            .map_err(|e| e.checked(|id| original.recognizes(*id)))?;
        Ok(Interaction {
            instance: self,
            original,
            work,
            serial: 0,
            outstanding: [None; 2],
            disclosed: 0,
            reply_available: false,
            phase: Phase::Starting,
        })
    }

    /// Consume the checked view inside its loan. The native view can be a
    /// packet independent of the optional storage lent in Buffers.
    pub async fn read<R>(
        &self,
        property: &str,
        buffers: Buffers<'_>,
        take: impl FnOnce(Coordinate, &[u8]) -> Outcome<R>,
    ) -> Outcome<R> {
        let mut work = self.begin(Some(property), Operation::ReadProperty, buffers)?;
        let report = core::future::poll_fn(|cx| work.poll(cx)).await;
        match report.outcome? {
            Update::Reply { response, .. } => take(response, work.output()),
            _ => Err(Error::accepted(Failure::InvalidData)),
        }
    }
}

#[derive(Debug)]
pub enum Update {
    Reply {
        bytes: usize,
        response: Coordinate,
    },
    Accepted {
        bytes: usize,
        response: Coordinate,
    },
    /// Driver attests an independently usable token despite a damaged acknowledgement.
    Recovery {
        failure: Error,
    },
    Subscribed {
        bytes: usize,
        response: Option<Coordinate>,
    },
    Stopped {
        state: Termination,
        response: Option<Coordinate>,
    },
    Query {
        response: Coordinate,
        state: ActionState,
        bytes: usize,
    },
    Notification {
        member: usize, // binding's member index. The representation includes any source.
        bytes: usize,
        reply_available: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    pub op: Operation,
    pub serial: u32,
}

#[derive(Debug)]
pub struct Report {
    pub attempt: Attempt,
    pub outcome: Outcome<Update>,
}

/// Drop detaches. The driver reserves storage for native cleanup independent
/// of all loans. Serial zero identifies the start and later source traffic.
/// Native slot generations must outlive loans if traffic can arrive late.
pub trait Exchange {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Report>;
    /// Stable until the next mutable operation. Expose only validated bytes.
    fn output(&self) -> &[u8];
    fn respond(&mut self, _data: &[u8]) -> Outcome<()> {
        Err(Error::before(Failure::Unsupported))
    }
    /// A subscription driver reports its logical receiver and teardown state.
    fn termination(&self) -> Option<Termination> {
        None
    }
    /// Observe only. Do not submit another stop or return application data.
    fn poll_settle(&mut self, _cx: &mut Context<'_>) -> Poll<Outcome<()>> {
        Poll::Ready(Err(Error::before(Failure::Unsupported)))
    }
}

/// Validate payloads, protection, peer and native identity under the selected
/// agreement. An implementation of finite calls only needs supports and start.
pub trait Client {
    type Code;
    type Peer;
    type Work<'a>: Exchange
    where
        Self: 'a;
    fn supports(&self, peer: &Self::Peer, route: &Route<'_, Self::Code>) -> Result<(), Failure>;
    /// Stable for the installation. Independent commits every applicable family.
    fn progress(&self) -> crate::Controls {
        crate::Controls::Serial
    }
    fn connects(&self, _peer: &Self::Peer, _start: &Self::Code, _control: &Self::Code) -> bool {
        false
    }
    /// A positive submission owes exactly one tagged completion. An error
    /// ends this attempt. Retain its native state separately if necessary.
    fn control(
        &self,
        _work: &mut Self::Work<'_>,
        _attempt: Attempt,
        _route: &Route<'_, Self::Code>,
        _input: &[u8],
    ) -> Outcome<()> {
        Err(Error::before(Failure::Unsupported))
    }
    fn start<'a>(
        &'a self,
        peer: &'a Self::Peer,
        route: &'a Route<'a, Self::Code>,
        buffers: Buffers<'a>,
    ) -> Outcome<Self::Work<'a>>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Starting,
    Active,
    Ended,
}

pub struct Interaction<'a, B: Client + 'a> {
    instance: &'a ConsumedThing<'a, B>,
    original: &'a Route<'a, B::Code>,
    work: B::Work<'a>,
    serial: u32,
    outstanding: [Option<Attempt>; 2],
    disclosed: usize,
    reply_available: bool,
    phase: Phase,
}

impl<B: Client> Interaction<'_, B> {
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Report> {
        // A response opportunity cannot silently disappear on Pending.
        if self.reply_available
            || (self.phase == Phase::Ended && self.outstanding.iter().all(Option::is_none))
        {
            return Poll::Ready(Report {
                attempt: Attempt {
                    op: self.original.declaration.op,
                    serial: 0,
                },
                outcome: Err(Error::before(if self.reply_available {
                    Failure::Conflict
                } else {
                    Failure::Retired
                })),
            });
        }
        self.disclosed = 0;
        let Report { attempt, outcome } = core::task::ready!(self.work.poll(cx));
        let outcome = self.receive(attempt, outcome);
        Poll::Ready(Report { attempt, outcome })
    }

    fn receive(&mut self, attempt: Attempt, outcome: Outcome<Update>) -> Outcome<Update> {
        let start = self.original.declaration;
        let initial = attempt
            == (Attempt {
                op: start.op,
                serial: 0,
            });
        let source = initial && self.phase == Phase::Active && start.op.subscription();
        let route = if initial && self.phase == Phase::Starting {
            // Only a validated continuation can reopen this work.
            self.phase = Phase::Ended;
            self.original
        } else if source {
            self.original
        } else if let Some(slot) = self.outstanding.iter_mut().find(|a| **a == Some(attempt)) {
            *slot = None;
            self.instance
                .route(start.name, attempt.op)
                .map_err(Error::accepted)?
        } else {
            return Err(Error::accepted(Failure::Conflict));
        };
        let check_error = |e: Error| e.checked(|id| route.recognizes(*id));
        let next = outcome.map_err(check_error)?;
        let op = route.declaration.op;
        let invalid = || Error::accepted(Failure::InvalidData);
        let (response, bytes, kind) = match &next {
            Update::Notification {
                reply_available,
                bytes,
                ..
            } if source => {
                if self.termination() != Some(Termination::Receiving)
                    || (*reply_available
                        && !matches!(
                            op,
                            Operation::SubscribeEvent | Operation::SubscribeAllEvents
                        ))
                    || *bytes > self.work.output().len()
                {
                    return Err(invalid());
                }
                self.reply_available = *reply_available;
                self.disclosed = *bytes;
                return Ok(next);
            }
            Update::Stopped { response, state }
                if op.primary().subscription() && (source || op.is_control()) =>
            {
                if response.is_some_and(|id| !route.recognizes(id)) {
                    return Err(invalid());
                }
                if self.termination() != Some(*state) {
                    return Err(response.map_or_else(invalid, |id| id.failed(Failure::InvalidData)));
                }
                if *state != Termination::Receiving {
                    self.phase = Phase::Ended;
                }
                return Ok(next);
            }
            _ if source => return Err(invalid()),
            Update::Reply { bytes, response } => {
                let kind = match op {
                    Operation::QueryAction => ReplyKind::Query(None),
                    Operation::CancelAction => ReplyKind::Control,
                    _ => ReplyKind::Finished,
                };
                (*response, *bytes, kind)
            }
            Update::Query {
                response,
                state,
                bytes,
            } => (*response, *bytes, ReplyKind::Query(Some(*state))),
            Update::Accepted { response, bytes } => (*response, *bytes, ReplyKind::Accepted),
            Update::Recovery { failure } => {
                let error = check_error(*failure);
                let id = error.response.ok_or(error)?;
                if !error.cause.permits_recovery()
                    || !op
                        .controls()
                        .iter()
                        .any(|&c| self.instance.route(start.name, c).is_ok())
                {
                    return Err(error);
                }
                (id, 0, ReplyKind::Accepted)
            }
            Update::Subscribed { response, bytes } => {
                if self.termination() != Some(Termination::Receiving) {
                    return Err(invalid());
                }
                let Some(id) = response else {
                    if !op.subscription() || *bytes != 0 {
                        return Err(invalid());
                    }
                    self.phase = Phase::Active;
                    return Ok(next);
                };
                (*id, *bytes, ReplyKind::Subscribed)
            }
            _ => return Err(invalid()),
        };
        if !route.recognizes(response) {
            return Err(invalid());
        }
        if !kind.allowed(op, route.answers, response.branch) || bytes > self.work.output().len() {
            return Err(response.failed(Failure::InvalidData));
        }
        if matches!(kind, ReplyKind::Accepted | ReplyKind::Subscribed) {
            self.phase = Phase::Active;
        }
        self.disclosed = bytes;
        Ok(next)
    }

    pub fn output(&self) -> &[u8] {
        &self.work.output()[..self.disclosed]
    }

    pub fn control(&mut self, op: Operation, input: &[u8]) -> Outcome<Attempt> {
        let start = self.original.declaration;
        if !start.op.controls().contains(&op) {
            return Err(Error::before(Failure::Unsupported));
        }
        if self.phase != Phase::Active
            || self.reply_available
            || (start.op.subscription() && self.termination() != Some(Termination::Receiving))
            || self
                .outstanding
                .iter()
                .flatten()
                .any(|a| a.op == op || self.instance.progress() == crate::Controls::Serial)
        {
            return Err(Error::before(Failure::Conflict));
        }
        let slot = self
            .outstanding
            .iter_mut()
            .find(|s| s.is_none())
            .ok_or(Error::before(Failure::Capacity))?;
        let control = self.instance.route(start.name, op).map_err(Error::before)?;
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or(Error::before(Failure::Capacity))?;
        let attempt = Attempt {
            op,
            serial: self.serial,
        };
        self.disclosed = 0;
        self.instance
            .client
            .control(&mut self.work, attempt, control, input)
            .map_err(|e| e.checked(|id| control.recognizes(*id)))?;
        *slot = Some(attempt);
        Ok(attempt)
    }

    pub fn discard_reply(&mut self) {
        self.reply_available = false;
    }

    pub fn respond(&mut self, data: &[u8]) -> Outcome<()> {
        if !core::mem::take(&mut self.reply_available) {
            return Err(Error::before(Failure::Unsupported));
        }
        self.disclosed = 0;
        self.work.respond(data).map_err(|e| e.checked(|_| false))
    }

    pub fn termination(&self) -> Option<Termination> {
        self.work.termination()
    }

    pub fn poll_settle(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<Termination>> {
        if self.reply_available || self.outstanding.iter().any(Option::is_some) {
            return Poll::Ready(Err(Error::before(Failure::Conflict)));
        }
        if matches!(
            self.termination(),
            Some(Termination::Pending | Termination::Uncertain)
        ) {
            self.disclosed = 0;
            core::task::ready!(self.work.poll_settle(cx)).map_err(|e| e.checked(|_| false))?;
        }
        let state = self
            .termination()
            .ok_or(Error::before(Failure::Unsupported))?;
        if matches!(state, Termination::Confirmed | Termination::Detached) {
            self.phase = Phase::Ended;
        }
        Poll::Ready(Ok(state))
    }
}

/// The firmware loop drives the server. A received frame identifies a
/// provisioned route and carries the original, single-use return path.
pub struct Inbound<P, R, T> {
    pub peer: P,
    pub continuation: Option<T>, // resolved by the selected mapping for controls
    pub route: usize,
    pub len: usize,
    pub reply: R,
}

pub type InboundPoll<P, R, T> = Poll<Result<Inbound<P, R, T>, Failure>>;

/// Transfer a newly issued job or membership to the native service before
/// disclosing its identifier. Its lifetime is independent of a pending slot.
pub struct Completion<T> {
    /// The status envelope is separate from any final Action output.
    pub status: Option<ActionState>,
    pub response: Coordinate,
    pub bytes: usize,
    pub issued: Option<T>,
}

/// The server validates the canonical source and maps it to memberships.
/// A response ticket is scoped to this emission, including across slot reuse.
pub struct Emission<'a, E> {
    pub member: &'a str,
    pub event: bool,
    pub resource: &'a [u8],
    pub value: &'a [u8],
    pub responses: Option<E>,
}

pub struct DataResponse<E, P> {
    pub emission: E,
    pub peer: P,
    pub bytes: Outcome<usize>,
}

pub trait Server<'plan> {
    type Code;
    type Peer;
    type Reply;
    type Continuation;
    type Ticket;
    /// Advance protocol work even when no new request can be accepted.
    /// A separately driven implementation can register its waker here.
    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Failure>>;
    fn supports(&self, route: &Route<'_, Self::Code>) -> Result<(), Failure>;
    /// Same universal correlation promise as Client::connects.
    fn connects(&self, _start: &Self::Code, _control: &Self::Code) -> bool {
        false
    }
    /// Own all route reservations or roll back on failure. Drop withdraws.
    fn mount(&mut self, routes: &'plan [Route<'plan, Self::Code>]) -> Result<(), Failure>;

    /// Authenticate as required, enforce protocol access, resolve the original
    /// continuation and validate input. Behavior gets the current peer for
    /// business decisions, including on controls.
    fn poll_request(
        &mut self,
        cx: &mut Context<'_>,
        storage: &mut [u8],
    ) -> InboundPoll<Self::Peer, Self::Reply, Self::Continuation>;
    fn reply(
        &mut self,
        original: Self::Reply,
        code: &Self::Code,
        completion: Completion<Self::Continuation>,
        value: &[u8],
    ) -> Outcome<()>;
    /// Validate the source, data and required response support for the
    /// whole publication before any enqueue. Native fan-out can still fail.
    fn validate(
        &self,
        _routes: &[Route<'_, Self::Code>],
        _emission: &Emission<'_, Self::Ticket>,
    ) -> Result<(), Failure> {
        Err(Failure::Unsupported)
    }
    fn publish(
        &mut self,
        _code: &Self::Code,
        _emission: &Emission<'_, Self::Ticket>,
    ) -> Outcome<()> {
        Err(Error::before(Failure::Unsupported))
    }
    /// Verify original registration, actual respondent, expiry and schema.
    fn poll_response(
        &mut self,
        _cx: &mut Context<'_>,
        _storage: &mut [u8],
    ) -> Poll<DataResponse<Self::Ticket, Self::Peer>> {
        Poll::Pending
    }
}

pub trait Behavior<C, P, T> {
    type Work;
    /// Commit to Code's application contract (including units and sources)
    /// and the answer set. Pending handlers must progress without another
    /// request entering this same bounded set of slots.
    fn answers(&self, route: &Route<'_, C>) -> Option<Answers>;
    fn begin(
        &mut self,
        peer: P,
        continuation: Option<T>,
        path: FormOp<'_>,
        input: &[u8],
    ) -> Result<Self::Work, Failure>;
    fn poll(
        &mut self,
        work: &mut Self::Work,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<Result<Completion<T>, Failure>>;
}

pub enum IngressError {
    Rejected(Failure),
    Handler(Failure),
    InvalidReply { selected: Option<Coordinate> },
    Delivery { selected: Coordinate, error: Error },
}

// Slots belong to exactly one exposure. On withdrawal Rust drops work
// and original reply paths before releasing the server and its reservations.
struct Pending<W, R> {
    route: usize,
    work: W,
    reply: R,
}

pub struct ExposedThing<
    'a,
    S: Server<'a>,
    A: Behavior<S::Code, S::Peer, S::Continuation>,
    const N: usize,
> {
    pending: [Option<Pending<A::Work, S::Reply>>; N],
    routes: &'a [Route<'a, S::Code>],
    server: S,
    application: A,
    cursor: usize,
}

impl<'a, S: Server<'a>, A: Behavior<S::Code, S::Peer, S::Continuation>, const N: usize>
    ExposedThing<'a, S, A, N>
{
    pub fn install(
        plan: Plan<'a, S::Code>,
        mut server: S,
        application: A,
    ) -> Result<Self, Failure> {
        if N == 0 {
            return Err(Failure::Capacity);
        }
        let routes = plan.routes;
        plan.qualify(
            Role::Producer,
            |r| {
                server.supports(r)?;
                if application.answers(r) != Some(r.answers) {
                    return Err(Failure::Unsupported);
                }
                Ok(())
            },
            |a, b| server.connects(a, b),
        )?;
        server.mount(routes)?;
        Ok(Self {
            pending: core::array::from_fn(|_| None),
            routes,
            server,
            application,
            cursor: 0,
        })
    }

    pub fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Failure>> {
        self.server.drive(cx)
    }

    pub fn accept(
        &mut self,
        cx: &mut Context<'_>,
        input: &mut [u8],
    ) -> Poll<Result<(), IngressError>> {
        let slot = self
            .pending
            .iter_mut()
            .find(|s| s.is_none())
            .ok_or(IngressError::Rejected(Failure::Capacity))?;
        let request = core::task::ready!(self.server.poll_request(cx, input))
            .map_err(IngressError::Rejected)?;
        let operation = self
            .routes
            .get(request.route)
            .ok_or(IngressError::Rejected(Failure::InvalidData))?
            .declaration;
        if operation.op.is_control() != request.continuation.is_some() {
            return Poll::Ready(Err(IngressError::Rejected(Failure::InvalidData)));
        }
        let body = input
            .get(..request.len)
            .ok_or(IngressError::Rejected(Failure::InvalidData))?;
        let work = self
            .application
            .begin(request.peer, request.continuation, operation, body)
            .map_err(IngressError::Handler)?;
        *slot = Some(Pending {
            route: request.route,
            work,
            reply: request.reply,
        });
        Poll::Ready(Ok(()))
    }

    /// Poll outstanding handlers without borrowing the shared receive buffer.
    pub fn advance(
        &mut self,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<Result<(), IngressError>> {
        for offset in 0..N {
            let index = (self.cursor + offset) % N;
            let slot = &mut self.pending[index];
            let Some(request) = slot else { continue };
            if let Poll::Ready(result) = self.application.poll(&mut request.work, cx, output) {
                let done = slot.take().unwrap();
                self.cursor = (index + 1) % N;
                let completion = result.map_err(IngressError::Handler)?;
                let Completion {
                    status,
                    response: selected,
                    bytes: len,
                    ref issued,
                } = completion;
                let route = &self.routes[done.route];
                let op = route.declaration.op;
                let kind = if op == Operation::QueryAction {
                    ReplyKind::Query(status)
                } else if op.is_control() {
                    ReplyKind::Control
                } else if issued.is_none() {
                    ReplyKind::Finished
                } else if op.subscription() {
                    ReplyKind::Subscribed
                } else {
                    ReplyKind::Accepted
                };
                if !route.recognizes(selected)
                    || len > output.len()
                    || !kind.allowed(op, route.answers, selected.branch)
                    || (op.is_control() && issued.is_some())
                    || (status.is_some() && op != Operation::QueryAction)
                {
                    return Poll::Ready(Err(IngressError::InvalidReply {
                        selected: route.recognizes(selected).then_some(selected),
                    }));
                }
                return Poll::Ready(
                    self.server
                        .reply(
                            done.reply,
                            &self.routes[done.route].code,
                            completion,
                            &output[..len],
                        )
                        .map_err(|error| IngressError::Delivery {
                            selected,
                            error: error.checked(|id| *id == selected),
                        }),
                );
            }
        }
        Poll::Pending
    }

    /// The server maps the application's bytes separately for each route.
    pub fn publish(
        &mut self,
        emission: &Emission<'_, S::Ticket>,
        mut report: impl FnMut(FormOp<'_>, Outcome<()>),
    ) -> Result<(), Failure> {
        if !emission.event && emission.responses.is_some() {
            return Err(Failure::InvalidData);
        }
        self.server.validate(self.routes, emission)?;
        let mut found = false;
        for route in self.routes {
            if route.declaration.delivers(emission.member, emission.event) {
                found = true;
                report(
                    route.declaration,
                    self.server
                        .publish(&route.code, emission)
                        .map_err(|e| e.checked(|_| false)),
                );
            }
        }
        if found {
            Ok(())
        } else {
            Err(Failure::Unsupported)
        }
    }

    pub fn poll_response(
        &mut self,
        cx: &mut Context<'_>,
        storage: &mut [u8],
    ) -> Poll<DataResponse<S::Ticket, S::Peer>> {
        let mut response = core::task::ready!(self.server.poll_response(cx, storage));
        response.bytes = response.bytes.map_err(|e| e.checked(|_| false));
        if response.bytes.is_ok_and(|n| n > storage.len()) {
            response.bytes = Err(Error::accepted(Failure::InvalidData));
        }
        Poll::Ready(response)
    }
}
