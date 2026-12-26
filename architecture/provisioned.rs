//! A statically composed deployment. Provisioning projects the same admitted
//! operations into flash or caller storage. No TD parser or heap on this path.
use crate::{
    ActionState, Answers, Branch, Coordinate, Error, Failure, FormOp, Operation, Outcome, Role,
    Termination, linked,
};
use core::task::{Context, Poll};

/// A trusted projection of one admitted description. The generator emits
/// both slices together. Runtime checks cannot authenticate a supplied image.
pub struct Image<'a, C> {
    pub role: Role,
    pub declarations: &'a [FormOp<'a>],
    pub routes: &'a [Route<'a, C>],
}

pub struct Route<'a, C> {
    pub declaration: FormOp<'a>,
    pub answers: Answers,
    pub code: C,
}

impl<C> Image<'_, C> {
    pub fn qualify(
        &self,
        role: Role,
        supports: impl Fn(&Route<'_, C>) -> bool,
        connects: impl Fn(&C, &C) -> bool,
    ) -> Result<(), Failure> {
        if role != self.role {
            return Err(Failure::Unsupported);
        }
        let declared = self.declarations.iter().copied();
        let routes = self.routes;
        for operation in declared.clone() {
            if (operation.op.target() == crate::Target::Thing) != operation.name.is_none() {
                return Err(Failure::InvalidDescription);
            }
            if !routes
                .iter()
                .any(|r| r.declaration.covers(&operation, role))
            {
                return Err(Failure::Unsupported);
            }
        }
        for (i, route) in routes.iter().enumerate() {
            let op = route.declaration.op;
            if !route.answers.possible(op)
                || !declared.clone().any(|op| op == route.declaration)
                || !supports(route)
            {
                return Err(Failure::Unsupported);
            }
            // Provision exactly one selected Consumer route per operation.
            if routes[..i]
                .iter()
                .any(|r| r.declaration.covers(&route.declaration, role))
            {
                return Err(Failure::Conflict);
            }
        }
        if !linked(
            routes.iter(),
            |r| r.declaration,
            |r| r.answers.continues(),
            |a, b| connects(&a.code, &b.code),
        ) {
            return Err(Failure::Unsupported);
        }
        Ok(())
    }
}

pub struct Instance<'a, B: Client> {
    client: &'a B,
    routes: &'a [Route<'a, B::Code>],
    peer: B::Peer,
}

impl<'a, B: Client> Instance<'a, B> {
    pub fn provision(
        image: Image<'a, B::Code>,
        client: &'a B,
        peer: B::Peer,
    ) -> Result<Self, Failure> {
        let routes = image.routes;
        image.qualify(
            Role::Consumer,
            |r| client.supports(&peer, r),
            |a, b| client.connects(&peer, a, b),
        )?;
        Ok(Self {
            client,
            routes,
            peer,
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

pub enum Update {
    Reply {
        bytes: usize,
        response: Coordinate,
    },
    Stopped {
        state: Termination,
        response: Option<Coordinate>,
    },
    Action {
        response: Coordinate,
        state: ActionState,
        bytes: usize,
    },
    Notification {
        member: usize, // image member index
        // The target representation includes the source when needed.
        bytes: usize,
        reply_available: bool,
    },
}

/// Scoped to this work. Serial zero is the start and its notifications.
/// The driver must also distinguish different work using the same native slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    pub op: Operation,
    pub serial: u32,
}
pub struct Report {
    pub attempt: Attempt,
    pub outcome: Outcome<Update>,
}

/// A concrete exchange borrows the buffers and owns its token or slot.
/// Drop detaches the caller. Any unfinished deregistration must fit in the
/// driver's own reserved storage and cannot retain the borrowed buffers.
pub trait Exchange {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Report>;
    /// Keep these bytes stable until the next mutable call.
    fn output(&self) -> &[u8];
    fn respond(&mut self, data: &[u8]) -> Outcome<()>;
}

/// The target adapter executes the generated schema and security checks
/// before dispatch and before exposing output. The driver owns progress.
pub trait Client {
    type Code;
    type Peer;
    type Work<'a>: Exchange
    where
        Self: 'a;

    fn supports(&self, peer: &Self::Peer, route: &Route<'_, Self::Code>) -> bool;
    /// Compatible with every token of this start and its other controls.
    fn connects(&self, peer: &Self::Peer, start: &Self::Code, control: &Self::Code) -> bool;

    /// A statically composed adapter can route a control to another binding
    /// using the original work's typed continuation and its selected code.
    /// A successful submission owes one report, including on later failure.
    /// A synchronous error ends that attempt. Keep its native state separate.
    fn control(
        &self,
        work: &mut Self::Work<'_>,
        attempt: Attempt,
        code: &Self::Code,
        input: &[u8],
    ) -> Outcome<()>;
    fn start<'a>(
        &'a self,
        peer: &'a Self::Peer,
        code: &'a Self::Code,
        buffers: Buffers<'a>,
    ) -> Outcome<Self::Work<'a>>;
}

pub struct Interaction<'a, B: Client + 'a> {
    instance: &'a Instance<'a, B>,
    original: &'a Route<'a, B::Code>,
    work: B::Work<'a>,
    serial: u32,
    outstanding: Option<Attempt>,
    disclosed: usize,
    reply_available: bool,
}

impl<'a, B: Client> Interaction<'a, B> {
    pub fn begin(
        instance: &'a Instance<'a, B>,
        name: Option<&str>,
        op: Operation,
        buffers: Buffers<'a>,
    ) -> Outcome<Self> {
        if op.is_control() {
            return Err(Error::before(Failure::Unsupported));
        }
        let original = instance.route(name, op).map_err(Error::before)?;
        let work = instance
            .client
            .start(&instance.peer, &original.code, buffers)?;
        Ok(Self {
            instance,
            original,
            work,
            serial: 0,
            outstanding: None,
            disclosed: 0,
            reply_available: false,
        })
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Report> {
        self.reply_available = false;
        self.disclosed = 0;
        let Report { attempt, outcome } = core::task::ready!(self.work.poll(cx));
        let outcome = self.receive(attempt, outcome);
        Poll::Ready(Report { attempt, outcome })
    }

    fn receive(&mut self, attempt: Attempt, outcome: Outcome<Update>) -> Outcome<Update> {
        let start = self.original.declaration;
        let path = if attempt
            == (Attempt {
                op: start.op,
                serial: 0,
            }) {
            start
        } else if self.outstanding == Some(attempt) {
            self.outstanding = None;
            self.instance
                .route(start.name, attempt.op)
                .map_err(Error::accepted)?
                .declaration
        } else {
            // Keep the actual tag. A stale completion can never settle another attempt.
            return Err(Error::accepted(Failure::Conflict));
        };
        let invalid = || Error::accepted(Failure::InvalidData);
        let next = outcome.map_err(|e| {
            if e.response.is_some_and(|r| r.form != path.form) {
                Error {
                    cause: Failure::InvalidData,
                    response: None,
                    ..e
                }
            } else {
                e
            }
        })?;
        let (response, len) = match &next {
            Update::Notification {
                reply_available,
                bytes,
                ..
            } if path.op.subscription() => {
                if *reply_available
                    && !matches!(
                        path.op,
                        Operation::SubscribeEvent | Operation::SubscribeAllEvents
                    )
                {
                    return Err(invalid());
                }
                (None, *bytes)
            }
            Update::Reply { response, bytes } => (Some(*response), *bytes),
            Update::Action {
                response, bytes, ..
            } if matches!(
                path.op,
                Operation::InvokeAction | Operation::QueryAction | Operation::CancelAction
            ) =>
            {
                (Some(*response), *bytes)
            }
            Update::Stopped { response, .. } if path.op.primary().subscription() => (*response, 0),
            _ => return Err(invalid()),
        };
        if response.is_some_and(|r| r.form != path.form) || len > self.work.output().len() {
            return Err(invalid());
        }
        self.disclosed = len;
        self.reply_available = matches!(
            next,
            Update::Notification {
                reply_available: true,
                ..
            }
        );
        Ok(next)
    }

    pub fn output(&self) -> &[u8] {
        &self.work.output()[..self.disclosed]
    }

    /// Serialize controls within one interaction. Start traffic may interleave.
    pub fn control(&mut self, op: Operation, input: &[u8]) -> Outcome<Attempt> {
        if !self.original.declaration.op.controls().contains(&op) {
            return Err(Error::before(Failure::Unsupported));
        }
        if self.outstanding.is_some() {
            return Err(Error::before(Failure::Conflict));
        }
        let control = self
            .instance
            .route(self.original.declaration.name, op)
            .map_err(Error::before)?;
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
            .control(&mut self.work, attempt, &control.code, input)?;
        self.outstanding = Some(attempt);
        Ok(attempt)
    }

    pub fn respond(&mut self, data: &[u8]) -> Outcome<()> {
        if !core::mem::take(&mut self.reply_available) {
            return Err(Error::before(Failure::Unsupported));
        }
        self.disclosed = 0;
        self.work.respond(data)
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

pub trait Server {
    type Code;
    type Peer;
    type Reply;
    type Continuation;
    type Ticket;
    /// Advance protocol work even when no new request can be accepted.
    /// A separately driven implementation can register its waker here.
    fn drive(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Failure>>;
    fn supports(&self, route: &Route<'_, Self::Code>) -> bool;
    /// Same universal correlation promise as Client::connects.
    fn connects(&self, start: &Self::Code, control: &Self::Code) -> bool;
    /// Own all route reservations or roll back on failure. Drop withdraws.
    fn mount(&mut self, routes: &[Route<'_, Self::Code>]) -> Result<(), Failure>;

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
        response: Coordinate,
        issued: Option<Self::Continuation>,
        value: &[u8],
    ) -> Outcome<()>;
    fn publish(&mut self, code: &Self::Code, emission: &Emission<'_, Self::Ticket>) -> Outcome<()>;
    /// Verify original registration, actual respondent, expiry and schema.
    fn poll_response(
        &mut self,
        cx: &mut Context<'_>,
        storage: &mut [u8],
    ) -> Poll<DataResponse<Self::Ticket, Self::Peer>>;
}

pub trait Behavior<P, T> {
    type Work;
    fn answers(&self, operation: FormOp<'_>) -> Option<Answers>;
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
    InvalidReply { selected: Coordinate },
    Delivery { selected: Coordinate, error: Error },
}

// Slots belong to exactly one exposure. On withdrawal Rust drops work
// and original reply paths before releasing the server and its reservations.
struct Pending<W, R> {
    route: usize,
    work: W,
    reply: R,
}

pub struct Exposure<'a, S: Server, A: Behavior<S::Peer, S::Continuation>, const N: usize> {
    pending: [Option<Pending<A::Work, S::Reply>>; N],
    routes: &'a [Route<'a, S::Code>],
    server: S,
    application: A,
    cursor: usize,
}

impl<'a, S: Server, A: Behavior<S::Peer, S::Continuation>, const N: usize> Exposure<'a, S, A, N> {
    pub fn provision(
        image: Image<'a, S::Code>,
        mut server: S,
        application: A,
    ) -> Result<Self, Failure> {
        if N == 0 {
            return Err(Failure::Capacity);
        }
        let routes = image.routes;
        image.qualify(
            Role::Producer,
            |r| server.supports(r) && application.answers(r.declaration) == Some(r.answers),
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
                let Completion {
                    response: selected,
                    bytes: len,
                    issued,
                } = result.map_err(IngressError::Handler)?;
                let route = &self.routes[done.route];
                let negative = matches!(selected.branch, Branch::Additional { success: false, .. });
                if selected.form != route.declaration.form
                    || len > output.len()
                    || (issued.is_some() && (negative || !route.answers.continues()))
                    || (!negative && route.answers == Answers::Continue && issued.is_none())
                {
                    return Poll::Ready(Err(IngressError::InvalidReply { selected }));
                }
                return Poll::Ready(
                    self.server
                        .reply(
                            done.reply,
                            &self.routes[done.route].code,
                            selected,
                            issued,
                            &output[..len],
                        )
                        .map_err(|error| IngressError::Delivery { selected, error }),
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
        let mut found = false;
        for route in self.routes {
            if route.declaration.delivers(emission.member, emission.event) {
                found = true;
                report(
                    route.declaration,
                    self.server.publish(&route.code, emission),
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
        if response.bytes.is_ok_and(|n| n > storage.len()) {
            response.bytes = Err(Error::accepted(Failure::InvalidData));
        }
        Poll::Ready(response)
    }
}
