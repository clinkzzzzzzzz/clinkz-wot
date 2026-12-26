//! A statically composed deployment. Provisioning projects the same admitted
//! operations into flash or caller storage. No TD parser or heap on this path.
use crate::{
    ActionState, Coordinate, Error, Failure, FormOp, Operation, Outcome, Role, Termination, linked,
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
    pub continues: bool,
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
            if (op.subscription() && !route.continues)
                || (route.continues && !op.subscription() && op != Operation::InvokeAction)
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
            |r| r.continues,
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

    fn route(&self, name: Option<&str>, op: Operation) -> Result<&Route<'a, B::Code>, Failure> {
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
        bytes: usize,
        reply_available: bool,
    },
}

/// A concrete exchange borrows the buffers and owns its token or slot.
/// Drop detaches the caller. Any unfinished deregistration must fit in the
/// driver's own reserved storage and cannot retain the borrowed buffers.
pub trait Exchange {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<Update>>;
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
    fn connects(&self, peer: &Self::Peer, start: &Self::Code, control: &Self::Code) -> bool;

    /// A statically composed adapter can route a control to another binding
    /// using the original work's typed continuation and its selected code.
    fn control(&self, work: &mut Self::Work<'_>, code: &Self::Code, input: &[u8]) -> Outcome<()>;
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
            reply_available: false,
        })
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<Update>> {
        // One borrowed occurrence at a time. A new poll abandons any unused
        // reply. Work retains the original native token and checks expiry.
        self.reply_available = false;
        let next = core::task::ready!(self.work.poll(cx))?;
        if let Update::Notification {
            reply_available, ..
        } = &next
        {
            let op = self.original.declaration.op;
            if !op.subscription()
                || (*reply_available
                    && !matches!(
                        op,
                        Operation::SubscribeEvent | Operation::SubscribeAllEvents
                    ))
            {
                return Poll::Ready(Err(Error::accepted(Failure::InvalidData)));
            }
            self.reply_available = *reply_available;
        }
        Poll::Ready(Ok(next))
    }

    pub fn output(&self) -> &[u8] {
        self.work.output()
    }

    pub fn control(&mut self, op: Operation, input: &[u8]) -> Outcome<()> {
        if !self.original.declaration.op.controls().contains(&op) {
            return Err(Error::before(Failure::Unsupported));
        }
        let control = self
            .instance
            .route(self.original.declaration.name, op)
            .map_err(Error::before)?;
        self.instance
            .client
            .control(&mut self.work, &control.code, input)
    }

    pub fn respond(&mut self, data: &[u8]) -> Outcome<()> {
        if !core::mem::take(&mut self.reply_available) {
            return Err(Error::before(Failure::Unsupported));
        }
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

pub trait Server {
    type Code;
    type Peer;
    type Reply;
    type Continuation;
    fn supports(&self, route: &Route<'_, Self::Code>) -> bool;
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
        value: &[u8],
    ) -> Outcome<()>;
    fn publish(&mut self, code: &Self::Code, member: &str, value: &[u8]) -> Outcome<()>;
}

pub trait Behavior<P, T> {
    type Work;
    fn supports(&self, operation: FormOp<'_>) -> bool;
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
    ) -> Poll<Result<(Coordinate, usize), Failure>>;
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
            |r| server.supports(r) && application.supports(r.declaration),
            |a, b| server.connects(a, b),
        )?;
        server.mount(routes)?;
        Ok(Self {
            pending: core::array::from_fn(|_| None),
            routes,
            server,
            application,
        })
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
        for slot in &mut self.pending {
            let Some(request) = slot else { continue };
            if let Poll::Ready(result) = self.application.poll(&mut request.work, cx, output) {
                let done = slot.take().unwrap();
                let (selected, len) = result.map_err(IngressError::Handler)?;
                if selected.form != self.routes[done.route].declaration.form || len > output.len() {
                    return Poll::Ready(Err(IngressError::InvalidReply { selected }));
                }
                return Poll::Ready(
                    self.server
                        .reply(
                            done.reply,
                            &self.routes[done.route].code,
                            selected,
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
        member: &str,
        event: bool,
        value: &[u8],
        mut report: impl FnMut(FormOp<'_>, Outcome<()>),
    ) -> Result<(), Failure> {
        let mut found = false;
        for route in self.routes {
            if route.declaration.delivers(member, event) {
                found = true;
                report(
                    route.declaration,
                    self.server.publish(&route.code, member, value),
                );
            }
        }
        if found {
            Ok(())
        } else {
            Err(Failure::Unsupported)
        }
    }
}
