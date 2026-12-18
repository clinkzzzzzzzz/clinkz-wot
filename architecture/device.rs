//! A statically composed deployment. Provisioning projects the same admitted
//! operations into flash or caller storage. No TD parser or heap on this path.
use crate::{ActionState, Effect, Failure, FormOp, Operation, Role, linked};
use core::task::{Context, Poll};

pub struct Route<C> {
    pub declaration: FormOp<'static>,
    pub code: C, // projected binding instructions, schema checks and credential references
}

// The declarations come from the complete admitted TD. The image generator
// may perform this check off-device and discard the declaration list.
fn qualify<'d, C>(
    role: Role,
    declared: impl Iterator<Item = FormOp<'d>> + Clone,
    routes: &[Route<C>],
    supports: impl Fn(&Route<C>) -> bool,
    connects: impl Fn(&C, &C) -> bool,
) -> Result<(), Failure> {
    for operation in declared.clone() {
        if !routes
            .iter()
            .any(|r| r.declaration.covers(&operation, role))
        {
            return Err(Failure::Unsupported);
        }
    }
    for (i, route) in routes.iter().enumerate() {
        if !declared.clone().any(|op| op == route.declaration) || !supports(route) {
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
        |a, b| connects(&a.code, &b.code),
    ) {
        return Err(Failure::Unsupported);
    }
    Ok(())
}

pub struct Instance<'a, B: Client> {
    client: &'a B,
    routes: &'a [Route<B::Code>],
    peer: B::Peer,
}

impl<'a, B: Client> Instance<'a, B> {
    pub fn provision<'d>(
        declared: impl Iterator<Item = FormOp<'d>> + Clone,
        routes: &'a [Route<B::Code>],
        client: &'a B,
        peer: B::Peer,
    ) -> Result<Self, Failure> {
        qualify(
            Role::Consumer,
            declared,
            routes,
            |r| client.supports(&peer, r),
            |a, b| client.connects(&peer, a, b),
        )?;
        Ok(Self {
            client,
            routes,
            peer,
        })
    }

    fn route(&self, name: Option<&str>, op: Operation) -> Result<&Route<B::Code>, Failure> {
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
        effect: Effect,
    },
    Action {
        state: ActionState,
        bytes: usize,
    },
    Notification {
        member: &'static str,
        bytes: usize,
        reply_required: bool,
    },
}

/// A concrete exchange borrows the buffers and owns its token or slot.
/// Drop detaches the caller. Any unfinished deregistration must fit in the
/// driver's own reserved storage and cannot retain the borrowed buffers.
pub trait Exchange {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Update, Failure>>;
    fn output(&self) -> &[u8];
    fn respond(&mut self, data: &[u8]) -> Result<(), Failure>;
}

pub trait Client {
    type Code;
    type Peer;
    type Work<'a>: Exchange
    where
        Self: 'a;

    fn supports(&self, peer: &Self::Peer, route: &Route<Self::Code>) -> bool;
    fn connects(&self, peer: &Self::Peer, start: &Self::Code, control: &Self::Code) -> bool;

    /// A statically composed adapter can route a control to another binding
    /// using the original work's typed continuation and its selected code.
    fn control(
        &self,
        work: &mut Self::Work<'_>,
        code: &Self::Code,
        input: &[u8],
    ) -> Result<(), Failure>;
    fn start<'a>(
        &'a self,
        peer: &'a Self::Peer,
        code: &'a Self::Code,
        buffers: Buffers<'a>,
    ) -> Result<Self::Work<'a>, Failure>;
}

pub struct Interaction<'a, B: Client + 'a> {
    instance: &'a Instance<'a, B>,
    original: &'a Route<B::Code>,
    work: B::Work<'a>,
}

impl<'a, B: Client> Interaction<'a, B> {
    pub fn begin(
        instance: &'a Instance<'a, B>,
        name: Option<&str>,
        op: Operation,
        buffers: Buffers<'a>,
    ) -> Result<Self, Failure> {
        if op.is_control() {
            return Err(Failure::Unsupported);
        }
        let original = instance.route(name, op)?;
        let work = instance
            .client
            .start(&instance.peer, &original.code, buffers)?;
        Ok(Self {
            instance,
            original,
            work,
        })
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Update, Failure>> {
        self.work.poll(cx)
    }

    pub fn output(&self) -> &[u8] {
        self.work.output()
    }

    pub fn control(&mut self, op: Operation, input: &[u8]) -> Result<(), Failure> {
        if !self.original.declaration.op.controls().contains(&op) {
            return Err(Failure::Unsupported);
        }
        let control = self.instance.route(self.original.declaration.name, op)?;
        self.instance
            .client
            .control(&mut self.work, &control.code, input)
    }

    pub fn respond(&mut self, data: &[u8]) -> Result<(), Failure> {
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

pub trait Server {
    type Code;
    type Peer;
    type Reply;
    type Continuation;
    fn supports(&self, route: &Route<Self::Code>) -> bool;
    fn connects(&self, start: &Self::Code, control: &Self::Code) -> bool;
    /// Own all route reservations or roll back on failure. Drop withdraws.
    fn mount(&mut self, routes: &[Route<Self::Code>]) -> Result<(), Failure>;

    /// Authenticate, authorize, resolve any original continuation and validate
    /// the input under this exposure before yielding the request.
    fn poll_request(
        &mut self,
        cx: &mut Context<'_>,
        storage: &mut [u8],
    ) -> Poll<Result<Inbound<Self::Peer, Self::Reply, Self::Continuation>, Failure>>;
    fn reply(
        &mut self,
        original: Self::Reply,
        code: &Self::Code,
        value: &[u8],
    ) -> Result<(), Failure>;
    fn publish(&mut self, code: &Self::Code, member: &str, value: &[u8]) -> Result<(), Failure>;
}

pub trait Behavior<P, T> {
    type Work;
    fn supports(&self, operation: FormOp<'_>) -> bool;
    fn begin(
        &mut self,
        peer: P,
        continuation: Option<T>,
        name: Option<&str>,
        op: Operation,
        input: &[u8],
    ) -> Result<Self::Work, Failure>;
    fn poll(
        &mut self,
        work: &mut Self::Work,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<Result<usize, Failure>>;
}

// Slots belong to exactly one publication. On withdrawal Rust drops work
// and original reply paths before releasing the server and its reservations.
struct Pending<W, R> {
    route: usize,
    work: W,
    reply: R,
}

pub struct Exposure<'a, S: Server, A: Behavior<S::Peer, S::Continuation>, const N: usize> {
    pending: [Option<Pending<A::Work, S::Reply>>; N],
    routes: &'a [Route<S::Code>],
    server: S,
    application: A,
}

impl<'a, S: Server, A: Behavior<S::Peer, S::Continuation>, const N: usize> Exposure<'a, S, A, N> {
    pub fn provision<'d>(
        declared: impl Iterator<Item = FormOp<'d>> + Clone,
        routes: &'a [Route<S::Code>],
        mut server: S,
        application: A,
    ) -> Result<Self, Failure> {
        if N == 0 {
            return Err(Failure::Capacity);
        }
        qualify(
            Role::Producer,
            declared,
            routes,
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

    pub fn accept(&mut self, cx: &mut Context<'_>, input: &mut [u8]) -> Poll<Result<(), Failure>> {
        let slot = self
            .pending
            .iter_mut()
            .find(|s| s.is_none())
            .ok_or(Failure::Capacity)?;
        let request = core::task::ready!(self.server.poll_request(cx, input))?;
        let operation = self.routes[request.route].declaration;
        let work = self.application.begin(
            request.peer,
            request.continuation,
            operation.name,
            operation.op,
            &input[..request.len],
        )?;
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
    ) -> Poll<Result<(), Failure>> {
        for slot in &mut self.pending {
            let Some(request) = slot else { continue };
            if let Poll::Ready(result) = self.application.poll(&mut request.work, cx, output) {
                let done = slot.take().unwrap();
                return Poll::Ready(self.server.reply(
                    done.reply,
                    &self.routes[done.route].code,
                    &output[..result?],
                ));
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
        mut report: impl FnMut(FormOp<'_>, Result<(), Failure>),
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
