//! A statically composed deployment. Provisioning projects the same admitted
//! operations into flash or caller storage. No TD parser or heap on this path.
use crate::{ActionState, Effect, Failure, Operation};
use core::task::{Context, Poll};

pub struct Route<C> {
    pub name: Option<&'static str>,
    pub operation: Operation,
    pub code: C, // binding instructions, schema checks and credential references
}

pub struct Instance<'a, C, Peer> {
    pub routes: &'a [Route<C>],
    pub peer: Peer,
}

impl<C, Peer> Instance<'_, C, Peer> {
    pub fn route(&self, name: Option<&str>, op: Operation) -> Result<&Route<C>, Failure> {
        self.routes
            .iter()
            .find(|r| r.name == name && r.operation == op)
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
pub trait Exchange<C> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<Update, Failure>>;
    fn output(&self) -> &[u8];
    fn control(&mut self, code: &C, input: &[u8]) -> Result<(), Failure>;
    fn respond(&mut self, data: &[u8]) -> Result<(), Failure>;
}

pub trait Client {
    type Code;
    type Peer;
    type Work<'a>: Exchange<Self::Code>
    where
        Self: 'a;

    fn start<'a>(
        &'a self,
        peer: &'a Self::Peer,
        code: &'a Self::Code,
        buffers: Buffers<'a>,
    ) -> Result<Self::Work<'a>, Failure>;
}

pub struct Interaction<'a, B: Client + 'a> {
    instance: &'a Instance<'a, B::Code, B::Peer>,
    original: &'a Route<B::Code>,
    work: B::Work<'a>,
}

impl<'a, B: Client> Interaction<'a, B> {
    pub fn begin(
        client: &'a B,
        instance: &'a Instance<'a, B::Code, B::Peer>,
        name: Option<&str>,
        op: Operation,
        buffers: Buffers<'a>,
    ) -> Result<Self, Failure> {
        if op.is_control() {
            return Err(Failure::Unsupported);
        }
        let original = instance.route(name, op)?;
        let work = client.start(&instance.peer, &original.code, buffers)?;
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
        if !self.original.operation.controls().contains(&op) {
            return Err(Failure::Unsupported);
        }
        let control = self.instance.route(self.original.name, op)?;
        self.work.control(&control.code, input)
    }

    pub fn respond(&mut self, data: &[u8]) -> Result<(), Failure> {
        self.work.respond(data)
    }
}

/// The firmware loop drives the server. A received frame identifies a
/// provisioned route and carries the original, single-use return path.
pub struct Inbound<P, R> {
    pub peer: P,
    pub route: usize,
    pub len: usize,
    pub reply: R,
}

pub trait Server {
    type Code;
    type Peer;
    type Reply;

    fn poll_request(
        &mut self,
        cx: &mut Context<'_>,
        storage: &mut [u8],
    ) -> Poll<Result<Inbound<Self::Peer, Self::Reply>, Failure>>;
    fn reply(
        &mut self,
        original: Self::Reply,
        code: &Self::Code,
        value: &[u8],
    ) -> Result<(), Failure>;
    fn publish(&mut self, code: &Self::Code, value: &[u8]) -> Result<(), Failure>;
}

pub trait Behavior<P> {
    type Work;
    fn begin(
        &mut self,
        peer: P,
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

pub struct Exposure<'a, S: Server, A: Behavior<S::Peer>> {
    pub routes: &'a [Route<S::Code>],
    pub server: S,
    pub application: A,
}

pub struct Pending<W, R> {
    route: usize,
    work: W,
    reply: R,
}

impl<S: Server, A: Behavior<S::Peer>> Exposure<'_, S, A> {
    /// Caller provides one vacant slot per admitted request. A suspended
    /// handler retains its own work and reply, never the shared receive buffer.
    pub fn accept(
        &mut self,
        cx: &mut Context<'_>,
        input: &mut [u8],
        slot: &mut Option<Pending<A::Work, S::Reply>>,
    ) -> Poll<Result<(), Failure>> {
        if slot.is_some() {
            return Poll::Ready(Err(Failure::Capacity));
        }
        let request = core::task::ready!(self.server.poll_request(cx, input))?;
        let route = &self.routes[request.route];
        let work = self.application.begin(
            request.peer,
            route.name,
            route.operation,
            &input[..request.len],
        )?;
        *slot = Some(Pending {
            route: request.route,
            work,
            reply: request.reply,
        });
        Poll::Ready(Ok(()))
    }

    pub fn advance(
        &mut self,
        cx: &mut Context<'_>,
        output: &mut [u8],
        slot: &mut Option<Pending<A::Work, S::Reply>>,
    ) -> Poll<Result<(), Failure>> {
        let pending = slot.as_mut().ok_or(Failure::Conflict)?;
        let result = core::task::ready!(self.application.poll(&mut pending.work, cx, output));
        let done = slot.take().unwrap();
        Poll::Ready(self.server.reply(
            done.reply,
            &self.routes[done.route].code,
            &output[..result?],
        ))
    }
}
