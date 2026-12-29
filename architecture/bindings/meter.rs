//! One downstream, parser-free HTTP convention for an IPv4 instrument.
//! This example knows the application's x string, C/F units, a single header
//! key slot and the 200/404 JSON string convention. No such cases in the Engine.
use core::{
    net::SocketAddrV4,
    task::{Context, Poll},
};
use wot::{
    Answers, Error, Failure, FormOp, Operation::ReadProperty, Outcome, Role, plan::*, scoped::*,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bank {
    A,
    B,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Read {
    pub endpoint: SocketAddrV4,
    pub bank: Bank,
    pub resource: u16,
    pub key_slot: u8,
}

pub struct Frame {
    pub status: u16,
    /// The service verifies media type and decodes one JSON string into
    /// the destination. Preserve status even if the body cannot be decoded.
    pub decoded: Result<usize, Failure>,
}

/// Integrate a caller-owned service. Credentials never travel with the plan.
/// Verify the actual destination, slot and account at dispatch too. No redirect.
pub trait Port {
    fn available(&self, read: Read) -> Result<(), Failure>;
    fn get(&self, read: Read, output: &mut [u8]) -> Outcome<Frame>;
}

/// Both owners call this exact operation. A diagnostic is still a reply.
pub fn exchange(
    port: &dyn Port,
    read: Read,
    output: &mut [u8],
) -> Outcome<(Option<usize>, Result<usize, Failure>)> {
    if output.is_empty() {
        return Err(Error::before(Failure::Capacity));
    }
    port.available(read).map_err(Error::before)?;
    let frame = port.get(read, output).map_err(|e| e.checked(|_| false))?;
    let branch = match frame.status {
        200 => None,
        404 => Some(0),
        _ => return Err(Error::accepted(Failure::InvalidData)),
    };
    let body = frame.decoded.and_then(|n| {
        let bytes = output.get(..n).ok_or(Failure::InvalidData)?;
        core::str::from_utf8(bytes).map_err(|_| Failure::InvalidData)?;
        Ok(n)
    });
    Ok((branch, body))
}

/// This finite driver calls an existing synchronous service. It may borrow
/// a non-Send port. A DMA integration could instead advance in Exchange::poll.
pub struct Driver<'a>(pub &'a dyn Port);
pub struct Packet<'a> {
    bytes: &'a [u8],
    report: Option<Report>,
}

impl Exchange for Packet<'_> {
    fn output(&self) -> &[u8] {
        self.bytes
    }
    fn poll(&mut self, _: &mut Context<'_>) -> Poll<Report> {
        self.report.take().map_or(Poll::Pending, Poll::Ready)
    }
}

fn valid(route: &Route<Read>) -> bool {
    route.declaration.op == ReadProperty
        && route.declaration.name == Some("x")
        && route.answers == Answers::Finish
        && matches!(route.unit, Some("C" | "F"))
        && route.additional.get(0) == Some(false)
        && route.additional.get(1).is_none()
}
impl Client for Driver<'_> {
    type Code = Read;
    type Peer = ();
    type Work<'a>
        = Packet<'a>
    where
        Self: 'a;
    fn supports(&self, _: &(), route: &Route<Read>) -> Result<(), Failure> {
        if !valid(route) {
            return Err(Failure::Unsupported);
        }
        self.0.available(route.code)
    }
    fn start<'a>(
        &'a self,
        _: &'a (),
        route: &'a Route<'a, Read>,
        buffers: Buffers<'a>,
    ) -> Outcome<Packet<'a>> {
        if !buffers.input.is_empty() {
            return Err(Error::before(Failure::InvalidData));
        }
        let (branch, body) = exchange(self.0, route.code, buffers.output)?;
        let response = route.response(branch).map_err(Error::accepted)?;
        let bytes = body.map_err(|cause| response.failed(cause))?;
        Ok(Packet {
            bytes: &buffers.output[..bytes],
            report: Some(Report {
                attempt: Attempt {
                    op: ReadProperty,
                    serial: 0,
                },
                outcome: Ok(Update::Reply { bytes, response }),
            }),
        })
    }
}

// Example of actual transfer. The version fixes role, schema, branch
// interpretation and declaration grammar. One or two Forms, one winner.
// Authenticate the package and check freshness separately before deployment.
const fn declaration(form: usize) -> FormOp<'static> {
    FormOp {
        name: Some("x"),
        op: ReadProperty,
        form,
    }
}
const DECLARED: [FormOp<'static>; 2] = [declaration(0), declaration(1)];
pub type Record = [u8; 14];

pub struct Stored {
    count: usize,
    route: Route<'static, Read>,
}

impl Stored {
    pub fn encode(plan: Plan<'_, Read>) -> Result<Record, Failure> {
        let n = plan.declarations.len();
        let [r] = plan.routes else {
            return Err(Failure::Unsupported);
        };
        if plan.role != Role::Consumer
            || DECLARED.get(..n) != Some(plan.declarations)
            || r.declaration.form >= n
            || !valid(r)
        {
            return Err(Failure::Unsupported);
        }
        let mut bytes = [0; 14];
        bytes[..6].copy_from_slice(&[
            1,
            n as u8,
            r.declaration.form as u8,
            r.unit.unwrap().as_bytes()[0],
            u8::from(r.code.bank == Bank::B),
            r.code.key_slot,
        ]);
        bytes[6..10].copy_from_slice(&r.code.endpoint.ip().octets());
        bytes[10..12].copy_from_slice(&r.code.endpoint.port().to_be_bytes());
        bytes[12..].copy_from_slice(&r.code.resource.to_be_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: Record) -> Result<Self, Failure> {
        let [
            1,
            n @ 1..=2,
            i,
            u @ (b'C' | b'F'),
            b @ 0..=1,
            key_slot,
            a1,
            a2,
            a3,
            a4,
            p,
            q,
            r,
            s,
        ] = bytes
        else {
            return Err(Failure::InvalidData);
        };
        if i >= n {
            return Err(Failure::InvalidData);
        }
        Ok(Self {
            count: n.into(),
            route: Route {
                declaration: declaration(i.into()),
                answers: Answers::Finish,
                unit: Some(if u == b'C' { "C" } else { "F" }),
                additional: Branches::new([false])?,
                code: Read {
                    endpoint: SocketAddrV4::new(
                        [a1, a2, a3, a4].into(),
                        u16::from_be_bytes([p, q]),
                    ),
                    bank: if b == 0 { Bank::A } else { Bank::B },
                    resource: u16::from_be_bytes([r, s]),
                    key_slot,
                },
            },
        })
    }
    pub fn plan(&self) -> Plan<'_, Read> {
        Plan {
            role: Role::Consumer,
            declarations: &DECLARED[..self.count],
            routes: core::slice::from_ref(&self.route),
        }
    }
}

#[cfg(feature = "std")]
mod mapping;
#[cfg(feature = "std")]
pub use mapping::{Binding, Mapper};
