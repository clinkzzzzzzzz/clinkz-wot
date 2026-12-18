//! Firmware composition sketch. The input image is generated from one admitted
//! TD. It carries every declaration, including unselected alternative Forms.
#![no_std]

use wot::{Failure, FormOp, Operation, device::*};

pub struct Image<C> {
    pub declarations: &'static [FormOp<'static>],
    pub routes: C,
}

/// Board initialization can reuse one set of instructions for several peers.
pub fn attach<'a, B: Client>(
    image: &Image<&'a [Route<B::Code>]>,
    client: &'a B,
    peer: B::Peer,
) -> Result<Instance<'a, B>, Failure> {
    Instance::provision(
        image.declarations.iter().copied(),
        image.routes,
        client,
        peer,
    )
}

pub async fn read<B: Client>(
    thing: &Instance<'_, B>,
    property: &str,
    output: &mut [u8],
) -> Result<Update, Failure> {
    let mut scratch = [0; 128];
    let buffers = Buffers {
        input: &[],
        output,
        scratch: &mut scratch,
    };
    let mut read = Interaction::begin(thing, Some(property), Operation::ReadProperty, buffers)?;
    core::future::poll_fn(|cx| read.poll(cx)).await
}

/// This board has space for two application states and their reply paths.
/// The main loop drives accept and advance with reusable packet buffers.
pub fn expose<'a, S: Server, A: Behavior<S::Peer, S::Continuation>>(
    image: &Image<&'a [Route<S::Code>]>,
    server: S,
    app: A,
) -> Result<Exposure<'a, S, A, 2>, Failure> {
    Exposure::provision(
        image.declarations.iter().copied(),
        image.routes,
        server,
        app,
    )
}
