//! Firmware composition sketch. The input image is generated from one admitted
//! TD. It carries every declaration, including unselected alternative Forms.
#![no_std]

use wot::{Failure, Operation, Outcome, provisioned::*};

/// Board initialization can reuse one set of instructions for several peers.
pub fn attach<'a, B: Client>(
    image: Image<'a, B::Code>,
    client: &'a B,
    peer: B::Peer,
) -> Result<Instance<'a, B>, Failure> {
    Instance::provision(image, client, peer)
}

pub async fn read<B: Client>(
    thing: &Instance<'_, B>,
    property: &str,
    output: &mut [u8],
) -> Outcome<Update> {
    let mut scratch = [0; 128];
    let buffers = Buffers {
        input: &[],
        output,
        scratch: &mut scratch,
    };
    let mut read = Interaction::begin(thing, Some(property), Operation::ReadProperty, buffers)?;
    core::future::poll_fn(|cx| read.poll(cx)).await.outcome
}

/// This board has space for two application states and their reply paths.
/// Poll drive, advance, response intake and accept fairly with reusable
/// buffers. A full intake needs a handler completion. Keep driving the SDK.
pub fn expose<'a, S: Server, A: Behavior<S::Peer, S::Continuation>>(
    image: Image<'a, S::Code>,
    server: S,
    app: A,
) -> Result<Exposure<'a, S, A, 2>, Failure> {
    Exposure::provision(image, server, app)
}
