//! Firmware composition sketch. The input plan is generated from one admitted
//! TD. It carries every declaration, including unselected alternative Forms.
#![no_std]

use wot::{Failure, Outcome, plan::Plan, scoped::*};

/// Board initialization can reuse one set of instructions for compatible peers.
pub fn attach<'a, B: Client>(
    plan: Plan<'a, B::Code>,
    client: &'a B,
    peer: B::Peer,
) -> Result<ConsumedThing<'a, B>, Failure> {
    ConsumedThing::install(plan, client, peer)
}

pub async fn read<B: Client>(
    thing: &ConsumedThing<'_, B>,
    property: &str,
    output: &mut [u8],
) -> Outcome<Update> {
    // Keep native scratch and application destination distinct. The driver
    // may return its own packet. Copy before dropping that view's owner.
    let mut receive = [0; 128];
    let mut scratch = [0; 128];
    let buffers = Buffers {
        input: &[],
        output: &mut receive,
        scratch: &mut scratch,
    };
    thing
        .read(property, buffers, |response, bytes| {
            output
                .get_mut(..bytes.len())
                .ok_or_else(|| response.failed(Failure::Capacity))?
                .copy_from_slice(bytes);
            Ok(Update::Reply {
                response,
                bytes: bytes.len(),
            })
        })
        .await
}

/// This board has space for two application states and their reply paths.
/// Poll drive, advance, response intake and accept fairly with reusable
/// buffers. A full intake needs a handler completion. Keep driving the SDK.
pub fn expose<'a, S: Server<'a>, A: Behavior<S::Code, S::Peer, S::Continuation>>(
    plan: Plan<'a, S::Code>,
    server: S,
    app: A,
) -> Result<ExposedThing<'a, S, A, 2>, Failure> {
    ExposedThing::install(plan, server, app)
}
