//! Compile as a library with --emit=llvm-ir. Read the returned constants.
//! Referents, the task stack, port and native queues are additional storage.
#![no_std]

use adapters::meter::{Driver, Read, Stored};
use core::mem::size_of;
use wot::{FormOp, plan::*, scoped::*};

#[inline(never)]
pub fn declaration() -> usize {
    size_of::<FormOp<'static>>()
}
#[inline(never)]
pub fn route() -> usize {
    size_of::<Route<'static, Read>>()
}
#[inline(never)]
pub fn stored() -> usize {
    size_of::<Stored>()
}
#[inline(never)]
pub fn plan() -> usize {
    size_of::<Plan<'static, Read>>()
}
#[inline(never)]
pub fn loan() -> usize {
    size_of::<Interaction<'static, Driver<'static>>>()
}
#[inline(never)]
pub fn report() -> usize {
    size_of::<Report>()
}
#[inline(never)]
pub fn meter_future(s: &Stored, port: &dyn adapters::meter::Port, output: &mut [u8]) -> usize {
    core::mem::size_of_val(&firmware::meter(s, port, output))
}
