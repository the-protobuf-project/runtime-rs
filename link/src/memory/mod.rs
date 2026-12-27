//! The memory transport: two ends joined by a [`Wire`] in one process, with the bad
//! link profiles of the C and Go runtimes ([`Impairment`]), for tests and for programs
//! that link two parts in one process.
//!
//! The generator is splitmix64 and the draws are in the same order as in the Go
//! memory wire, so a seed and a profile give the same fates there and here.

mod end;
mod impair;
mod lane;
mod shared;
mod wire;

pub use end::End;
pub use impair::Impairment;
pub use lane::Stats;
pub use wire::{CUT, PEER_CLOSED, Wire, WireOptions};
