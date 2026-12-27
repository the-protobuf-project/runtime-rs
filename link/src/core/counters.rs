//! A snapshot of every counter.

use super::counter::{Counter, NUM_COUNTERS};

/// A snapshot of every counter, indexed by [`Counter`]. Each wraps at 2^32.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Counters(pub [u32; NUM_COUNTERS]);

impl Default for Counters {
    fn default() -> Self {
        Self([0; NUM_COUNTERS])
    }
}

impl Counters {
    /// The value of one counter.
    pub const fn get(&self, c: Counter) -> u32 {
        self.0[c as usize]
    }

    /// Adds one to a counter.
    pub(super) fn bump(&mut self, c: Counter) {
        let n = &mut self.0[c as usize];
        *n = n.wrapping_add(1);
    }
}
