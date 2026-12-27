//! The replay window of a SEALED packet's counter (spec section 3.7; RFC 4303 section 3.4.3,
//! RFC 6479): 64 counters, a check that changes nothing and a mark that runs after the tag.

/// The highest counter accepted and a map of the 64 below it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Replay {
    /// The highest counter accepted, once one was.
    hi: Option<u32>,
    /// Bit k says that counter `hi - 1 - k` was accepted.
    map: u64,
}

impl Replay {
    /// An empty window: nothing was accepted.
    pub const fn new() -> Self {
        Self { hi: None, map: 0 }
    }

    /// Whether `c` is acceptable: nothing yet, above `hi`, or inside the 64 below it and not
    /// marked. It changes nothing: [`Replay::mark`] runs after the tag verified.
    pub fn accepts(&self, c: u32) -> bool {
        let Some(hi) = self.hi else { return true };
        if c > hi {
            return true;
        }
        let back = hi - c; // 0 is hi itself, 1 is bit 0
        (1..=64).contains(&back) && self.map >> (back - 1) & 1 == 0
    }

    /// Marks `c` as seen; the caller has checked [`Replay::accepts`].
    pub fn mark(&mut self, c: u32) {
        match self.hi {
            Some(hi) if c <= hi => self.map |= 1 << (hi - c - 1),
            Some(hi) => {
                let up = c - hi;
                self.map = if up >= 64 { 0 } else { self.map << up };
                if up <= 64 {
                    self.map |= 1 << (up - 1);
                }
                self.hi = Some(c);
            }
            None => self.hi = Some(c),
        }
    }
}
