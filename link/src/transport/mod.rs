//! What lies under Link: a transport states the facts of its binding and moves units.
//!
//! A transport is the one object a link owner talks to. It reports an ordered
//! stream of [`Event`]s (up, unit size, received, down) and takes units to send.
//! The facts it states are promises: claim less when unsure, because a corrupt unit
//! that reaches the decoder after a claimed integrity is not caught.

use core::fmt;

use async_trait::async_trait;

pub use crate::core::Facts;

/// A set of facts, used to require some of them of a transport. The values are
/// those of `TPP_LINK_T_*` in the C contract. Only [`Bits::ORDERED`] and
/// [`Bits::RELIABLE`] can be required: Link adds the frame and the checksum when
/// boundaries or integrity is missing, so those two bits are never refused.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bits(pub u8);

impl Bits {
    /// No fact.
    pub const NONE: Self = Self(0);
    /// Units arrive whole or not at all.
    pub const BOUNDARIES: Self = Self(1);
    /// A corrupt unit is not delivered.
    pub const INTEGRITY: Self = Self(2);
    /// A unit is never delivered after a later one.
    pub const ORDERED: Self = Self(4);
    /// While connected, every unit arrives.
    pub const RELIABLE: Self = Self(8);

    /// The facts that `f` states, as a set.
    pub fn of(f: &Facts) -> Self {
        let bit = |on: bool, b: Self| if on { b.0 } else { 0 };
        Self(
            bit(f.boundaries, Self::BOUNDARIES)
                | bit(f.integrity, Self::INTEGRITY)
                | bit(f.ordered, Self::ORDERED)
                | bit(f.reliable, Self::RELIABLE),
        )
    }

    /// Whether every fact of `other` is in this set.
    pub const fn has(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

impl core::ops::BitOr for Bits {
    type Output = Self;

    fn bitor(self, o: Self) -> Self {
        Self(self.0 | o.0)
    }
}

impl fmt::Display for Bits {
    /// The names of the facts, for example `ordered|reliable`; the empty set is `none`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names = [
            ("boundaries", 1),
            ("integrity", 2),
            ("ordered", 4),
            ("reliable", 8),
        ];
        let mut first = true;
        for (name, _) in names.iter().filter(|(_, b)| self.0 & b != 0) {
            write!(f, "{}{name}", if first { "" } else { "|" })?;
            first = false;
        }
        let rest = self.0 & !15;
        if rest != 0 {
            write!(f, "{}unknown({rest:#x})", if first { "" } else { "|" })?;
        } else if first {
            f.write_str("none")?;
        }
        Ok(())
    }
}

/// One thing that happened to a transport. A unit is delivered only between an
/// `Up` and the next `Down`; the unit size of an `Up` or a `UnitSize` holds for every
/// unit sent after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The transport is connected; the unit size is now `size`.
    Up {
        /// The unit size now.
        size: usize,
    },
    /// The unit size changed.
    UnitSize(usize),
    /// One unit (boundaries) or a chunk of the stream.
    Received(Vec<u8>),
    /// The transport is disconnected; the reason, if it knows.
    Down(Option<String>),
}

/// A fault of the transport. It ends the session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TransportError {
    /// The transport was closed.
    Closed,
    /// A unit above the unit size of a transport that states boundaries.
    UnitTooLarge,
    /// Anything else, with the words of the stack.
    Other(String),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("link: transport closed"),
            Self::UnitTooLarge => f.write_str("link: unit larger than the unit size"),
            Self::Other(s) => write!(f, "link: transport: {s}"),
        }
    }
}

impl core::error::Error for TransportError {}

/// Everything under Link.
#[async_trait]
pub trait Transport: Send {
    /// The facts of the binding, with the unit size at the start.
    fn facts(&self) -> Facts;

    /// The next event, in order, or `None` once the transport is closed.
    async fn recv(&mut self) -> Option<Event>;

    /// Hands over one unit, already framed, with its CRC trailer if any. The unit
    /// may be reused when this returns. A transport that sets `reliable` keeps a unit
    /// its stack refuses and sends it first (spec 4.1).
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError>;

    /// Closes the transport; calling it twice is safe.
    async fn close(&mut self) -> Result<(), TransportError>;
}

/// A required fact that the transport lacks, by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingError(pub Bits);

impl fmt::Display for MissingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "link: transport lacks {}", self.0)
    }
}

impl core::error::Error for MissingError {}

/// Refuses by name what the caller requires and the transport lacks. Only
/// [`Bits::ORDERED`] and [`Bits::RELIABLE`] count.
pub fn check(f: &Facts, require: Bits) -> Result<(), MissingError> {
    let want = require.0 & (Bits::ORDERED.0 | Bits::RELIABLE.0);
    match want & !Bits::of(f).0 {
        0 => Ok(()),
        missing => Err(MissingError(Bits(missing))),
    }
}
