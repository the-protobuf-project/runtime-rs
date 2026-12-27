//! The UDP transport (spec section 4.5): whole datagrams, no order, no promise of
//! arrival, a unit of 24 to 1400 bytes.
//!
//! [`Udp::connect`] binds a socket, fixes the peer and owns the socket; [`Udp::using`]
//! borrows a connected socket and never closes it; [`Listener`] binds one port and
//! gives one transport for each remote address.

mod error;
mod listen;
mod sock;

pub use error::UdpError;
pub use listen::{Listener, Peer};
pub use sock::Udp;

use crate::transport::{Bits, Facts, check};

/// The smallest unit: a packet of 20 bytes and the CRC trailer.
pub const MIN_UNIT: usize = 24;
/// The largest unit, and the default.
pub const MAX_UNIT: usize = 1400;

/// What `connect`, `using` and `listen` take.
#[derive(Clone, Debug)]
pub struct Options {
    /// The local address to bind, `host:port`; the default is every address and any
    /// port. `connect` only.
    pub local: Option<String>,
    /// The unit size stated, 24 to 1400; the default is 1400.
    pub mtu: usize,
    /// The facts the caller requires; UDP lacks reliable and ordered.
    pub require: Bits,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            local: None,
            mtu: MAX_UNIT,
            require: Bits::NONE,
        }
    }
}

/// The facts of a UDP binding: whole datagrams, a weak checksum, no order and no
/// promise of arrival.
pub fn facts(mtu: usize) -> Facts {
    Facts {
        mtu,
        boundaries: true,
        integrity: false,
        ordered: false,
        reliable: false,
    }
}

impl Options {
    /// Refuses a bad unit size or a missing fact, by name.
    pub fn validate(&self) -> Result<(), UdpError> {
        if !(MIN_UNIT..=MAX_UNIT).contains(&self.mtu) {
            return Err(UdpError::UnitSize(self.mtu));
        }
        Ok(check(&facts(self.mtu), self.require)?)
    }
}
