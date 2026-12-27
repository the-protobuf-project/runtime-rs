//! The errors of the UDP transport.

use core::fmt;

use crate::transport::MissingError;

/// Why a UDP transport could not be made.
#[derive(Debug)]
pub enum UdpError {
    /// The unit size is outside 24 to 1400.
    UnitSize(usize),
    /// A required fact that UDP lacks.
    Missing(MissingError),
    /// `using` needs a socket with a remote address.
    NotConnected,
    /// The socket stack said no.
    Io(std::io::Error),
}

impl fmt::Display for UdpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnitSize(n) => {
                write!(
                    f,
                    "link/udp: unit size {n} outside {}..{}",
                    super::MIN_UNIT,
                    super::MAX_UNIT
                )
            }
            Self::Missing(e) => e.fmt(f),
            Self::NotConnected => f.write_str("link/udp: using needs a connected socket"),
            Self::Io(e) => write!(f, "link/udp: {e}"),
        }
    }
}

impl core::error::Error for UdpError {}

impl From<MissingError> for UdpError {
    fn from(e: MissingError) -> Self {
        Self::Missing(e)
    }
}

impl From<std::io::Error> for UdpError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
