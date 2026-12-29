//! The serial transport: a tty as a byte stream (spec section 4.4). The line keeps
//! its order and promises nothing else, so Link adds COBS framing and the CRC trailer.
//!
//! [`Serial::connect`] opens the port raw and non-blocking, 8N1, and owns it;
//! [`Serial::using`] borrows an open one, never changes its flags or speed and never
//! closes it. On macOS and Linux the termios calls go through `rustix`, which has them as
//! safe functions, so this crate keeps `forbid(unsafe_code)` there. On Windows the port is
//! `COM3` and the like; the settings of a line have no safe function, so the module
//! `comm_windows` holds the few unsafe calls. The Windows code is compiled and has tests
//! over a named pipe; it has not run with a real port.

#[cfg(windows)]
mod comm_windows;
#[cfg(unix)]
mod port_unix;
#[cfg(windows)]
mod port_windows;

#[cfg(unix)]
pub use port_unix::Serial;
#[cfg(windows)]
pub use port_windows::Serial;

use core::fmt;

use crate::transport::{Bits, Facts, MissingError, check};

/// The line speed of `connect` when no other is set.
pub const DEFAULT_BAUD: u32 = 115_200;
/// The packet size stated when no other is set.
pub const DEFAULT_MTU: usize = 128;

/// What `connect` and `using` take.
#[derive(Clone, Debug)]
pub struct Options {
    /// The line speed. A speed the kernel has no constant for is set as a custom
    /// speed, and the driver may still refuse it. `using` ignores it.
    pub baud: u32,
    /// The packet size stated, 20 to 65535. It counts packet bytes only, not the frame.
    pub mtu: usize,
    /// Hardware flow control (RTS and CTS). `using` ignores it.
    pub rtscts: bool,
    /// The facts the caller requires; a line lacks reliable.
    pub require: Bits,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            baud: DEFAULT_BAUD,
            mtu: DEFAULT_MTU,
            rtscts: false,
            require: Bits::NONE,
        }
    }
}

/// The facts of a serial line: a byte stream that keeps its order and promises
/// nothing else. The mtu is the packet size, configured.
pub fn facts(mtu: usize) -> Facts {
    Facts {
        mtu,
        boundaries: false,
        integrity: false,
        ordered: true,
        reliable: false,
    }
}

/// Why a serial transport could not be made.
#[derive(Debug)]
pub enum SerialError {
    /// The packet size is outside 20 to 65535.
    PacketSize(usize),
    /// The baud rate is 0.
    Baud(u32),
    /// A required fact that a serial line lacks.
    Missing(MissingError),
    /// `using` needs a descriptor that is non-blocking (on Windows, a handle opened with
    /// `FILE_FLAG_OVERLAPPED`): it never changes the flags.
    Blocking,
    /// The system said no.
    Io(std::io::Error),
}

impl fmt::Display for SerialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PacketSize(n) => write!(f, "link/serial: packet size {n} outside 20..65535"),
            Self::Baud(n) => write!(f, "link/serial: baud rate {n}"),
            Self::Missing(e) => e.fmt(f),
            Self::Blocking => f.write_str("link/serial: using needs a non-blocking descriptor"),
            Self::Io(e) => write!(f, "link/serial: {e}"),
        }
    }
}

impl core::error::Error for SerialError {}

impl From<MissingError> for SerialError {
    fn from(e: MissingError) -> Self {
        Self::Missing(e)
    }
}

#[cfg(unix)]
impl From<rustix::io::Errno> for SerialError {
    fn from(e: rustix::io::Errno) -> Self {
        Self::Io(e.into())
    }
}

impl Options {
    /// Refuses a bad packet size or baud rate, or a missing fact, by name.
    pub fn validate(&self) -> Result<(), SerialError> {
        if !(20..=65535).contains(&self.mtu) {
            return Err(SerialError::PacketSize(self.mtu));
        }
        if self.baud == 0 {
            return Err(SerialError::Baud(self.baud));
        }
        Ok(check(&facts(self.mtu), self.require)?)
    }
}
