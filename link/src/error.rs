//! The local results of Link and the final status of a call.

use core::fmt::{self, Write as _};

/// A local result of the core: a call that did not do its job and sent nothing.
///
/// The codes are those of the C contract (api.md section 2), so a peer written in
/// any language prints the same numbers. OK is not here: it is `Ok(())`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Error {
    /// WOULD_BLOCK (-1): no free slot or entry, an acknowledged message already in
    /// flight on the channel, or no credit. Wait for the CAN_SEND event.
    WouldBlock,
    /// INVALID_ARGUMENT (-2): a bad length, channel, flag or deadline, or a handler
    /// result that Link cannot use.
    InvalidArgument,
    /// BUFFER_TOO_SMALL (-3): the buffer given to `poll_send` is smaller than the
    /// wire unit size.
    BufferTooSmall,
    /// BAD_STATE (-5): the call is not allowed now. The core never returns it,
    /// because a callback cannot reach the core; the variant keeps the number.
    BadState,
    /// NOT_OPEN (-6): the session is not OPEN (channel 0 needs only ESTABLISHED).
    NotOpen,
    /// UNKNOWN_ID (-7): the id is not usable: above the agreed count, reserved or retired.
    UnknownId,
    /// TOO_LARGE (-8): the payload is above the peer's `max_message` or the own slot size.
    TooLarge,
    /// NO_CODEC (-9): there is no codec in common with the peer.
    NoCodec,
    /// NOT_FOUND (-10): no such call at this side.
    NotFound,
    /// BUSY (-11), a handler result: refused now, the peer may send it again.
    Busy,
    /// NO_HANDLER (-12), a handler result: nobody handles this id.
    NoHandler,
    /// UNSUPPORTED (-13): the kind or the feature is not supported, for example
    /// streaming when either stream window is 0.
    Unsupported,
}

impl Error {
    /// The C result code: -1 for WOULD_BLOCK, -2 for INVALID_ARGUMENT, and so on
    /// down to -13 for UNSUPPORTED.
    pub const fn code(self) -> i32 {
        match self {
            Self::WouldBlock => -1,
            Self::InvalidArgument => -2,
            Self::BufferTooSmall => -3,
            Self::BadState => -5,
            Self::NotOpen => -6,
            Self::UnknownId => -7,
            Self::TooLarge => -8,
            Self::NoCodec => -9,
            Self::NotFound => -10,
            Self::Busy => -11,
            Self::NoHandler => -12,
            Self::Unsupported => -13,
        }
    }

    /// The name the vector files and the interop grammar use, for example `WOULD_BLOCK`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::WouldBlock => "WOULD_BLOCK",
            Self::InvalidArgument => "INVALID_ARGUMENT",
            Self::BufferTooSmall => "BUFFER_TOO_SMALL",
            Self::BadState => "BAD_STATE",
            Self::NotOpen => "NOT_OPEN",
            Self::UnknownId => "UNKNOWN_ID",
            Self::TooLarge => "TOO_LARGE",
            Self::NoCodec => "NO_CODEC",
            Self::NotFound => "NOT_FOUND",
            Self::Busy => "BUSY",
            Self::NoHandler => "NO_HANDLER",
            Self::Unsupported => "UNSUPPORTED",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("link: ")?;
        for c in self.name().chars() {
            f.write_char(if c == '_' {
                ' '
            } else {
                c.to_ascii_lowercase()
            })?;
        }
        Ok(())
    }
}

impl core::error::Error for Error {}

/// The final status of a call: a `google.rpc.Code`, 0 to 16 (spec section 7.5).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Status(pub u8);

impl Status {
    /// OK.
    pub const OK: Self = Self(0);
    /// CANCELLED: the caller cancelled.
    pub const CANCELLED: Self = Self(1);
    /// UNKNOWN.
    pub const UNKNOWN: Self = Self(2);
    /// INVALID_ARGUMENT.
    pub const INVALID_ARGUMENT: Self = Self(3);
    /// DEADLINE_EXCEEDED.
    pub const DEADLINE_EXCEEDED: Self = Self(4);
    /// NOT_FOUND.
    pub const NOT_FOUND: Self = Self(5);
    /// ALREADY_EXISTS.
    pub const ALREADY_EXISTS: Self = Self(6);
    /// PERMISSION_DENIED.
    pub const PERMISSION_DENIED: Self = Self(7);
    /// RESOURCE_EXHAUSTED.
    pub const RESOURCE_EXHAUSTED: Self = Self(8);
    /// FAILED_PRECONDITION.
    pub const FAILED_PRECONDITION: Self = Self(9);
    /// ABORTED.
    pub const ABORTED: Self = Self(10);
    /// OUT_OF_RANGE.
    pub const OUT_OF_RANGE: Self = Self(11);
    /// UNIMPLEMENTED.
    pub const UNIMPLEMENTED: Self = Self(12);
    /// INTERNAL.
    pub const INTERNAL: Self = Self(13);
    /// UNAVAILABLE: the session was lost.
    pub const UNAVAILABLE: Self = Self(14);
    /// DATA_LOSS.
    pub const DATA_LOSS: Self = Self(15);
    /// UNAUTHENTICATED, the largest status.
    pub const UNAUTHENTICATED: Self = Self(16);
}
