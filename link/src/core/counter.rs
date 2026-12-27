//! The 35 local counters of spec section 3.6.

use crate::wire::DropReason;

/// One local counter. The 20 drop reasons come first and in the order of
/// [`DropReason`], so a drop is counted with [`Counter::from_drop`]. Counters are
/// local, start at 0 and are never reset by a session loss.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Counter {
    /// BAD_FORMAT.
    BadFormat,
    /// BAD_TYPE.
    BadType,
    /// RESERVED_FLAG.
    ReservedFlag,
    /// TRUNCATED.
    Truncated,
    /// BAD_VARINT.
    BadVarint,
    /// BAD_FRAGMENT.
    BadFragment,
    /// BAD_HELLO.
    BadHello,
    /// CRC.
    Crc,
    /// COBS.
    Cobs,
    /// FRAME_TOO_LONG.
    FrameTooLong,
    /// EMPTY_FRAME.
    EmptyFrame,
    /// OVERSIZE.
    Oversize,
    /// NOT_ESTABLISHED.
    NotEstablished,
    /// STALE_SEQ.
    StaleSeq,
    /// GAP.
    Gap,
    /// NO_SLOT.
    NoSlot,
    /// NO_CHANNEL.
    NoChannel,
    /// UNSOLICITED_ACK.
    UnsolicitedAck,
    /// BAD_ACK.
    BadAck,
    /// PROTOCOL.
    Protocol,
    /// REFUSED_NOT_OPEN.
    RefusedNotOpen,
    /// REFUSED_UNKNOWN_ID.
    RefusedUnknownId,
    /// REFUSED_UNSUPPORTED.
    RefusedUnsupported,
    /// REFUSED_NO_HANDLER.
    RefusedNoHandler,
    /// REFUSED_MALFORMED.
    RefusedMalformed,
    /// REFUSED_TOO_LARGE.
    RefusedTooLarge,
    /// REFUSED_BUSY.
    RefusedBusy,
    /// HANDLER_BAD_RESULT: a handler result Link could not use.
    HandlerBadResult,
    /// PACKETS_IN.
    PacketsIn,
    /// PACKETS_OUT.
    PacketsOut,
    /// RETRANSMITS.
    Retransmits,
    /// SESSIONS_OPENED.
    SessionsOpened,
    /// SESSIONS_LOST.
    SessionsLost,
    /// WOULD_BLOCK.
    WouldBlock,
    /// CALLS_EXPIRED.
    CallsExpired,
}

/// The number of counters of a build without security.
pub const NUM_COUNTERS: usize = 35;

/// The names of the counters, as the vector files write them.
pub const COUNTER_NAMES: [&str; NUM_COUNTERS] = [
    "BAD_FORMAT",
    "BAD_TYPE",
    "RESERVED_FLAG",
    "TRUNCATED",
    "BAD_VARINT",
    "BAD_FRAGMENT",
    "BAD_HELLO",
    "CRC",
    "COBS",
    "FRAME_TOO_LONG",
    "EMPTY_FRAME",
    "OVERSIZE",
    "NOT_ESTABLISHED",
    "STALE_SEQ",
    "GAP",
    "NO_SLOT",
    "NO_CHANNEL",
    "UNSOLICITED_ACK",
    "BAD_ACK",
    "PROTOCOL",
    "REFUSED_NOT_OPEN",
    "REFUSED_UNKNOWN_ID",
    "REFUSED_UNSUPPORTED",
    "REFUSED_NO_HANDLER",
    "REFUSED_MALFORMED",
    "REFUSED_TOO_LARGE",
    "REFUSED_BUSY",
    "HANDLER_BAD_RESULT",
    "PACKETS_IN",
    "PACKETS_OUT",
    "RETRANSMITS",
    "SESSIONS_OPENED",
    "SESSIONS_LOST",
    "WOULD_BLOCK",
    "CALLS_EXPIRED",
];

impl Counter {
    /// The counter of a drop reason.
    pub const fn from_drop(d: DropReason) -> Self {
        Self::ALL[d.index()]
    }

    /// The name of the counter as the vector files write it.
    pub const fn name(self) -> &'static str {
        COUNTER_NAMES[self as usize]
    }

    /// The counter with this name in the vector files.
    pub fn from_name(name: &str) -> Option<Self> {
        let i = COUNTER_NAMES.iter().position(|n| *n == name)?;
        Some(Self::ALL[i])
    }

    /// Every counter, in order.
    pub const ALL: [Self; NUM_COUNTERS] = [
        Self::BadFormat,
        Self::BadType,
        Self::ReservedFlag,
        Self::Truncated,
        Self::BadVarint,
        Self::BadFragment,
        Self::BadHello,
        Self::Crc,
        Self::Cobs,
        Self::FrameTooLong,
        Self::EmptyFrame,
        Self::Oversize,
        Self::NotEstablished,
        Self::StaleSeq,
        Self::Gap,
        Self::NoSlot,
        Self::NoChannel,
        Self::UnsolicitedAck,
        Self::BadAck,
        Self::Protocol,
        Self::RefusedNotOpen,
        Self::RefusedUnknownId,
        Self::RefusedUnsupported,
        Self::RefusedNoHandler,
        Self::RefusedMalformed,
        Self::RefusedTooLarge,
        Self::RefusedBusy,
        Self::HandlerBadResult,
        Self::PacketsIn,
        Self::PacketsOut,
        Self::Retransmits,
        Self::SessionsOpened,
        Self::SessionsLost,
        Self::WouldBlock,
        Self::CallsExpired,
    ];
}
