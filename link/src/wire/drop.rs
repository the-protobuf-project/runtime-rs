//! The drop reasons of spec section 3.6.

use core::fmt;

/// Why a packet was dropped before the sequence rules ran (spec section 3.6).
///
/// The 20 reasons are in the order of the specification; [`DropReason::index`] is
/// the index of the reason's counter. A drop is counted and nothing is sent, so it
/// is a value to count and not an error to handle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DropReason {
    /// BAD_FORMAT: the two reserved bits of the control byte are not 0.
    BadFormat = 1,
    /// BAD_TYPE: the packet type is not one this build knows.
    BadType,
    /// RESERVED_FLAG: a reserved flag bit is set.
    ReservedFlag,
    /// TRUNCATED: the packet ends inside a fixed field or a varint.
    Truncated,
    /// BAD_VARINT: a varint is non-minimal, too long or out of range.
    BadVarint,
    /// BAD_FRAGMENT: a fragment that cannot belong to its message.
    BadFragment,
    /// BAD_HELLO: a HELLO whose fields are out of range.
    BadHello,
    /// CRC: the trailer does not match.
    Crc,
    /// COBS: a frame that is not valid COBS.
    Cobs,
    /// FRAME_TOO_LONG: a frame longer than Fmax.
    FrameTooLong,
    /// EMPTY_FRAME: a frame with no content.
    EmptyFrame,
    /// OVERSIZE: a packet longer than the own max_packet.
    Oversize,
    /// NOT_ESTABLISHED: a packet the state does not take.
    NotEstablished,
    /// STALE_SEQ: a sequence number that is not the next.
    StaleSeq,
    /// GAP: a fragment that skips bytes.
    Gap,
    /// NO_SLOT: a continuation with no reassembly slot.
    NoSlot,
    /// NO_CHANNEL: a channel this side does not have.
    NoChannel,
    /// UNSOLICITED_ACK: an ACK for nothing in flight.
    UnsolicitedAck,
    /// BAD_ACK: an ACK that cannot be true.
    BadAck,
    /// PROTOCOL: a packet that breaks a rule of the protocol.
    Protocol,
}

/// The names of the reasons, in the order of the counters.
const NAMES: [&str; DropReason::COUNT] = [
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
];

impl DropReason {
    /// The number of drop reasons of a build without security.
    pub const COUNT: usize = 20;

    /// The index of the counter of this reason: 0 for BAD_FORMAT to 19 for PROTOCOL.
    pub const fn index(self) -> usize {
        self as usize - 1
    }

    /// The name the vector files and the interop grammar use, for example `BAD_FORMAT`.
    pub const fn name(self) -> &'static str {
        NAMES[self.index()]
    }
}

impl fmt::Display for DropReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}
