//! The byte layer of Link: pure functions on byte slices, with no state beyond
//! the stream splitter, no clock and no I/O.
//!
//! It holds the CRC-32 trailer (spec section 4.3), COBS framing and the stream
//! splitter (4.4), varints, the packets HELLO, DATA and ACK (3.2 to 3.5) and the
//! message headers of every kind (7.1). Every parser reports the drop reason of
//! spec section 3.6 instead of an error and never panics on any input. The engine
//! above it owns the rules that need state, such as sequence numbers, slots and
//! sessions.
//!
//! ```
//! use link::wire::{parse, Packet};
//!
//! // A DATA packet: control byte 0x10, channel 1 and kind 0, sequence 7, a body.
//! let unit = [0x10, 0x10, 0x07, 0xAA];
//! match parse(&unit) {
//!     Ok(Packet::Data(d)) => assert_eq!((d.channel, d.seq, d.body), (1, 7, &[0xAA][..])),
//!     other => panic!("{other:?}"),
//! }
//! // A drop is a reason to count, not an error to handle.
//! assert!(parse(&[0xFF]).is_err());
//! ```

mod build;
mod cobs;
mod crc;
mod drop;
mod header;
mod packet;
mod parse;
mod splitter;
mod varint;

pub use build::{append_ack, append_data, append_hello};
pub use cobs::{CobsError, append_cobs, append_frame, decode_cobs, encoded_size};
pub use crc::{TRAILER_SIZE, append_trailer, check_trailer, checksum, crc32, prefix};
pub use drop::DropReason;
pub use header::{
    Header, MAX_CALL_ID, MAX_DEADLINE_MS, MAX_ID, append_header, has_no_payload, kind, parse_header,
};
pub use packet::{
    Ack, Data, FIXED_SIZE, HELLO_SIZE, Hello, MAX_NAMES, MAX_OFFSET, MAX_TOTAL_LEN, MIN_MAX_PACKET,
    Packet, PacketType,
};
pub use parse::parse;
pub use splitter::Splitter;
pub use varint::{VarintError, append_varint, read_varint};
