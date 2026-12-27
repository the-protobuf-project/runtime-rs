//! The settings of a link and the facts of its transport.

use alloc::vec;
use alloc::vec::Vec;
use core::fmt;

/// The facts of the transport binding (spec section 4.2). The CRC trailer is on
/// when `integrity` or `ordered` is false; COBS framing is on when `boundaries`
/// is false. The sixth fact, connected, is the pair of calls `transport_up` and
/// `transport_down`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Facts {
    /// The unit size at the start: the whole unit with the CRC trailer on a
    /// datagram binding (at least 24), at least 20 otherwise, at most 65535.
    pub mtu: usize,
    /// Units arrive whole or not at all.
    pub boundaries: bool,
    /// A corrupt unit is not delivered.
    pub integrity: bool,
    /// A unit is never delivered after a later one.
    pub ordered: bool,
    /// While connected, every unit arrives.
    pub reliable: bool,
}

/// The settings of one link (the fields of `tpp_link_config` that a program
/// needs). A zero value of a field that says "0 = default" selects the default of
/// spec sections 6.5 and 13. Times are milliseconds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The largest packet this side receives, at least 20; 0 = 244.
    pub max_packet: usize,
    /// Channels 0..channels, 1 to 16; 0 = 4.
    pub channels: usize,
    /// The largest payload, 1 to 65535; 0 = 1024.
    pub max_message: usize,
    /// Reassembly slots, at most 255; 0 = 2.
    pub rx_slots: usize,
    /// Transmit slots, at most 255; 0 = 2.
    pub tx_slots: usize,
    /// Entries in each call table, at most 255; 0 = 4.
    pub max_calls: usize,
    /// W of spec 6.1: fragments the peer may have outstanding, at most 255; 0 = 8.
    pub frag_window: usize,
    /// The first retransmission timeout; 0 = 400, or 2000 when both sides are RELIABLE.
    pub ack_timeout_ms: usize,
    /// Retransmissions before the session is lost; 0 = 5, or 2 when both sides are RELIABLE.
    pub retries: usize,
    /// The reassembly timeout; 0 = 3000.
    pub reassembly_timeout_ms: usize,
    /// The time SETUP may take; 0 = 10000.
    pub setup_timeout_ms: usize,
    /// Entries in this side's names table, 0 to 12256.
    pub names_count: usize,
    /// d(0)..d(n): `names_count + 1` digests, or none without a table.
    pub names_digests: Vec<u32>,
    /// The digest of this side's payload schemas.
    pub schema_digest: u32,
    /// Codec ids, most preferred first, 1 to 8 of them.
    pub codecs: Vec<u8>,
    /// The stream window of spec 3.4, at most 15; 0 = no streaming.
    pub stream_window: usize,
}

impl Default for Config {
    /// Every "0 = default" field at 0, no names, schema digest 0, codec 1, no streaming.
    fn default() -> Self {
        Self {
            max_packet: 0,
            channels: 0,
            max_message: 0,
            rx_slots: 0,
            tx_slots: 0,
            max_calls: 0,
            frag_window: 0,
            ack_timeout_ms: 0,
            retries: 0,
            reassembly_timeout_ms: 0,
            setup_timeout_ms: 0,
            names_count: 0,
            names_digests: Vec::new(),
            schema_digest: 0,
            codecs: vec![1],
            stream_window: 0,
        }
    }
}

/// A setting or a fact that [`Core::new`](super::Core::new) refused, by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigError(pub &'static str);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "link: invalid argument: {}", self.0)
    }
}

impl core::error::Error for ConfigError {}
