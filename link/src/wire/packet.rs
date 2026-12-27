//! The packets of Link: HELLO, DATA and ACK (spec sections 3.1 to 3.4).

/// The type of a packet (spec section 3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketType {
    /// A HELLO.
    Hello = 0,
    /// A DATA packet.
    Data = 1,
    /// An ACK.
    Ack = 2,
    /// A SEALED packet; it exists only in a build with security.
    Sealed = 3,
}

impl PacketType {
    /// The type in bits 5 and 4 of the control byte `c`.
    pub const fn of(c: u8) -> Self {
        match (c >> 4) & 3 {
            0 => Self::Hello,
            1 => Self::Data,
            2 => Self::Ack,
            _ => Self::Sealed,
        }
    }
}

/// The size of a v1 HELLO.
pub const HELLO_SIZE: usize = 18;
/// The fixed part of a DATA and of an ACK packet.
pub const FIXED_SIZE: usize = 3;
/// The largest fragment offset and progress offset.
pub const MAX_OFFSET: usize = 65534;
/// The largest `total_len` of a fragmented message.
pub const MAX_TOTAL_LEN: usize = 65535;
/// The largest `names_count` of a HELLO.
pub const MAX_NAMES: u16 = 12256;
/// The smallest `max_packet` of a HELLO.
pub const MIN_MAX_PACKET: u16 = 20;

/// A HELLO packet of 18 bytes or more (spec section 3.4).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Hello {
    /// Flag E: I have seen my own nonce echoed.
    pub echo: bool,
    /// The versions: lowest in the low nibble, highest in the high one.
    pub versions: u8,
    /// The sender's nonce.
    pub my_nonce: u32,
    /// The nonce of the peer as the sender last saw it, or 0.
    pub echo_nonce: u32,
    /// The largest packet the sender can receive.
    pub max_packet: u16,
    /// The largest payload the sender accepts.
    pub max_message: u16,
    /// The fragments the sender lets the peer have outstanding.
    pub frag_window: u8,
    /// Bit 0 RELIABLE, bit 1 SECURE, bits 7 to 4 the stream window.
    pub capabilities: u8,
    /// The entries in the sender's names table.
    pub names_count: u16,
}

/// A DATA packet (spec section 3.2). `body` holds the message header and the
/// payload bytes of the packet, which [`parse_header`](super::parse_header) splits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Data<'a> {
    /// A fragment of a larger message.
    pub frag: bool,
    /// An acknowledged message.
    pub ack_req: bool,
    /// The channel, 0..=15.
    pub channel: u8,
    /// The kind nibble; on channel 0 the control opcode.
    pub kind: u8,
    /// The sequence number.
    pub seq: u8,
    /// The fragment offset; meaningful only when `frag`.
    pub offset: usize,
    /// The length of the whole message; meaningful only when `frag` and `offset` is 0.
    pub total_len: usize,
    /// The header and payload bytes.
    pub body: &'a [u8],
}

/// An ACK packet (spec section 3.3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Ack {
    /// A progress ACK rather than a final one.
    pub progress: bool,
    /// The channel, 0..=15.
    pub channel: u8,
    /// The final status 0..=15; 0 in a progress ACK.
    pub status: u8,
    /// The sequence number acknowledged.
    pub seq: u8,
    /// The payload bytes received in order, in a progress ACK.
    pub offset: usize,
}

/// A parsed packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Packet<'a> {
    /// A HELLO.
    Hello(Hello),
    /// A DATA packet; its body aliases the input of [`parse`](super::parse).
    Data(Data<'a>),
    /// An ACK.
    Ack(Ack),
}
