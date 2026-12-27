//! The small types of the session: states, sides, causes of a loss, peer facts.

/// The state of the session (spec section 8.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// No transport. A local close reports CLOSED at once.
    Closed,
    /// The transport is up; HELLOs are exchanged.
    Hello,
    /// Both sides echoed each other's nonce; SETUP is exchanged.
    Established,
    /// Both SETUPs are done; messages flow.
    Open,
}

impl State {
    /// The state as the vector files write it, for example `OPEN`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Closed => "CLOSED",
            Self::Hello => "HELLO",
            Self::Established => "ESTABLISHED",
            Self::Open => "OPEN",
        }
    }
}

/// Which table of open calls an operation names (spec section 7.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    /// The calls this side issued; it sends ITEMs and consumes RITEMs.
    Caller,
    /// The calls this side serves; it consumes ITEMs and sends RITEMs.
    Callee,
}

/// Why a session was lost (spec section 8.7). A local close has none: the
/// application asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum LostCause {
    /// The retransmission budget of a message ran out.
    Retries = 1,
    /// The peer sent CLOSE.
    CloseReceived,
    /// The peer started again with a new nonce.
    PeerRestart,
    /// The transport went down.
    TransportDown,
    /// SETUP did not finish in time.
    SetupTimeout,
    /// The unit size fell below the packet size of a message in flight.
    Mtu,
    /// The send counter was used up, or the crypto interface failed when a packet was sealed.
    Security,
}

impl LostCause {
    /// The cause as the vector files write it, for example `RETRIES`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Retries => "RETRIES",
            Self::CloseReceived => "CLOSE_RECEIVED",
            Self::PeerRestart => "PEER_RESTART",
            Self::TransportDown => "TRANSPORT_DOWN",
            Self::SetupTimeout => "SETUP_TIMEOUT",
            Self::Mtu => "MTU",
            Self::Security => "SECURITY",
        }
    }

    /// The cause with this number (the argument of a SESSION_LOST event).
    pub const fn from_number(n: i32) -> Option<Self> {
        Some(match n {
            1 => Self::Retries,
            2 => Self::CloseReceived,
            3 => Self::PeerRestart,
            4 => Self::TransportDown,
            5 => Self::SetupTimeout,
            6 => Self::Mtu,
            7 => Self::Security,
            _ => return None,
        })
    }
}

/// What the core knows about the peer (`tpp_link_peer_info`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerInfo {
    /// The state of the session.
    pub state: State,
    /// The agreed link version, 0 if none.
    pub version: u8,
    /// The peer's `max_packet`.
    pub max_packet: usize,
    /// The peer's `max_message`.
    pub max_message: usize,
    /// The peer's `frag_window`.
    pub frag_window: usize,
    /// Usable ids are `32..32 + agreed_names`; 0 when the names differ.
    pub agreed_names: usize,
    /// The schema digests are equal.
    pub schemas_equal: bool,
    /// The codec id used for sending, if any.
    pub tx_codec: Option<u8>,
    /// The codec id used for receiving, if any.
    pub rx_codec: Option<u8>,
    /// The peer's stream window, 0 = no streaming.
    pub stream_window: usize,
    /// Both sides have a stream window of 1 or more.
    pub streaming_used: bool,
}
