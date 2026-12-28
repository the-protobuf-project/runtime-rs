//! Call tracing, level 1: the events of one link (feature `trace`).
//!
//! The design is in the Link repository: `docs/tracing.md` and `docs/tracing-events.md`. One
//! hook ([`Listener::on_trace`](super::Listener::on_trace)) gets a stream of typed events, each a
//! plain `Copy` value that holds no payload byte, no key and no text. Nothing here changes a
//! byte on the wire. With the feature off none of this exists and no site of the core is code.

/// The version of the event list (`trace_version` of the design): a consumer ignores a code it
/// does not know.
pub const TRACE_VERSION: u32 = 1;

/// One event of the list of tracing-events.md section 2. The numbers are those of the design and
/// of the Kotlin runtime, and are stable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum TraceCode {
    /// No event: the value of an event that was never filled.
    #[default]
    None = 0,
    /// The state became OPEN; `aux` is the number of agreed ids. Group SESSION.
    SessionOpen = 1,
    /// The session was lost, after the completions of everything in flight; `aux` is the cause
    /// (1 to 7, see [`LostCause`](super::LostCause)). Not given for a local close. Group SESSION.
    SessionLost = 2,
    /// A call, a publish or a stream message was accepted by the sender; `aux` is the deadline
    /// of a REQUEST.
    Start = 3,
    /// The first packet of a message was taken; `seq` is known now, `size` is that packet.
    FirstOut = 4,
    /// A packet of a message was taken again after a retransmission timer or a BUSY resend;
    /// `aux` counts the retries of the message.
    Retx = 5,
    /// A final ACK of an own message arrived; `status` is its ACK status.
    Acked = 6,
    /// A whole message arrived and was admitted, before delivery; for a REPLY `status` is its
    /// call status.
    In = 7,
    /// The handler of a REQUEST, a PUBLISH or an item starts.
    HandlerBegin = 8,
    /// The handler returns; `status` is its result.
    HandlerEnd = 9,
    /// The reply of the callee was accepted; `status` is the call status, `size` its bytes.
    ReplyQueued = 10,
    /// The call or message is finished at this end; `status` is the Link status of spec 7.5,
    /// `aux` the retransmissions of the message.
    Done = 11,
    /// A unit was handed to the transport; `size` is its bytes, `aux` the fragment offset.
    PktOut = 12,
    /// A unit was received and parsed; the fields are those of [`TraceCode::PktOut`].
    PktIn = 13,
    /// A received unit was dropped; `aux` is the index of its drop reason, `size` its bytes.
    PktDrop = 14,
}

impl TraceCode {
    /// The number of the event.
    pub const fn number(self) -> u8 {
        self as u8
    }

    /// The event with this number, or none for a number the list does not have.
    pub const fn from_number(n: u8) -> Option<Self> {
        Some(match n {
            0 => Self::None,
            1 => Self::SessionOpen,
            2 => Self::SessionLost,
            3 => Self::Start,
            4 => Self::FirstOut,
            5 => Self::Retx,
            6 => Self::Acked,
            7 => Self::In,
            8 => Self::HandlerBegin,
            9 => Self::HandlerEnd,
            10 => Self::ReplyQueued,
            11 => Self::Done,
            12 => Self::PktOut,
            13 => Self::PktIn,
            14 => Self::PktDrop,
            _ => return None,
        })
    }

    /// The name of the design, for example `FIRST_OUT`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::SessionOpen => "SESSION_OPEN",
            Self::SessionLost => "SESSION_LOST",
            Self::Start => "START",
            Self::FirstOut => "FIRST_OUT",
            Self::Retx => "RETX",
            Self::Acked => "ACKED",
            Self::In => "IN",
            Self::HandlerBegin => "HANDLER_BEGIN",
            Self::HandlerEnd => "HANDLER_END",
            Self::ReplyQueued => "REPLY_QUEUED",
            Self::Done => "DONE",
            Self::PktOut => "PKT_OUT",
            Self::PktIn => "PKT_IN",
            Self::PktDrop => "PKT_DROP",
        }
    }
}

/// The groups of events a hook asks for, as bits of the mask of
/// [`Listener::trace_mask`](super::Listener::trace_mask). The bits are those of the Kotlin runtime.
#[derive(Clone, Copy, Debug)]
pub struct TraceMask;

impl TraceMask {
    /// SESSION_OPEN and SESSION_LOST.
    pub const SESSION: u8 = 1;
    /// The events of the kinds PUBLISH, REQUEST, REPLY and CANCEL.
    pub const CALLS: u8 = 2;
    /// The events of the kinds ITEM, END, RITEM, GRANT and RGRANT: a thousand a call is possible.
    pub const ITEMS: u8 = 4;
    /// PKT_OUT, PKT_IN and PKT_DROP.
    pub const PACKETS: u8 = 8;
    /// The default of a hook that gives a mask: the session and the calls.
    pub const DEFAULT: u8 = Self::SESSION | Self::CALLS;
    /// Every group.
    pub const ALL: u8 = Self::SESSION | Self::CALLS | Self::ITEMS | Self::PACKETS;
}

/// One trace event (tracing-events.md section 1): a value of a few words, valid as a copy for as
/// long as the hook wants it. A field that does not apply to the code is 0. No field points to
/// data of the core, and none holds a payload byte, a key or a text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TraceEvent {
    /// Which event.
    pub code: TraceCode,
    /// The number of the event on this link, +1 for each event that passed the mask: a gap at
    /// the consumer is the number of events it lost.
    pub n: u32,
    /// The time the core was given for the entry point (spec 1); the events of one entry point
    /// share it.
    pub now_ms: u64,
    /// A monotonic nanosecond stamp set by the layer that has a clock (the program layer); 0 in
    /// the bare core.
    pub at_ns: i64,
    /// My nonce: with `peer_nonce` the key of the session.
    pub my_nonce: u32,
    /// The peer's nonce, 0 before it is known.
    pub peer_nonce: u32,
    /// 0: this end issued the call or message, 1: the peer did (this end serves or receives it).
    pub side: u8,
    /// The channel; 0 for a session event.
    pub channel: u8,
    /// The kind nibble of spec 7.1 (0 PUBLISH, 1 REQUEST, 2 REPLY, 3 CANCEL, 4 ITEM, 5 END,
    /// 6 RITEM, 7 GRANT, 8 RGRANT).
    pub kind: u8,
    /// The method or topic id where the message header has one (REQUEST, PUBLISH), else 0.
    pub id: u16,
    /// The call id, 0 for a publish.
    pub call_id: u16,
    /// The sequence number once the first packet is taken, else 0. A 0 does not say "not yet":
    /// the first message of a channel has seq 0 as well.
    pub seq: u8,
    /// True in the acknowledged sequence space (spec 5.2).
    pub ack_req: bool,
    /// By code: an ACK status, a Link status, or a handler result.
    pub status: u8,
    /// Payload bytes of a message, or bytes of a unit or a packet, by code.
    pub size: u32,
    /// By code, see [`TraceCode`].
    pub aux: u32,
    /// Packet events: the packet type (0 HELLO, 1 DATA, 2 ACK, 3 SEALED).
    pub ptype: u8,
    /// Packet events: the flag nibble of the control byte.
    pub pflags: u8,
}

impl TraceEvent {
    /// The group of this event, as a bit of [`TraceMask`].
    pub const fn group(&self) -> u8 {
        group_of(self.code, self.kind)
    }
}

/// The group of an event: its code, and for a message event its kind.
pub(super) const fn group_of(code: TraceCode, kind: u8) -> u8 {
    match code {
        TraceCode::SessionOpen | TraceCode::SessionLost => TraceMask::SESSION,
        TraceCode::PktOut | TraceCode::PktIn | TraceCode::PktDrop => TraceMask::PACKETS,
        _ if kind <= 3 => TraceMask::CALLS,
        _ => TraceMask::ITEMS,
    }
}
