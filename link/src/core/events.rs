//! What the core reports to the application: events, messages, requests,
//! items and completions.

use crate::error::Status;

/// An event of a session or of the flow (spec section 8.7). The numbers are those
/// of `TPP_LINK_EV_*` in the C contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum EventCode {
    /// OPEN. Arg: the agreed id count.
    Open = 1,
    /// SESSION_LOST. Arg: a [`LostCause`](super::LostCause) number.
    Lost,
    /// CAN_SEND: something was freed after a WOULD_BLOCK. No argument.
    CanSend,
    /// NAMES_DIFFER: no application id is usable.
    NamesDiffer,
    /// SCHEMAS_DIFFER: the schema digests differ.
    SchemasDiffer,
    /// INCOMPATIBLE_VERSION: no common link version, once per peer nonce.
    Incompatible,
    /// NO_COMMON_CODEC: no common codec.
    NoCodec,
    /// ESTABLISHED_NOT_OPEN: ESTABLISHED, never OPEN. Arg: the refused status.
    NotOpen,
    /// CALL_CANCELLED. Arg: the call id of a served call the caller cancelled.
    CallCancelled,
    /// CALL_EXPIRED. Arg: the call id of a served call whose deadline passed.
    CallExpired,
    /// REQUEST_END. Arg: the call id whose request stream ended.
    RequestEnd,
    /// STREAM_FAILED. Arg: the call id; arg2: the status of spec 7.5.
    StreamFailed,
    /// SECURITY_REFUSED: the handshake was refused, given or received, or did not start. Arg:
    /// the ACK status (spec section 8.6). Only a required side reports it.
    SecurityRefused,
    /// SECURITY_DIFFERS: this side is required and the peer's SECURE bit is 0 (spec section
    /// 8.2 step 3). No argument. Only a required side reports it.
    SecurityDiffers,
}

impl EventCode {
    /// The event as the vector files write it, for example `SESSION_LOST`.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Open => "OPEN",
            Self::Lost => "SESSION_LOST",
            Self::CanSend => "CAN_SEND",
            Self::NamesDiffer => "NAMES_DIFFER",
            Self::SchemasDiffer => "SCHEMAS_DIFFER",
            Self::Incompatible => "INCOMPATIBLE_VERSION",
            Self::NoCodec => "NO_COMMON_CODEC",
            Self::NotOpen => "ESTABLISHED_NOT_OPEN",
            Self::CallCancelled => "CALL_CANCELLED",
            Self::CallExpired => "CALL_EXPIRED",
            Self::RequestEnd => "REQUEST_END",
            Self::StreamFailed => "STREAM_FAILED",
            Self::SecurityRefused => "SECURITY_REFUSED",
            Self::SecurityDiffers => "SECURITY_DIFFERS",
        }
    }
}

/// One event with its arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Event {
    /// Which event.
    pub code: EventCode,
    /// The first argument; see [`EventCode`].
    pub arg: i32,
    /// The second argument; see [`EventCode`].
    pub arg2: i32,
}

/// A publish that arrived. The payload is valid until the handler returns.
#[derive(Clone, Copy, Debug)]
pub struct Message<'a> {
    /// The channel it arrived on.
    pub channel: usize,
    /// The topic id.
    pub id: u32,
    /// The publish was acknowledged.
    pub acknowledged: bool,
    /// The payload.
    pub payload: &'a [u8],
}

/// A call that arrived. The payload is valid until the handler returns.
#[derive(Clone, Copy, Debug)]
pub struct Request<'a> {
    /// The channel it arrived on.
    pub channel: usize,
    /// The method id.
    pub id: u32,
    /// The call id to reply to.
    pub call_id: u32,
    /// The relative deadline field of the REQUEST, as it arrived.
    pub deadline_ms: u32,
    /// The request.
    pub payload: &'a [u8],
}

/// An ITEM (at the callee) or an RITEM (at the caller) of a streaming call. The
/// payload is valid until the handler returns. The item counts as consumed only
/// when the application calls `consume`.
#[derive(Clone, Copy, Debug)]
pub struct Item<'a> {
    /// The channel it arrived on.
    pub channel: usize,
    /// The call it belongs to.
    pub call_id: u32,
    /// False: an ITEM of the request stream; true: an RITEM.
    pub reply: bool,
    /// The payload.
    pub payload: &'a [u8],
}

/// The end of a call, of an acknowledged publish or of a ping (spec section 7.5).
/// The payload is valid until `on_result` returns.
#[derive(Clone, Copy, Debug)]
pub struct Completion<'a> {
    /// The call id; 0 for an acknowledged publish and for a ping.
    pub call_id: u32,
    /// The channel; 0 for a ping.
    pub channel: usize,
    /// How it ended.
    pub status: Status,
    /// The response, or the detail of a failed call.
    pub payload: &'a [u8],
}
