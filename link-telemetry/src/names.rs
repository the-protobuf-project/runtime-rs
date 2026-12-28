//! The fixed names of the adapter: events, outcomes and statuses.

use link::core::TraceCode;
use telemetry::Outcome;

/// The Link status (spec section 7.5) as the telemetry outcome; the same map as the Go adapter.
pub fn outcome(status: u8) -> Outcome {
    match status {
        0 => Outcome::Ok,
        1 => Outcome::Cancelled,
        3 => Outcome::Invalid,
        4 => Outcome::Timeout,
        5 => Outcome::NotFound,
        6 => Outcome::Conflict,
        12 => Outcome::Unsupported,
        14 => Outcome::Closed,
        _ => Outcome::Error,
    }
}

/// The name of a status, for `link.status`.
pub fn status_name(status: u8) -> &'static str {
    const NAMES: [&str; 17] = [
        "OK",
        "CANCELLED",
        "UNKNOWN",
        "INVALID_ARGUMENT",
        "DEADLINE_EXCEEDED",
        "NOT_FOUND",
        "ALREADY_EXISTS",
        "PERMISSION_DENIED",
        "RESOURCE_EXHAUSTED",
        "FAILED_PRECONDITION",
        "ABORTED",
        "OUT_OF_RANGE",
        "UNIMPLEMENTED",
        "INTERNAL",
        "UNAVAILABLE",
        "DATA_LOSS",
        "UNAUTHENTICATED",
    ];
    NAMES.get(usize::from(status)).copied().unwrap_or("UNKNOWN")
}

/// The span event for a moment, and the lower-case name of its `link.t.NAME_us` attribute;
/// `None` for a code that is not a moment of a call. `reply` says the event is about the REPLY
/// message and not the REQUEST (or the PUBLISH).
pub fn moment(code: TraceCode, reply: bool) -> Option<&'static str> {
    Some(match (code, reply) {
        (TraceCode::FirstOut, true) => "reply_first_out",
        (TraceCode::Retx, true) => "reply_retx",
        (TraceCode::Acked, true) => "reply_acked",
        (TraceCode::In, true) => "reply_in",
        (c, _) => return plain(c),
    })
}

fn plain(code: TraceCode) -> Option<&'static str> {
    Some(match code {
        TraceCode::FirstOut => "first_out",
        TraceCode::Retx => "retx",
        TraceCode::Acked => "acked",
        TraceCode::In => "in",
        TraceCode::HandlerBegin => "handler_begin",
        TraceCode::HandlerEnd => "handler_end",
        TraceCode::ReplyQueued => "reply_queued",
        _ => return None,
    })
}
