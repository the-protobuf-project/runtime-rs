//! The ACK statuses of spec section 3.3 and what they mean to a call.

use super::counter::Counter;
use crate::error::Status;

// The final statuses of an ACK (spec section 3.3).
pub(super) const ACK_OK: u8 = 0;
pub(super) const ACK_BUSY: u8 = 1;
pub(super) const ACK_TOO_LARGE: u8 = 2;
pub(super) const ACK_UNKNOWN_ID: u8 = 3;
pub(super) const ACK_UNSUPPORTED: u8 = 4;
pub(super) const ACK_NOT_OPEN: u8 = 5;
pub(super) const ACK_NO_HANDLER: u8 = 6;
pub(super) const ACK_MALFORMED: u8 = 7;
/// The status of a SECURE message whose Noise read or X25519 check failed (spec section 10.3).
pub(super) const ACK_AUTH: u8 = 8;

/// The outcome of a message whose session was lost. Every other outcome is the
/// ACK status that ended it.
pub(super) const OUTCOME_LOST: i32 = -1;

/// Maps the outcome of a message to the status of its completion (spec 7.5).
pub(super) fn completion_status(outcome: i32) -> Status {
    match outcome {
        0 => Status::OK,
        1 => Status::RESOURCE_EXHAUSTED,
        2 | 7 => Status::INVALID_ARGUMENT,
        3 | 4 | 6 => Status::UNIMPLEMENTED,
        5 => Status::FAILED_PRECONDITION,
        OUTCOME_LOST => Status::UNAVAILABLE,
        _ => Status::INTERNAL,
    }
}

/// The counter of a refusing ACK status; `status` is not OK.
pub(super) fn refused_counter(status: u8) -> Counter {
    match status {
        ACK_BUSY => Counter::RefusedBusy,
        ACK_TOO_LARGE => Counter::RefusedTooLarge,
        ACK_UNKNOWN_ID => Counter::RefusedUnknownId,
        ACK_UNSUPPORTED => Counter::RefusedUnsupported,
        ACK_NOT_OPEN => Counter::RefusedNotOpen,
        ACK_NO_HANDLER => Counter::RefusedNoHandler,
        _ => Counter::RefusedMalformed,
    }
}
