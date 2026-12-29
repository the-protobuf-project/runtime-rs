//! Where an attempt is, what a device decided, and how a run ended.

use std::fmt;

use crate::number::numbers;

numbers! {
/// Where an attempt is on the device. Confirmed, rolled back and failed end an attempt.
State {
    /// Not told.
    UNKNOWN = 0 "unknown",
    /// The device has no attempt.
    IDLE = 1 "idle",
    /// The offer was taken; no byte yet.
    OFFERED = 2 "offered",
    /// Bytes come in.
    DOWNLOADING = 3 "downloading",
    /// Every byte is there; the device reads them back.
    VERIFYING = 4 "verifying",
    /// Verified; waits for the apply.
    READY = 5 "ready",
    /// About to restart into the new image.
    SWITCHING = 6 "switching",
    /// The new image runs and is not confirmed.
    TRIAL = 7 "trial",
    /// The new image is permanent.
    CONFIRMED = 8 "confirmed",
    /// The old image runs again.
    ROLLED_BACK = 9 "rolled back",
    /// The attempt ended before the restart.
    FAILED = 10 "failed",
}
}

impl State {
    /// Whether an attempt in this state is over.
    pub fn ended(self) -> bool {
        matches!(self, Self::CONFIRMED | Self::ROLLED_BACK | Self::FAILED)
    }
}

numbers! {
/// The answer of a device to an offer or an apply.
Decision {
    /// Not told.
    UNKNOWN = 0 "unknown",
    /// Taken.
    ACCEPTED = 1 "accepted",
    /// The same attempt was taken before; nothing new starts.
    ALREADY_ACCEPTED = 2 "already accepted",
    /// Refused; the reason says why.
    REFUSED = 3 "refused",
}
}

/// How a run ended for the updater. Each number is the one that the C host gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Outcome {
    /// The new image is permanent.
    Confirmed = 1,
    /// The old image runs again.
    RolledBack = 2,
    /// The attempt ended before the restart.
    Failed = 3,
    /// [`Host::cancel`](crate::Host::cancel) ended it.
    Cancelled = 4,
    /// Three uploads in a row gained no byte.
    Stalled = 5,
    /// The device did not answer within the limits of the run.
    Unreachable = 6,
    /// The device refused the offer.
    Refused = 7,
    /// The device no longer knows the attempt.
    Lost = 8,
    /// Another attempt is active on the device; it was not touched.
    Foreign = 9,
    /// Sent and verified, and the run was asked not to apply it.
    Ready = 10,
    /// On trial, and the run was asked to leave it there.
    Trial = 11,
    /// The device has no updates service, or its link no streaming.
    Unsupported = 12,
}

impl Outcome {
    /// The number of the outcome.
    pub fn code(self) -> u8 {
        self as u8
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Confirmed => "confirmed",
            Self::RolledBack => "rolled back",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Stalled => "stalled",
            Self::Unreachable => "unreachable",
            Self::Refused => "refused",
            Self::Lost => "lost",
            Self::Foreign => "foreign",
            Self::Ready => "ready",
            Self::Trial => "trial",
            Self::Unsupported => "unsupported",
        })
    }
}
