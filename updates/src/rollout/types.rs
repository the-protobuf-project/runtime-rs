//! The inputs and the answer of a decision.

use std::fmt;

use crate::{Manifest, Version};

/// A device as the program knows it. Facts from the device only ever hold an offer back.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Device {
    /// The name in the program, 1 to 64 bytes; it must not change.
    pub id: String,
    /// The product id.
    pub product: [u8; 16],
    /// The hardware revision, 0 to 31.
    pub hardware: i32,
    /// The version that runs.
    pub running: Version,
    /// The lowest security version that the device takes.
    pub security_version: u32,
    /// The audience id.
    pub audience: [u8; 16],
    /// Up to 8, from the program's own list and never from the device.
    pub groups: Vec<String>,
    /// The attempts for this release that failed or rolled back.
    pub failures: u32,
    /// The time of the last, UTC seconds.
    pub last_failure: i64,
}

/// What the policy needs of a release.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Release {
    /// The name in the catalog, 1 to 32 bytes.
    pub id: String,
    /// The manifest.
    pub manifest: Manifest,
    /// The publisher took it back.
    pub withdrawn: bool,
}

/// Opens the release for a share of the devices at a time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stage {
    /// UTC seconds, rising from stage to stage.
    pub at: i64,
    /// Of 10000: 100 is one percent; it never falls.
    pub share: i32,
}

/// Met when at least `min_sample` attempts ended and more than `max_failures` of 10000 of them failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rule {
    /// At least 1.
    pub min_sample: u32,
    /// Of 10000; 10000 is never met.
    pub max_failures: i32,
}

/// What the operator wants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    /// Changes which devices come first; empty is the id of the release.
    pub salt: String,
    /// Always offered the release, whatever the stages say.
    pub test_groups: Vec<String>,
    /// When not empty, nobody else is offered it.
    pub only_groups: Vec<String>,
    /// Never offered it.
    pub deny_groups: Vec<String>,
    /// Up to 8; with none, only the test groups are offered the release.
    pub stages: Vec<Stage>,
    /// Holds every offer back.
    pub paused: bool,
    /// Failed attempts for each device, 1 to 10.
    pub max_attempts: i32,
    /// Seconds after each failure, up to 30 days.
    pub retry_backoff: i64,
    /// Met: hold back while it is met.
    pub pause: Rule,
    /// Met: hold back, and advise to withdraw the release.
    pub stop: Rule,
}

/// Counts the attempts of this release that ended, and those that failed or rolled back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fleet {
    /// The attempts that ended.
    pub ended: u32,
    /// Of them, those that failed or rolled back.
    pub failed: u32,
}

/// Everything that a decision depends on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input {
    /// The device.
    pub device: Device,
    /// The release.
    pub release: Release,
    /// The policy.
    pub policy: Policy,
    /// The counts.
    pub fleet: Fleet,
    /// UTC seconds.
    pub now: i64,
}

/// The answer, with its reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decision {
    /// Whether the device is offered the release.
    pub offer: bool,
    /// The rule that decided.
    pub reason: Reason,
    /// Of the device, 0 to 9999.
    pub bucket: i32,
    /// When the answer can change by itself, UTC seconds; 0: only when an input changes.
    pub next: i64,
    /// The stop rule is met: withdraw the release.
    pub suggest_stop: bool,
}

macro_rules! reasons {
    ($($(#[$d:meta])* $c:ident = $t:literal,)*) => {
        /// The rule that decided, in the order in which the rules are tried.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum Reason { $($(#[$d])* $c,)* }

        impl Reason {
            /// The name in the vectors, the same in every language.
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$c => $t,)* }
            }
        }
    };
}

reasons! {
    /// A limit of an input is broken.
    InvalidPolicy = "HOLD_INVALID_POLICY",
    /// The publisher took the release back.
    Withdrawn = "HOLD_WITHDRAWN",
    /// Another product, hardware or audience, or too low a security version.
    NotApplicable = "HOLD_NOT_APPLICABLE",
    /// The device runs this version or a newer one.
    AlreadyCurrent = "HOLD_ALREADY_CURRENT",
    /// The device must take another release first.
    NeedsIntermediate = "HOLD_NEEDS_INTERMEDIATE",
    /// In a group that is never offered it.
    DeniedGroup = "HOLD_DENIED_GROUP",
    /// Not in one of the only groups.
    NotInAudience = "HOLD_NOT_IN_AUDIENCE",
    /// Failed too often on this device.
    AttemptsExhausted = "HOLD_ATTEMPTS_EXHAUSTED",
    /// Too soon after a failure.
    Backoff = "HOLD_BACKOFF",
    /// The operator paused the rollout.
    Paused = "HOLD_PAUSED",
    /// The stop rule is met.
    StoppedByFailureRate = "HOLD_STOPPED_BY_FAILURE_RATE",
    /// The pause rule is met.
    PausedByFailureRate = "HOLD_PAUSED_BY_FAILURE_RATE",
    /// In a test group.
    TestGroup = "OFFER_TEST_GROUP",
    /// No stage is open yet.
    NotOpen = "HOLD_NOT_OPEN",
    /// In the share of the stage.
    InStage = "OFFER_IN_STAGE",
    /// Outside the share of the stage.
    NotInStage = "HOLD_NOT_IN_STAGE",
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
