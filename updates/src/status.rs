//! What a device says about itself and about an attempt.

use std::time::Duration;

use crate::tpp::updates::v1 as pb;
use crate::{Decision, Reason, State, Version};

/// What a device can do, a bit for each.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Capabilities(pub u32);

impl Capabilities {
    /// Goes on with an upload at an offset.
    pub const RESUME: Self = Self(1);
    /// Starts an image once on trial.
    pub const TRIAL: Self = Self(1 << 1);
    /// Goes back in a trial.
    pub const ROLL_BACK: Self = Self(1 << 2);
    /// Checks Ed25519 signatures.
    pub const ED25519: Self = Self(1 << 3);
    /// Checks ECDSA P-256 signatures.
    pub const ECDSA_P256: Self = Self(1 << 4);
    /// Takes a confirm from the updater.
    pub const CONFIRM_BY_HOST: Self = Self(1 << 5);
    /// Confirms by its own health check.
    pub const CONFIRM_BY_SELF: Self = Self(1 << 6);

    /// Whether every bit of `c` is set.
    pub fn has(self, c: Self) -> bool {
        self.0 & c.0 == c.0
    }
}

/// What a device says about itself.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Device {
    /// The product id.
    pub product: [u8; 16],
    /// The hardware revision, 0 to 31.
    pub hardware: i32,
    /// The version that runs.
    pub running: Version,
    /// The running image is not on trial.
    pub confirmed: bool,
    /// The lowest security version that it takes.
    pub security_version: u32,
    /// What it can do.
    pub capabilities: Capabilities,
    /// The largest chunk it takes.
    pub max_chunk: i32,
    /// The largest image it holds.
    pub slot_size: i64,
    /// The size that it erases at once.
    pub erase_size: i64,
}

/// What a device knows of an attempt.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AttemptStatus {
    /// The id; 0: the device has no attempt.
    pub id: u32,
    /// Where the attempt is.
    pub state: State,
    /// Why it failed or went back.
    pub reason: Reason,
    /// The bytes that the device holds.
    pub offset: u64,
    /// The bytes of the image.
    pub size: u64,
    /// The version before.
    pub from: Version,
    /// The version of the image.
    pub to: Version,
    /// The digest of the image.
    pub image_digest: [u8; 32],
    /// The security version of the image.
    pub security_version: u32,
    /// A number of the platform, for a rollback.
    pub reset_reason: i32,
}

/// The answer of [`Host::status`](crate::Host::status).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Status {
    /// The device.
    pub device: Device,
    /// The attempt.
    pub attempt: AttemptStatus,
}

/// The answer of a device to an offer or an apply.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reply {
    /// Taken or refused.
    pub decision: Decision,
    /// Why it was refused.
    pub reason: Reason,
    /// Where the attempt is.
    pub state: State,
    /// Offer: where the upload goes on.
    pub offset: u64,
    /// Offer: the bytes of each chunk.
    pub chunk_size: usize,
    /// Offer: the attempt in the way, for [`Reason::ATTEMPT_ACTIVE`].
    pub current: u32,
    /// Offer: when to ask again, for [`Reason::BUSY`] and [`Reason::BATTERY_LOW`].
    pub retry: Duration,
}

/// A number that the contract says is not negative.
pub(crate) fn unsigned(n: i64) -> u64 {
    n.max(0) as u64
}

pub(crate) fn duration(d: Option<prost_types::Duration>) -> Duration {
    d.and_then(|d| d.try_into().ok()).unwrap_or_default()
}

fn bytes<const N: usize>(b: &[u8]) -> [u8; N] {
    b.try_into().unwrap_or([0; N])
}

fn version(v: Option<pb::Version>) -> Version {
    let v = v.unwrap_or_default();
    Version::new(
        v.major as u8,
        v.minor as u8,
        v.revision as u16,
        v.build as u32,
    )
}

impl From<pb::DeviceInfo> for Device {
    fn from(d: pb::DeviceInfo) -> Self {
        Self {
            product: bytes(&d.product_id),
            hardware: d.hw_rev,
            running: version(d.running_version),
            confirmed: d.running_confirmed,
            security_version: d.security_floor as u32,
            capabilities: Capabilities(d.capabilities as u32),
            max_chunk: d.max_chunk,
            slot_size: d.slot_capacity,
            erase_size: d.erase_size,
        }
    }
}

impl From<pb::AttemptStatus> for AttemptStatus {
    fn from(a: pb::AttemptStatus) -> Self {
        Self {
            id: a.attempt_id as u32,
            state: State::of(a.state),
            reason: Reason::of(a.reason),
            offset: unsigned(a.offset),
            size: unsigned(a.size),
            from: version(a.previous_version),
            to: version(a.target_version),
            image_digest: bytes(&a.image_digest),
            security_version: a.security_version as u32,
            reset_reason: a.reset_reason,
        }
    }
}
