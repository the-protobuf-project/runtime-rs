//! Which devices are offered a release, and when: a test group first, then a growing share, with a
//! pause and a stop when too many fail.
//!
//! [`decide`] is a function of its input alone. It keeps nothing: your program holds the devices,
//! the groups and the counts.

mod limits;
mod types;

pub use types::{Decision, Device, Fleet, Input, Policy, Reason, Release, Rule, Stage};

use ring::digest::{SHA256, digest};

/// The whole of the devices, and the number of buckets.
const ALL: i32 = 10_000;

/// The place of a device in the rollout, 0 to 9999: the first 8 bytes of SHA-256(salt, a zero byte,
/// id) as a big endian number, modulo 10000.
pub fn bucket(salt: &str, id: &str) -> i32 {
    let sum = digest(&SHA256, &[salt.as_bytes(), &[0], id.as_bytes()].concat());
    let first = std::array::from_fn(|i| sum.as_ref()[i]);
    (u64::from_be_bytes(first) % ALL as u64) as i32
}

/// Says whether the device is offered the release now, and why. The first rule that matches decides.
pub fn decide(input: &Input) -> Decision {
    let (dev, p) = (&input.device, &input.policy);
    let salt = if p.salt.is_empty() {
        &input.release.id
    } else {
        &p.salt
    };
    let bucket = bucket(salt, &dev.id);
    let valid = input.valid();
    let suggest_stop = valid && p.stop.met(input.fleet);
    let answer = |reason: Reason, next: i64| Decision {
        offer: matches!(reason, Reason::TestGroup | Reason::InStage),
        reason,
        bucket,
        next,
        suggest_stop,
    };
    if !valid {
        return answer(Reason::InvalidPolicy, 0);
    }
    if let Some(r) = input.hold() {
        return answer(r, 0);
    }
    let end = dev.last_failure + p.retry_backoff;
    if dev.failures > 0 && input.now < end {
        return answer(Reason::Backoff, end);
    }
    if p.paused {
        answer(Reason::Paused, 0)
    } else if suggest_stop {
        answer(Reason::StoppedByFailureRate, 0)
    } else if p.pause.met(input.fleet) {
        answer(Reason::PausedByFailureRate, 0)
    } else if overlap(&dev.groups, &p.test_groups) {
        answer(Reason::TestGroup, 0)
    } else {
        let (r, next) = input.stage(bucket);
        answer(r, next)
    }
}

impl Input {
    /// The first rule about this device and this release that holds an offer back.
    fn hold(&self) -> Option<Reason> {
        let (dev, m, p) = (&self.device, &self.release.manifest, &self.policy);
        if self.release.withdrawn {
            Some(Reason::Withdrawn)
        } else if dev.product != m.product
            || m.hardware >> dev.hardware & 1 == 0
            || m.audience != [0; 16] && m.audience != dev.audience
            || dev.security_version > m.security_version
        {
            Some(Reason::NotApplicable)
        } else if dev.running >= m.version {
            Some(Reason::AlreadyCurrent)
        } else if dev.running < m.min_version {
            Some(Reason::NeedsIntermediate)
        } else if overlap(&dev.groups, &p.deny_groups) {
            Some(Reason::DeniedGroup)
        } else if !p.only_groups.is_empty() && !overlap(&dev.groups, &p.only_groups) {
            Some(Reason::NotInAudience)
        } else if i64::from(dev.failures) >= i64::from(p.max_attempts) {
            Some(Reason::AttemptsExhausted)
        } else {
            None
        }
    }

    /// Decides by the last stage that is open; the time is that of the next stage.
    fn stage(&self, bucket: i32) -> (Reason, i64) {
        let stages = &self.policy.stages;
        let open = stages.iter().take_while(|s| s.at <= self.now).count();
        let next = stages.get(open).map_or(0, |s| s.at);
        match open.checked_sub(1).map(|i| stages[i].share) {
            None => (Reason::NotOpen, next),
            Some(share) if bucket < share => (Reason::InStage, 0),
            Some(_) => (Reason::NotInStage, next),
        }
    }
}

impl Rule {
    fn met(self, f: Fleet) -> bool {
        f.ended >= self.min_sample
            && i64::from(f.failed) * i64::from(ALL)
                > i64::from(self.max_failures) * i64::from(f.ended)
    }
}

fn overlap(a: &[String], b: &[String]) -> bool {
    a.iter().any(|s| b.contains(s))
}
