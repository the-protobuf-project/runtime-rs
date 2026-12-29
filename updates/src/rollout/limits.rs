//! The limits of the inputs. One that is broken holds the offer: the function cannot tell a wrong
//! report from a wrong policy.

use super::{ALL, Input, Rule, Stage};

const MAX_ID: usize = 64;
const MAX_NAME: usize = 32;
const MAX_GROUPS: usize = 8;
const MAX_STAGES: usize = 8;
const MAX_BACKOFF: i64 = 30 * 24 * 3600;

impl Input {
    /// Whether every input is within its limits.
    pub(super) fn valid(&self) -> bool {
        let (d, p) = (&self.device, &self.policy);
        (1..=MAX_ID).contains(&d.id.len())
            && (0..32).contains(&d.hardware)
            && names(&d.groups)
            && (0..=i64::MAX - MAX_BACKOFF).contains(&d.last_failure)
            && (1..=MAX_NAME).contains(&self.release.id.len())
            && p.salt.len() <= MAX_NAME
            && [&p.test_groups, &p.only_groups, &p.deny_groups]
                .into_iter()
                .all(|g| names(g))
            && rising(&p.stages)
            && (1..=10).contains(&p.max_attempts)
            && (0..=MAX_BACKOFF).contains(&p.retry_backoff)
            && p.pause.valid()
            && p.stop.valid()
            && self.fleet.failed <= self.fleet.ended
            && self.now >= 0
    }
}

impl Rule {
    fn valid(self) -> bool {
        self.min_sample >= 1 && (0..=ALL).contains(&self.max_failures)
    }
}

fn names(list: &[String]) -> bool {
    list.len() <= MAX_GROUPS && list.iter().all(|s| (1..=MAX_NAME).contains(&s.len()))
}

/// Whether the times of the stages rise and their shares do not fall.
fn rising(stages: &[Stage]) -> bool {
    stages.len() <= MAX_STAGES
        && stages
            .iter()
            .all(|s| s.at >= 0 && (0..=ALL).contains(&s.share))
        && stages
            .windows(2)
            .all(|w| w[0].at < w[1].at && w[0].share <= w[1].share)
}
