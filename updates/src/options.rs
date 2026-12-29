//! The choices of a run.

use std::time::Duration;

#[allow(unused_imports)] // for the links in the docs
use crate::Outcome;

/// What a run does when the new image runs on trial.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Trial {
    /// Keep the new image.
    #[default]
    Confirm,
    /// Go back to the old image.
    Revert,
    /// End the run with [`Outcome::Trial`] and leave it to the caller.
    Leave,
}

/// The choices of a run. The default sends, applies and confirms.
#[derive(Clone, Debug)]
pub struct RunOptions {
    /// End with [`Outcome::Ready`] when the image is on the device.
    pub no_apply: bool,
    /// What to do in the trial.
    pub trial: Trial,
    /// A wish for the chunk size: a multiple of 16, at most 240; 0 for none.
    pub chunk: usize,
    /// The pause of the device before its restart, at most a minute; zero: its own.
    pub reboot_delay: Duration,
    /// The longest wait for a session, then [`Outcome::Unreachable`].
    pub connect: Duration,
    /// The longest upload call; the next goes on where it ended.
    pub segment: Duration,
    /// The pause between two looks at a device that works.
    pub poll: Duration,
}

impl Default for RunOptions {
    fn default() -> Self {
        Self {
            no_apply: false,
            trial: Trial::Confirm,
            chunk: 0,
            reboot_delay: Duration::ZERO,
            connect: Duration::from_secs(60),
            segment: Duration::from_secs(120),
            poll: Duration::from_millis(500),
        }
    }
}
