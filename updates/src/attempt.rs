//! The record of an attempt.

use std::time::SystemTime;

use link::error::Status as Code;
use link::program::LinkError;

use crate::run::Run;
use crate::{Outcome, Reason, State, Status, Version};

/// One call that did not get its answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CallError {
    /// The name of the method.
    pub call: &'static str,
    /// The status of the call, `None` when it never left.
    pub code: Option<Code>,
    /// The error in words.
    pub text: String,
    /// When.
    pub at: SystemTime,
}

/// The most errors that a record keeps: the latest.
const MAX_ERRORS: usize = 8;

/// The record of one attempt on one device. The recorder gets it at each change.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Attempt {
    /// The id.
    pub id: u32,
    /// Where it is, as the device said last.
    pub state: State,
    /// Why it failed or went back, as the device said last.
    pub reason: Reason,
    /// How the run ended; `None` while it goes on.
    pub outcome: Option<Outcome>,
    /// Why, for a refusal, a failure and a rollback.
    pub outcome_reason: Reason,
    /// The attempt in the way, for [`Outcome::Foreign`].
    pub foreign: u32,
    /// The bytes that the device holds.
    pub offset: u64,
    /// The bytes of the image.
    pub size: u64,
    /// The version before.
    pub from: Version,
    /// The version of the image.
    pub to: Version,
    /// The version that runs.
    pub running: Version,
    /// The bytes given to the link.
    pub bytes_sent: u64,
    /// Of them, the bytes that had been sent before.
    pub resent: u64,
    /// The uploads begun.
    pub segments: u32,
    /// The calls made in all.
    pub calls: u32,
    /// When the run began.
    pub planned: Option<SystemTime>,
    /// When the device took the offer.
    pub offered: Option<SystemTime>,
    /// When the first chunk left.
    pub first_byte: Option<SystemTime>,
    /// When the last upload was answered.
    pub last_byte: Option<SystemTime>,
    /// When the device had verified the image.
    pub verified: Option<SystemTime>,
    /// When the device took the apply.
    pub applied: Option<SystemTime>,
    /// When the new image was seen on trial.
    pub trial: Option<SystemTime>,
    /// When the run ended.
    pub ended: Option<SystemTime>,
    /// When the record changed last.
    pub updated: Option<SystemTime>,
    /// The latest 8 errors.
    pub errors: Vec<CallError>,
    /// How many errors there were.
    pub error_count: u32,
}

/// Sets a time that has not happened yet.
pub(crate) fn stamp(t: &mut Option<SystemTime>) {
    t.get_or_insert_with(SystemTime::now);
}

impl Run<'_> {
    /// Gives the record to the recorder.
    pub(crate) fn emit(&mut self) {
        self.rec.updated = Some(SystemTime::now());
        (self.host.record)(&self.rec);
    }

    /// Notes a call that did not get its answer.
    pub(crate) fn failed(&mut self, call: &'static str, e: &LinkError) {
        if self.rec.errors.len() == MAX_ERRORS {
            self.rec.errors.remove(0);
        }
        self.rec.errors.push(CallError {
            call,
            code: match e {
                LinkError::Status(s) => Some(*s),
                _ => None,
            },
            text: e.to_string(),
            at: SystemTime::now(),
        });
        self.rec.error_count += 1;
        self.emit();
    }

    /// Closes the record.
    pub(crate) fn end(&mut self, outcome: Outcome, why: Reason) {
        self.rec.outcome = Some(outcome);
        self.rec.outcome_reason = why;
        self.rec.ended = Some(SystemTime::now());
        self.emit();
    }

    /// Takes what the device says of this attempt into the record.
    pub(crate) fn read(&mut self, st: &Status) {
        let (rec, a) = (&mut self.rec, &st.attempt);
        let changed = rec.state != a.state || rec.reason != a.reason;
        (rec.state, rec.reason, rec.offset, rec.size) = (a.state, a.reason, a.offset, a.size);
        (rec.from, rec.to, rec.running) = (a.from, a.to, st.device.running);
        if !changed {
            return;
        }
        match a.state {
            State::READY => stamp(&mut rec.verified),
            State::TRIAL => stamp(&mut rec.trial),
            _ => {}
        }
        self.emit();
    }
}
