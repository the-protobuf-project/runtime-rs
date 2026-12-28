//! What a message does to the call that owns it, before its first packet and
//! after its end (spec sections 6.6 and 7.4).

use super::Core;
use super::calls::{CallState, ServedState};
use super::events::EventCode;
use super::limits::MAX_DEADLINE_MS;
use super::listener::Listener;
use super::status::*;
use super::txmsg::Owner;

impl<L: Listener> Core<L> {
    /// The issued entry that message `m` belongs to; none when it is gone.
    pub(super) fn issued_of(&self, m: usize) -> Option<usize> {
        let i = self.msgs[m].entry;
        (i < self.calls.issued.len() && self.calls.issued[i].state != CallState::Free).then_some(i)
    }

    pub(super) fn served_of(&self, m: usize) -> Option<usize> {
        let i = self.msgs[m].entry;
        (i < self.calls.served.len() && self.calls.served[i].state != ServedState::Free)
            .then_some(i)
    }

    /// Runs just before the first packet of a message is made.
    pub(super) fn before_first(&mut self, m: usize, now: u64) {
        let window = self.lim.stream_window;
        match self.msgs[m].owner {
            Owner::Request => {
                if let Some(i) = self
                    .issued_of(m)
                    .filter(|&i| self.calls.issued[i].request == Some(m))
                {
                    let at = self.calls.issued[i].deadline_at;
                    let ms = if at > now {
                        (at - now).min(u64::from(MAX_DEADLINE_MS))
                    } else {
                        1
                    };
                    self.msgs[m].hdr.deadline_ms = ms as u32;
                }
            }
            Owner::RGrant => {
                if let Some(i) = self
                    .issued_of(m)
                    .filter(|&i| self.calls.issued[i].stream.out == Some(m))
                {
                    self.msgs[m].hdr.limit = self.calls.issued[i].stream.build_grant(window);
                }
            }
            Owner::Grant => {
                if let Some(i) = self
                    .served_of(m)
                    .filter(|&i| self.calls.served[i].stream.out == Some(m))
                {
                    self.msgs[m].hdr.limit = self.calls.served[i].stream.build_grant(window);
                }
            }
            _ => {}
        }
    }

    /// Whether a BUSY for `m` is answered by a resend (section 6.6).
    pub(super) fn resend_on_busy(&self, m: usize) -> bool {
        match self.msgs[m].owner {
            Owner::Request => self.issued_of(m).is_some_and(|i| {
                let e = &self.calls.issued[i];
                e.request == Some(m) && e.state == CallState::Issued
            }),
            Owner::Item | Owner::End | Owner::RGrant => self.issued_of(m).is_some_and(|i| {
                let e = &self.calls.issued[i];
                e.stream.out == Some(m) && e.is_open()
            }),
            Owner::RItem | Owner::Grant => self.served_of(m).is_some_and(|i| {
                let e = &self.calls.served[i];
                e.stream.out == Some(m) && e.state == ServedState::Handling
            }),
            _ => true,
        }
    }

    /// The end of a message: the status of its final ACK, or the loss of the session.
    pub(super) fn finished(&mut self, m: usize, outcome: i32) {
        let lost = outcome == OUTCOME_LOST;
        match self.msgs[m].owner {
            Owner::Request => {
                if let Some(i) = self
                    .issued_of(m)
                    .filter(|&i| self.calls.issued[i].request == Some(m))
                    && !lost
                {
                    #[cfg(feature = "trace")]
                    {
                        self.calls.issued[i].retx = self.msgs[m].retx;
                    }
                    self.calls.issued[i].request = None;
                    self.request_ended(i, outcome);
                }
            }
            Owner::Reply => {
                if let Some(i) = self
                    .served_of(m)
                    .filter(|&i| self.calls.served[i].reply == Some(m))
                    && !lost
                {
                    #[cfg(feature = "trace")]
                    {
                        let s = if outcome == i32::from(ACK_OK) {
                            self.msgs[m].hdr.status
                        } else {
                            completion_status(outcome).0
                        };
                        self.trace_done_served(i, s, self.msgs[m].retx);
                    }
                    self.calls.served[i].free();
                }
            }
            Owner::Cancel => {
                if let Some(i) = self
                    .issued_of(m)
                    .filter(|&i| self.calls.issued[i].cancel == Some(m))
                    && !lost
                {
                    self.calls.issued[i].free();
                }
            }
            Owner::Item | Owner::End | Owner::RGrant => {
                #[cfg(feature = "trace")]
                self.trace_message_done(m, outcome);
                self.caller_stream_ended(m, outcome)
            }
            Owner::RItem | Owner::Grant => {
                #[cfg(feature = "trace")]
                self.trace_message_done(m, outcome);
                if let Some(i) = self
                    .served_of(m)
                    .filter(|&i| self.calls.served[i].stream.out == Some(m))
                {
                    self.calls.served[i].stream.out = None;
                    if !lost && outcome != i32::from(ACK_OK) {
                        let (id, st) = (self.calls.served[i].call_id, completion_status(outcome));
                        self.rep
                            .event(EventCode::StreamFailed, id as i32, i32::from(st.0));
                    }
                }
            }
            _ => self.control_finished(m, outcome),
        }
    }

    fn request_ended(&mut self, i: usize, outcome: i32) {
        let ok = outcome == i32::from(ACK_OK);
        match self.calls.issued[i].state {
            CallState::Issued if ok => self.calls.issued[i].state = CallState::Waiting,
            CallState::Issued => self.finish_call(i, completion_status(outcome), &[]),
            CallState::Cancelling if ok => self.enqueue_cancel(i),
            CallState::Cancelling | CallState::Replied => self.calls.issued[i].free(),
            _ => {}
        }
    }

    fn caller_stream_ended(&mut self, m: usize, outcome: i32) {
        let Some(i) = self
            .issued_of(m)
            .filter(|&i| self.calls.issued[i].stream.out == Some(m))
        else {
            return;
        };
        self.calls.issued[i].stream.out = None;
        let e = &self.calls.issued[i];
        let (replied, open) = (e.state == CallState::Replied, e.is_open());
        if outcome == OUTCOME_LOST {
            return;
        }
        if replied {
            self.calls.issued[i].free();
        } else if open && outcome != i32::from(ACK_OK) {
            self.terminate(i, completion_status(outcome));
        }
    }
}
