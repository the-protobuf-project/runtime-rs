//! The best-effort rules of spec section 5.2.

use super::Core;
use super::admit::Verdict;
use super::counter::Counter;
use super::listener::Listener;
use super::receiver::Arrived;
use super::rxstate::BE_STALE_WINDOW;
use super::slots::SlotResult;
use crate::wire::Data;

impl<L: Listener> Core<L> {
    pub(super) fn receive_be(&mut self, d: &Data<'_>, now: u64) {
        let rx = &self.ch.rx[usize::from(d.channel)];
        if d.frag && d.offset > 0 {
            self.continuation_be(d, now);
        } else if rx.have_be && rx.last_be.wrapping_sub(d.seq) < BE_STALE_WINDOW {
            self.ctr.bump(Counter::StaleSeq);
        } else {
            self.first_be(d, now);
        }
    }

    fn first_be(&mut self, d: &Data<'_>, now: u64) {
        let (v, s, a) = self.judge(d);
        if v == Verdict::BadFragment {
            self.ctr.bump(Counter::BadFragment);
            return;
        }
        let rx = &mut self.ch.rx[usize::from(d.channel)];
        rx.last_be = d.seq;
        rx.have_be = true;
        self.drop_key(d.channel, false);
        if v == Verdict::Refused {
            self.answered(&Arrived::bare(d), s);
            return;
        }
        let msg = Arrived::of(d, &a);
        let payload = &d.body[a.hlen..];
        if payload.len() == a.total {
            let status = self.deliver(&msg, payload, now);
            self.answered(&msg, status);
        } else if let Some(si) = self.take_slot(d.channel) {
            self.open_slot(si, d, &a, payload, now);
        } else {
            self.answered(&msg, super::status::ACK_BUSY);
        }
    }

    fn continuation_be(&mut self, d: &Data<'_>, now: u64) {
        let Some(si) = self.match_slot(d.channel, false, d.seq) else {
            self.ctr.bump(Counter::NoSlot);
            return;
        };
        match self.feed(si, d.offset, d.body, now) {
            SlotResult::Complete => {
                let msg = Arrived::of_slot(&self.ch.slots[si]);
                let status = self.deliver_slot(si, now);
                self.answered(&msg, status);
            }
            SlotResult::BadFragment => self.ctr.bump(Counter::BadFragment),
            SlotResult::Duplicate => self.ctr.bump(Counter::StaleSeq),
            SlotResult::Gap => {
                self.ctr.bump(Counter::Gap);
                self.abandon(si);
            }
            SlotResult::Copied => {}
        }
    }
}
