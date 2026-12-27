//! The sequence rules of acknowledged messages (spec section 5.2).

use super::Core;
use super::admit::Verdict;
use super::counter::Counter;
use super::listener::Listener;
use super::receiver::Arrived;
use super::slots::SlotResult;
use super::status::*;
use crate::wire::Data;

impl<L: Listener> Core<L> {
    pub(super) fn receive_acked(&mut self, d: &Data<'_>, now: u64) {
        let ch = usize::from(d.channel);
        match d.seq.wrapping_sub(self.ch.rx[ch].expected) {
            0 => self.current_acked(d, now),
            255 => {
                self.ctr.bump(Counter::StaleSeq);
                if self.ch.rx[ch].finished {
                    self.ch.rx[ch].mark_final();
                }
            }
            _ => self.ctr.bump(Counter::StaleSeq),
        }
    }

    fn current_acked(&mut self, d: &Data<'_>, now: u64) {
        let slot = self.match_slot(d.channel, true, d.seq);
        match slot {
            _ if !d.frag => self.first_acked(d, now),
            None if d.offset > 0 => self.answer(&Arrived::bare(d), ACK_BUSY, false),
            None => self.first_acked(d, now),
            Some(si) if d.offset > 0 => self.in_slot(d, si, now),
            Some(si) => self.over_slot(d, si, now),
        }
    }

    /// A FRAG at offset 0 with the seq of an open slot (section 5.4, after step 9).
    fn over_slot(&mut self, d: &Data<'_>, si: usize, now: u64) {
        let head = self.read_head(d);
        match self.early(d, &head) {
            Some((Verdict::BadFragment, _)) => self.ctr.bump(Counter::BadFragment),
            Some((_, s)) => {
                self.drop_key(d.channel, true);
                self.answer(&Arrived::bare(d), s, false);
            }
            None if self.complete_in_itself(d) => self.first_acked(d, now),
            None => self.in_slot(d, si, now),
        }
    }

    fn first_acked(&mut self, d: &Data<'_>, now: u64) {
        let (v, s, a) = self.judge(d);
        match v {
            Verdict::BadFragment => self.ctr.bump(Counter::BadFragment),
            Verdict::Refused => {
                if !d.frag || self.complete_in_itself(d) {
                    self.drop_key(d.channel, true);
                }
                self.answer(&Arrived::bare(d), s, false);
            }
            Verdict::Accepted => self.admitted_acked(d, &a, now),
        }
    }

    fn admitted_acked(&mut self, d: &Data<'_>, a: &super::admit::Accepted, now: u64) {
        let msg = Arrived::of(d, a);
        let payload = &d.body[a.hlen..];
        self.drop_key(d.channel, true);
        if payload.len() == a.total {
            self.deliver_acked(&msg, payload, now);
            return;
        }
        match self.take_slot(d.channel) {
            None => self.answer(&msg, ACK_BUSY, true),
            Some(si) => {
                self.open_slot(si, d, a, payload, now);
                self.mark_progress(usize::from(d.channel), si, false);
            }
        }
    }

    fn in_slot(&mut self, d: &Data<'_>, si: usize, now: u64) {
        let ch = usize::from(d.channel);
        match self.feed(si, d.offset, d.body, now) {
            SlotResult::Complete => {
                let msg = Arrived::of_slot(&self.ch.slots[si]);
                let status = self.deliver_slot(si, now);
                self.answer(&msg, status, status != ACK_OK);
            }
            SlotResult::Copied => self.mark_progress(ch, si, false),
            SlotResult::BadFragment => self.ctr.bump(Counter::BadFragment),
            SlotResult::Duplicate => {
                self.ctr.bump(Counter::StaleSeq);
                self.mark_progress(ch, si, true);
            }
            SlotResult::Gap => {
                self.ctr.bump(Counter::Gap);
                self.mark_progress(ch, si, true);
            }
        }
    }

    fn deliver_acked(&mut self, msg: &Arrived, payload: &[u8], now: u64) {
        let status = self.deliver(msg, payload, now);
        self.answer(msg, status, status != ACK_OK);
    }
}
