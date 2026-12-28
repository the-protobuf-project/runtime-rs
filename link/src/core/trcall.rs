//! The emission sites that need the tables of the core: a message accepted or taken, the end of
//! a call at either side, the brackets of a handler (feature `trace`).

use super::Core;
use super::listener::Listener;
use super::status::*;
use super::trace::TraceCode;
use super::trfields::Tr;
use super::types::LostCause;
use crate::error::Error;
use crate::wire::kind;

/// A handler's result as the ACK status it is answered with (spec 7.3), without counting it.
pub(super) fn handler_ack(r: &Result<(), Error>) -> u8 {
    match r {
        Ok(()) => ACK_OK,
        Err(Error::Busy) => ACK_BUSY,
        Err(Error::NoHandler) => ACK_NO_HANDLER,
        Err(Error::UnknownId) => ACK_UNKNOWN_ID,
        Err(Error::Unsupported) => ACK_UNSUPPORTED,
        Err(_) => ACK_MALFORMED,
    }
}

impl<L: Listener> Core<L> {
    /// ACKED, for a final ACK that the sender takes as the answer to the message in flight on `ch`:
    /// the same test as `on_final_ack`, made here so that the code of that function stays as it was.
    pub(super) fn trace_acked(&mut self, ch: usize, seq: u8, status: u8) {
        let a = &self.ch.ack[ch];
        let m = a.m.filter(|_| {
            a.seq == seq && a.phase != super::sender::Phase::BusyWait && a.sent_end >= 0
        });
        if let Some(m) = m {
            let t = Tr::of_msg(&self.msgs[m]).seq(seq).status(status);
            self.emit(TraceCode::Acked, t);
        }
    }

    /// SESSION_OPEN, with the number of agreed ids.
    pub(super) fn trace_open(&mut self, agreed: usize) {
        self.emit(TraceCode::SessionOpen, Tr::default().aux(agreed as u32));
    }

    /// SESSION_LOST with its cause; the key of the session is still the one kept by `trace_key`.
    pub(super) fn trace_lost(&mut self, cause: LostCause) {
        self.emit(
            TraceCode::SessionLost,
            Tr::default().aux(u32::from(cause as u8)),
        );
    }

    /// Keeps the nonces of a session that is about to end, so that the completions it causes
    /// carry its key and not the one of the next attempt.
    pub(super) fn trace_key(&mut self, existed: bool) {
        if existed {
            self.tr.key = Some((self.s.my_nonce, self.s.peer_nonce));
        }
    }

    /// Forgets the key kept by `trace_key`.
    pub(super) fn trace_unkey(&mut self) {
        self.tr.key = None;
    }

    /// Counts a retransmission of the message in flight on `ch`, a timer's or a BUSY resend.
    pub(super) fn trace_retx(&mut self, ch: usize) {
        if let Some(m) = self.ch.ack[ch].m {
            self.msgs[m].retx += 1;
        }
    }

    /// START: a message was accepted by its sender. A REPLY has REPLY_QUEUED and a CANCEL
    /// has no START, so neither is given one here.
    pub(super) fn trace_start(&mut self, id: usize) {
        let m = &self.msgs[id];
        if matches!(m.kind, kind::REPLY | kind::CANCEL) {
            return;
        }
        let ms = if m.kind == kind::REQUEST {
            m.hdr.deadline_ms
        } else {
            0
        };
        let t = Tr::of_msg(m).size(m.payload.len()).aux(ms);
        self.emit(TraceCode::Start, t);
    }

    /// FIRST_OUT for the first packet of an acknowledged message, RETX for every packet taken
    /// again; called after the packet was built into `pkt`, before the sender's state moves on.
    pub(super) fn trace_taken(&mut self, ch: usize, m: usize) {
        let a = &self.ch.ack[ch];
        let first = a.sent_end < 0;
        let again = a.repeating || (first && a.sends > 1);
        if !again && !first {
            return;
        }
        let t = Tr::of_msg(&self.msgs[m]).seq(a.seq).size(self.pkt.len());
        if again {
            let n = self.msgs[m].retx;
            self.emit(TraceCode::Retx, t.aux(n));
        } else {
            self.emit(TraceCode::FirstOut, t);
        }
    }

    /// DONE of an own message that is not a call: an acknowledged publish, an item, an END or a
    /// grant. `outcome` is its final ACK status, or the loss of the session.
    pub(super) fn trace_message_done(&mut self, m: usize, outcome: i32) {
        let ch = usize::from(self.msgs[m].channel);
        let t = Tr::of_msg(&self.msgs[m]).seq(self.ch.ack[ch].seq);
        let t = t
            .status(completion_status(outcome).0)
            .aux(self.msgs[m].retx);
        self.emit(TraceCode::Done, t);
    }

    /// DONE of an issued call; the entry still holds its channel and call id.
    pub(super) fn trace_done_issued(&mut self, i: usize, status: u8) {
        let e = &self.calls.issued[i];
        let retx = e.request.map_or(e.retx, |m| self.msgs[m].retx);
        let t = Tr::call(false, e.channel, kind::REQUEST, 0, e.call_id);
        self.emit(TraceCode::Done, t.status(status).aux(retx));
    }

    /// DONE of a served call: the REPLY has its final ACK, or the call ended another way.
    pub(super) fn trace_done_served(&mut self, i: usize, status: u8, retx: u32) {
        let e = &self.calls.served[i];
        let t = Tr::call(true, e.channel, kind::REQUEST, 0, e.call_id);
        self.emit(TraceCode::Done, t.status(status).aux(retx));
    }

    /// HANDLER_BEGIN or HANDLER_END around a callback of the listener for the message being
    /// delivered. A REQUEST is left to the layer above when the listener says it reports it.
    pub(super) fn trace_bracket(&mut self, code: TraceCode, status: u8) {
        if self.tr.cur.kind == kind::REQUEST && self.rep.l.trace_requests_above() {
            return;
        }
        let t = self.tr.cur.status(status);
        self.emit(code, t);
    }
}
