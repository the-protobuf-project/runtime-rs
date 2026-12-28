//! Receiving the messages of a streaming call (spec sections 5.4 and 7.7).

use super::Core;
use super::events::{EventCode, Item};
use super::listener::Listener;
use super::status::*;
use super::types::Side;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// Finds the stream that an incoming stream message names: ITEM, END and
    /// RGRANT the served call, RITEM and GRANT the issued one.
    fn stream_of(&self, k: u8, call_id: u32) -> Option<(Side, usize)> {
        match k {
            kind::ITEM | kind::END | kind::RGRANT => {
                self.handling(call_id).map(|i| (Side::Callee, i))
            }
            _ => self.open_issued(call_id).map(|i| (Side::Caller, i)),
        }
    }

    /// Admission step 8 for the stream kinds: -1 goes on; OK ends the message at
    /// once; MALFORMED breaks the window.
    pub(super) fn call_admit_stream(&mut self, k: u8, h: &Header) -> i32 {
        let Some((side, i)) = self.stream_of(k, u32::from(h.call_id)) else {
            return i32::from(ACK_OK);
        };
        let st = *self.stream_mut(side, i);
        let after_end = (k == kind::ITEM || k == kind::END) && st.ended;
        let outside = (k == kind::ITEM || k == kind::RITEM) && st.received == st.granted;
        if after_end || outside {
            i32::from(ACK_MALFORMED)
        } else {
            -1
        }
    }

    /// Completes a stream message (spec section 7.7).
    pub(super) fn deliver_stream(&mut self, ch: usize, k: u8, h: &Header, payload: &[u8]) -> u8 {
        let call_id = u32::from(h.call_id);
        let Some((side, i)) = self.stream_of(k, call_id) else {
            return ACK_OK;
        };
        trace!(self, In, self.tr.cur.size(payload.len()));
        match k {
            kind::ITEM | kind::RITEM => {
                let item = Item {
                    channel: ch,
                    call_id,
                    reply: k == kind::RITEM,
                    payload,
                };
                let status = {
                    let r = self.run_item(&item);
                    self.handler_status(r)
                };
                if status == ACK_OK
                    && let Some((side, i)) = self.stream_of(k, call_id)
                {
                    let st = self.stream_mut(side, i);
                    st.received = st.received.wrapping_add(1); // the handler may have ended the call
                }
                status
            }
            kind::END => {
                self.stream_mut(side, i).ended = true;
                self.rep.event(EventCode::RequestEnd, call_id as i32, 0);
                ACK_OK
            }
            _ => {
                if self.stream_mut(side, i).apply_grant(h.limit) {
                    self.freed();
                }
                ACK_OK
            }
        }
    }
}
