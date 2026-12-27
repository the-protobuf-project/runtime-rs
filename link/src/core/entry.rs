//! Taking the time, and the calls of the application.

use super::engine::Core;
use super::listener::Listener;
use super::types::Side;
use crate::error::Error;

impl<L: Listener> Core<L> {
    pub(super) fn grow_scratch(&mut self) {
        let n = self.bind.mtu + crate::wire::TRAILER_SIZE + 32;
        for v in [&mut self.pkt, &mut self.body] {
            v.reserve(n.saturating_sub(v.len()));
        }
    }

    /// Starts an entry point: takes the time, which never goes back, and runs the
    /// timers that are due.
    pub(super) fn enter(&mut self, now: u64) -> u64 {
        self.last_now = self.last_now.max(now);
        self.run_due(self.last_now);
        self.last_now
    }

    /// Queues a publish on `channel` (1 to channels - 1) with topic id `id` (32 and
    /// above). An acknowledged one reports its final status through `on_result`
    /// with call id 0. The payload is copied. The local results are those of spec
    /// section 6.7, in its order.
    pub fn publish(
        &mut self,
        channel: usize,
        id: u32,
        acknowledged: bool,
        payload: &[u8],
        now: u64,
    ) -> Result<(), Error> {
        self.enter(now);
        self.publish_impl(channel, id, acknowledged, payload)
    }

    /// Starts a call. `deadline_ms` is relative, 1 to 2097151, counted from now.
    /// The call ends with `on_result`; on success the call id is returned.
    pub fn call(
        &mut self,
        channel: usize,
        id: u32,
        deadline_ms: u32,
        payload: &[u8],
        now: u64,
    ) -> Result<u32, Error> {
        let now = self.enter(now);
        self.issue_call(channel, id, deadline_ms, payload, now)
    }

    /// Completes the call at once with CANCELLED (reported inside the call) and
    /// sends a CANCEL when spec section 7.4 says one is needed. It returns
    /// [`Error::NotFound`] for a call that never existed, was completed or was freed.
    pub fn cancel(&mut self, call_id: u32, now: u64) -> Result<(), Error> {
        self.enter(now);
        self.cancel_call(call_id)
    }

    /// Answers a served call; `status` is 0 to 16 ([`Error::InvalidArgument`]
    /// otherwise), `payload` the response when 0, else optional detail. A reply made
    /// before this side is OPEN returns [`Error::NotOpen`] and keeps the call.
    pub fn reply(
        &mut self,
        call_id: u32,
        status: u32,
        payload: &[u8],
        now: u64,
    ) -> Result<(), Error> {
        self.enter(now);
        self.reply_call(call_id, status, payload)
    }

    /// Sends a PING on channel 0, allowed in ESTABLISHED and OPEN. Its end is
    /// reported through `on_result` with call id 0.
    pub fn ping(&mut self, now: u64) -> Result<(), Error> {
        self.enter(now);
        self.ping_impl()
    }

    /// Closes the session locally with a reason of 0 to 255 (spec section 8.5).
    /// The CLOSE is the next unit `poll_send` returns, and the state reported is
    /// CLOSED at once.
    pub fn close(&mut self, reason: u32, now: u64) -> Result<(), Error> {
        self.enter(now);
        let reason = u8::try_from(reason).map_err(|_| Error::InvalidArgument)?;
        self.close_local(reason);
        Ok(())
    }

    /// Sends the next ITEM of the request stream of an issued call. The local
    /// results are those of spec section 6.7, in its order, with
    /// [`Error::WouldBlock`] when there is no credit.
    pub fn item(&mut self, call_id: u32, payload: &[u8], now: u64) -> Result<(), Error> {
        self.enter(now);
        self.item_impl(call_id, payload)
    }

    /// Closes the request stream of an issued call with one END, behind the last
    /// ITEM. A second END is [`Error::InvalidArgument`].
    pub fn end(&mut self, call_id: u32, now: u64) -> Result<(), Error> {
        self.enter(now);
        self.end_stream(call_id)
    }

    /// Sends the next RITEM of the reply stream of a served call. The callee ends
    /// the stream with [`Core::reply`] (status 0, no payload).
    pub fn ritem(&mut self, call_id: u32, payload: &[u8], now: u64) -> Result<(), Error> {
        self.enter(now);
        self.ritem_impl(call_id, payload)
    }

    /// Says the application took `n` items of the incoming stream of a call: the
    /// RITEMs at the caller, the ITEMs at the callee. Delivery never consumes (spec
    /// section 7.7 rule 2); a GRANT or RGRANT is built when enough credit is free.
    pub fn consume(&mut self, side: Side, call_id: u32, n: u32, now: u64) -> Result<(), Error> {
        self.enter(now);
        self.consume_items(side, call_id, n)
    }
}
