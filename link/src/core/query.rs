//! What the core tells about itself: the peer, the counters, the nonce.

use super::counter::Counter;
use super::counters::Counters;
use super::engine::Core;
use super::listener::Listener;
use super::types::{PeerInfo, Side};

impl<L: Listener> Core<L> {
    /// What the core knows about the peer.
    pub fn peer(&self) -> PeerInfo {
        let (s, p) = (&self.s, &self.s.peer);
        PeerInfo {
            state: s.state,
            version: s.version,
            max_packet: p.max_packet,
            max_message: p.max_message,
            frag_window: p.frag_window,
            agreed_names: s.agreed_names,
            schemas_equal: s.schemas_equal,
            tx_codec: s.tx_codec,
            rx_codec: s.rx_codec,
            stream_window: p.stream_window,
            streaming_used: p.stream_window > 0 && self.lim.stream_window > 0,
        }
    }

    /// Whether the next ITEM (caller) or RITEM (callee) of the call has credit. A call
    /// that is not open at this side has none. A layer that queues sends asks it, to tell
    /// a send that waits for the peer's grant from one that waits for the channel.
    pub fn has_credit(&self, side: Side, call_id: u32) -> bool {
        match side {
            Side::Caller => self
                .open_issued(call_id)
                .is_some_and(|i| self.calls.issued[i].stream.has_credit()),
            Side::Callee => self
                .handling(call_id)
                .is_some_and(|i| self.calls.served[i].stream.has_credit()),
        }
    }

    /// The value of one local counter; it wraps at 2^32.
    pub fn counter(&self, c: Counter) -> u32 {
        self.ctr.get(c)
    }

    /// A snapshot of every counter.
    pub fn counters(&self) -> Counters {
        self.ctr
    }

    /// The own nonce of the latest session attempt, 0 before the first, whoever
    /// picked it. A caller that picks the first nonce of the next attempt keeps it
    /// distinct from this one (spec section 8.1).
    pub fn latest_nonce(&self) -> u32 {
        self.s.my_nonce
    }
}
