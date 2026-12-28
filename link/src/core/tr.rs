//! The emission of trace events: the sites of the core call [`trace!`], which is nothing at all
//! when the feature `trace` is off (its arguments are neither evaluated nor compiled).

/// One emission site. Off: not code.
#[cfg(not(feature = "trace"))]
macro_rules! trace {
    ($($t:tt)*) => {};
}

/// One emission site: `trace!(self, Start, Tr::of_msg(m).aux(ms))` builds the event and gives it
/// to the hook if its group is in the mask.
#[cfg(feature = "trace")]
macro_rules! trace {
    ($core:expr, $code:ident, $tr:expr) => {
        $core.emit($crate::core::trace::TraceCode::$code, $tr)
    };
}

#[cfg(feature = "trace")]
pub(super) use on::{Tr, TrState};

#[cfg(feature = "trace")]
mod on {
    use super::super::Core;
    use super::super::listener::Listener;
    use super::super::trace::{TraceCode, TraceEvent, group_of};
    use super::super::txmsg::TxMsg;
    use crate::wire::{Header, kind};

    /// What an emission site says; every field it leaves out is 0.
    #[derive(Clone, Copy, Debug, Default)]
    pub struct Tr {
        side: u8,
        channel: u8,
        pub(in crate::core) kind: u8,
        id: u16,
        call_id: u16,
        seq: u8,
        ack_req: bool,
        status: u8,
        size: u32,
        aux: u32,
        ptype: u8,
        pflags: u8,
    }

    /// The tracing state of one core.
    #[derive(Clone, Copy, Default)]
    pub struct TrState {
        /// The number of the last event that passed the mask.
        pub n: u32,
        /// The nonces of a session that is ending, so that its completions carry its key.
        pub key: Option<(u32, u32)>,
        /// The message being delivered, for the events of its handler.
        pub cur: Tr,
        /// The bytes of the unit being received, for a drop found after its parse.
        pub unit: usize,
    }

    impl Tr {
        /// An own message as the sender knows it: side 1 for the messages of a callee.
        pub fn of_msg(m: &TxMsg) -> Self {
            let served = matches!(m.kind, kind::REPLY | kind::RITEM | kind::GRANT);
            Self {
                side: u8::from(served),
                channel: m.channel,
                kind: m.kind,
                id: m.hdr.id,
                call_id: m.hdr.call_id,
                ack_req: m.acked,
                ..Self::default()
            }
        }

        /// A message that arrived: side 1 for the messages of a caller.
        pub fn incoming(channel: u8, k: u8, h: &Header, ack_req: bool) -> Self {
            let caller = !matches!(k, kind::REPLY | kind::RITEM | kind::GRANT);
            Self {
                side: u8::from(caller),
                channel,
                kind: k,
                id: h.id,
                call_id: h.call_id,
                ack_req,
                ..Self::default()
            }
        }

        /// A call as one end knows it: `served` is true at the callee.
        pub fn call(served: bool, channel: usize, k: u8, id: u32, call_id: u32) -> Self {
            Self {
                side: u8::from(served),
                channel: channel as u8,
                kind: k,
                id: id as u16,
                call_id: call_id as u16,
                ack_req: true,
                ..Self::default()
            }
        }

        /// A packet: its type and flags, which every packet event has.
        pub fn packet(control: u8) -> Self {
            Self {
                ptype: (control >> 4) & 3,
                pflags: control & 15,
                ..Self::default()
            }
        }

        /// The channel, kind, seq, space and fragment offset of a DATA or ACK packet.
        pub fn on_packet(mut self, channel: u8, k: u8, seq: u8, ack_req: bool, offset: usize) -> Self {
            (self.channel, self.kind, self.seq, self.ack_req) = (channel, k, seq, ack_req);
            self.aux = offset as u32;
            self
        }

        /// The call id of a packet that carries a message header.
        pub fn with_call(mut self, id: u16, call_id: u16) -> Self {
            (self.id, self.call_id) = (id, call_id);
            self
        }

        /// The sequence number, once it is known.
        pub fn seq(mut self, v: u8) -> Self {
            self.seq = v;
            self
        }

        /// The status field.
        pub fn status(mut self, v: u8) -> Self {
            self.status = v;
            self
        }

        /// The size field.
        pub fn size(mut self, v: usize) -> Self {
            self.size = v as u32;
            self
        }

        /// The aux field.
        pub fn aux(mut self, v: u32) -> Self {
            self.aux = v;
            self
        }
    }

    impl<L: Listener> Core<L> {
        /// Builds an event and gives it to the hook, if its group is in the mask. It runs inside
        /// the entry point that caused the event, and the hook cannot call the core: the core is
        /// borrowed for the call.
        pub(in crate::core) fn emit(&mut self, code: TraceCode, t: Tr) {
            let mask = self.rep.l.trace_mask();
            let message = (TraceCode::Start as u8..=TraceCode::Done as u8).contains(&(code as u8));
            if mask & group_of(code, t.kind) == 0 || (message && t.channel == 0) {
                return; // not wanted, or a message of the control channel: only its packets show
            }
            self.tr.n = self.tr.n.wrapping_add(1);
            let (my_nonce, peer_nonce) = self.tr.key.unwrap_or((self.s.my_nonce, self.s.peer_nonce));
            let e = TraceEvent {
                code,
                n: self.tr.n,
                now_ms: self.last_now,
                at_ns: 0,
                my_nonce,
                peer_nonce,
                side: t.side,
                channel: t.channel,
                kind: t.kind,
                id: t.id,
                call_id: t.call_id,
                seq: t.seq,
                ack_req: t.ack_req,
                status: t.status,
                size: t.size,
                aux: t.aux,
                ptype: t.ptype,
                pflags: t.pflags,
            };
            self.rep.l.on_trace(&e);
        }

        /// For a layer above the core that runs the handler of a served REQUEST elsewhere (see
        /// [`Listener::trace_requests_above`]): gives HANDLER_BEGIN (`begin`) or HANDLER_END
        /// with the handler's `status`. It is a call into the core, made between entry points.
        pub fn trace_handler(&mut self, begin: bool, channel: usize, id: u32, call_id: u32, status: u8) {
            let t = Tr::call(true, channel, kind::REQUEST, id, call_id).status(status);
            let code = if begin { TraceCode::HandlerBegin } else { TraceCode::HandlerEnd };
            self.emit(code, t);
        }
    }
}
