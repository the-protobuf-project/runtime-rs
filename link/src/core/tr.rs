//! The emission of trace events: the sites of the core call [`trace!`], which is nothing at all
//! when the feature `trace` is off (its arguments are neither evaluated nor compiled).

/// One emission site. Off: not code, and nothing it names is compiled.
#[cfg(not(feature = "trace"))]
macro_rules! trace {
    ($($t:tt)*) => {};
}

/// One emission site: `trace!(self, Start, Tr::of_msg(m).aux(ms))` builds the event and gives it
/// to the hook if its group is in the mask; `trace!(self, @method(args))` calls a method of the
/// tracing code that needs the tables of the core.
#[cfg(feature = "trace")]
macro_rules! trace {
    ($core:expr, $code:ident, $tr:expr) => {
        $core.emit($crate::core::trace::TraceCode::$code, $tr)
    };
    ($core:expr, @ $m:ident ( $($a:expr),* )) => {
        $core.$m($($a),*)
    };
}

#[cfg(feature = "trace")]
pub(super) use on::TrState;

#[cfg(feature = "trace")]
mod on {
    use super::super::Core;
    use super::super::listener::Listener;
    use super::super::trace::{TraceCode, TraceEvent, group_of};
    use super::super::trfields::Tr;
    use crate::wire::kind;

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
            let (my_nonce, peer_nonce) =
                self.tr.key.unwrap_or((self.s.my_nonce, self.s.peer_nonce));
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
        pub fn trace_handler(
            &mut self,
            begin: bool,
            channel: usize,
            id: u32,
            call_id: u32,
            status: u8,
        ) {
            let t = Tr::call(true, channel, kind::REQUEST, id, call_id).status(status);
            let code = if begin {
                TraceCode::HandlerBegin
            } else {
                TraceCode::HandlerEnd
            };
            self.emit(code, t);
        }
    }
}
