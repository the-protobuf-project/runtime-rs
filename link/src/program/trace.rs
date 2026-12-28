//! Call tracing in the program layer (feature `trace`): where the events of a link go, and the
//! handler events that only this layer can give.
//!
//! The core calls the hook inside its entry point on the task that owns it; this layer stamps the
//! monotonic time on the event and passes it to the program's [`TraceSink`], which must not block.
//! The handler of a served call runs on a task of its own, so HANDLER_BEGIN and HANDLER_END are
//! posted from that task to the owner, which gives them to the core (tracing-events.md section 2).

use std::fmt;
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use super::actor::Actor;
use crate::core::TraceEvent;
use crate::error::Status;
use crate::transport::Transport;

/// Receives the trace events of one link, on the task that drives it, with no lock of the crate
/// held. It must not block and must not wait for the link: copy the event and return (a bounded
/// channel that drops and counts when full is the pattern; `tpp-link-telemetry` is one).
pub trait TraceSink: Send + Sync {
    /// One event. `at` is the monotonic time at which it reached this layer; `e.at_ns` is the
    /// same moment in nanoseconds from a fixed point of the process, for two links of one
    /// process to be put on one time line.
    fn on_trace(&self, e: &TraceEvent, at: Instant);
}

/// The sink of a link and the groups it asks for.
#[derive(Clone)]
pub(super) struct TraceHook {
    pub(super) sink: Arc<dyn TraceSink>,
    pub(super) mask: u8,
}

impl fmt::Debug for TraceHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TraceHook")
            .field("mask", &self.mask)
            .finish_non_exhaustive()
    }
}

/// The moment of `at` in nanoseconds from a point a millisecond before the first one stamped in
/// this process, so that no stamp is 0.
pub(super) fn stamp(at: Instant) -> i64 {
    static BASE: OnceLock<Instant> = OnceLock::new();
    let base = *BASE.get_or_init(|| at.checked_sub(Duration::from_millis(1)).unwrap_or(at));
    match at.checked_duration_since(base) {
        Some(d) => d.as_nanos() as i64,
        None => -(base.duration_since(at).as_nanos() as i64),
    }
}

/// When a handler ran and what it was: the time its task began and the time its future ended.
#[derive(Clone, Copy)]
pub(super) struct HandlerTimes {
    pub(super) method: u32,
    pub(super) begin: Instant,
    pub(super) end: Instant,
}

/// What a handler's task gives back: its result and, when the link is traced, its two moments.
pub(super) type Handled = (Result<Vec<u8>, Status>, Option<HandlerTimes>);

/// Runs `fut`, the handler of a served call, and takes the time it begins and the time it ends
/// when `on`. The moments travel with the reply, which the owner of the core sends anyway, so a
/// handler costs the traced link no message of its own; the owner gives them to the core just before
/// the reply, so HANDLER_BEGIN and HANDLER_END come with their handler's own stamps, before
/// REPLY_QUEUED. A handler that is dropped because its call ended first has no reply and no edges:
/// the DONE of the call says how it ended.
pub(super) async fn traced<F>(on: bool, method: u32, fut: F) -> Handled
where
    F: Future<Output = Result<Vec<u8>, Status>>,
{
    if !on {
        return (fut.await, None);
    }
    let begin = Instant::now();
    let r = fut.await;
    let times = HandlerTimes {
        method,
        begin,
        end: Instant::now(),
    };
    (r, Some(times))
}

impl<T: Transport> Actor<T> {
    /// Gives the two edges of a handler to the core, each with its own moment.
    pub(super) fn trace_edges(
        &mut self,
        channel: usize,
        call_id: u32,
        status: u32,
        t: HandlerTimes,
    ) {
        for (begin, at) in [(true, t.begin), (false, t.end)] {
            self.core.listener().at = Some(at);
            let s = if begin { 0 } else { status as u8 };
            self.core
                .trace_handler(begin, channel, t.method, call_id, s);
        }
    }
}
