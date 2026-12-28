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

use tokio::sync::mpsc;

use super::actor::Actor;
use super::cmd::Cmd;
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

/// A handler's HANDLER_BEGIN or HANDLER_END, posted from its task to the owner of the core.
pub(super) struct HandlerEdge {
    pub(super) begin: bool,
    pub(super) channel: usize,
    pub(super) id: u32,
    pub(super) call_id: u32,
    pub(super) status: u8,
    pub(super) at: Instant,
}

/// Runs `fut`, the handler of a served call, and posts its two edges when `on`; the end carries
/// the Link status of its result (0 for an `Ok`). A handler that is dropped because its call
/// ended first gets no HANDLER_END: the DONE of the call says how it ended.
pub(super) async fn traced<F>(
    tx: mpsc::UnboundedSender<Cmd>,
    ids: (usize, u32, u32),
    on: bool,
    fut: F,
) -> Result<Vec<u8>, Status>
where
    F: Future<Output = Result<Vec<u8>, Status>>,
{
    if !on {
        return fut.await;
    }
    let edge = |begin, status| {
        let (channel, id, call_id) = ids;
        let at = Instant::now();
        let _ = tx.send(Cmd::Trace(HandlerEdge {
            begin,
            channel,
            id,
            call_id,
            status,
            at,
        }));
    };
    edge(true, 0);
    let r = fut.await;
    edge(false, r.as_ref().err().map_or(0, |s| s.0));
    r
}

impl<T: Transport> Actor<T> {
    /// Gives a handler's edge to the core, stamped with the time the handler's task took.
    pub(super) fn trace_edge(&mut self, e: HandlerEdge) {
        self.core.listener().at = Some(e.at);
        self.core
            .trace_handler(e.begin, e.channel, e.id, e.call_id, e.status);
    }
}
