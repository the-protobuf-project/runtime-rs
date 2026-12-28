//! What a handle asks of the task.

use tokio::sync::oneshot;

use super::op::Op;
use crate::core::{Counters, PeerInfo, Side};
use crate::error::Status;

/// How a call ended: the payload of an OK, or the status.
pub(super) type Done = Result<Vec<u8>, Status>;

/// A command for the task that drives the core.
pub(super) enum Cmd {
    /// A send: it goes through the queue of the task.
    Op(Op),
    /// Cancels an issued call and ends what waits on it.
    Cancel(u32),
    /// The application took one item of the incoming stream of a call.
    Consume {
        side: Side,
        call_id: u32,
    },
    Info(oneshot::Sender<PeerInfo>),
    Counters(oneshot::Sender<Counters>),
    /// What the task holds, for the report of a stall.
    Dump(oneshot::Sender<String>),
    Close(oneshot::Sender<()>),
    /// HANDLER_BEGIN or HANDLER_END of a served call, from the task of its handler.
    #[cfg(feature = "trace")]
    Trace(super::trace::HandlerEdge),
}
