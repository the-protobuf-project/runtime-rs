//! The call a handler is serving, for a handler that wants to know how it ends.
//!
//! The future of a unary handler is dropped when its call ends (the caller cancelled it, its
//! deadline passed, the session was lost, the link closed), as the context of a Go handler
//! is cancelled with the cause. A handler that has something to do about it besides its
//! drop glue (tell a task of its own, let go of a device) asks here. Both functions answer
//! only inside a handler (and the tasks that run in it, not the ones it spawns): the future
//! [`ended`] returns owns what it needs, so a spawned task may hold it.

use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;

use super::LinkError;
use super::served::{Phase, wait_over};

/// What a handler task can see of its call.
pub(super) struct Call {
    pub(super) phase: watch::Receiver<Phase>,
    pub(super) deadline: Duration,
}

tokio::task_local! {
    pub(super) static CALL: Call;
}

/// Resolves with the status the call ended with (CANCELLED, DEADLINE_EXCEEDED, UNAVAILABLE)
/// or `LinkError::Closed` when the link closed; `None` outside a handler. It is the same
/// answer as [`Served::ended`](super::Served::ended) gives a stream handler.
pub fn ended() -> Option<impl Future<Output = LinkError> + Send + use<>> {
    CALL.try_with(|c| wait_over(c.phase.clone())).ok()
}

/// The deadline the REQUEST of the call carried, as it arrived; `None` outside a handler.
pub fn deadline() -> Option<Duration> {
    CALL.try_with(|c| c.deadline).ok()
}
