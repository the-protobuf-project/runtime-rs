//! Running a handler on a task of its own and sending its result.

use tokio::sync::mpsc;

use super::cmd::Cmd;
use super::current::{CALL, Call};
use super::op::{Body, Op};
use super::served::wait_over;
use crate::error::Status;

/// What a handler's task gives back: its result, and with the feature `trace` its moments too.
#[cfg(feature = "trace")]
pub(super) type Handled = super::trace::Handled;
/// What a handler's task gives back: its result.
#[cfg(not(feature = "trace"))]
pub(super) type Handled = Result<Vec<u8>, Status>;

/// Runs a handler on its own task and sends its result as the REPLY. A panic is INTERNAL,
/// as is an error that is OK or above 16. With `call` (a unary handler) the future is dropped
/// when the call ends before it does, and no reply goes: the core has freed the call.
pub(super) fn reply_when_done(
    tx: mpsc::UnboundedSender<Cmd>,
    channel: usize,
    call_id: u32,
    call: Option<Call>,
    fut: impl std::future::Future<Output = Handled> + Send + 'static,
) {
    tokio::spawn(async move {
        let done = match call {
            None => tokio::spawn(fut).await,
            Some(call) => {
                let over = wait_over(call.phase.clone());
                let mut task = tokio::spawn(CALL.scope(call, fut));
                tokio::select! {
                    biased;
                    _ = over => {
                        task.abort();
                        return;
                    }
                    r = &mut task => r,
                }
            }
        };
        #[cfg(feature = "trace")]
        let (done, handler) = match done {
            Ok((r, t)) => (Ok(r), t),
            Err(e) => (Err(e), None),
        };
        let (status, payload) = match done {
            Ok(Ok(p)) => (0, p),
            Ok(Err(Status(s))) if (1..=16).contains(&s) => (u32::from(s), Vec::new()),
            _ => (u32::from(Status::INTERNAL.0), Vec::new()),
        };
        let op = Op::new(channel, call_id, payload, Body::Reply { status });
        #[cfg(feature = "trace")]
        op.handler.set(handler);
        let _ = tx.send(Cmd::Op(op));
    });
}
