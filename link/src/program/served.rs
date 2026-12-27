//! A streaming call as its handler sees it.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, mpsc, oneshot, watch};

use super::LinkError;
use super::cmd::Cmd;
use super::op::{Body, Op};
use crate::core::Side;
use crate::error::{Error, Status};

/// Why a served call is over before its handler returned.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Over {
    /// The call ended with this status: CANCELLED, DEADLINE_EXCEEDED, UNAVAILABLE, or the
    /// status of a message the peer refused (STREAM_FAILED).
    Status(Status),
    /// The link closed.
    Closed,
}

/// Where a served call is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Running,
    RequestEnded,
    Over(Over),
}

impl Over {
    pub(super) fn error(self) -> LinkError {
        match self {
            Self::Status(s) => LinkError::Status(s),
            Self::Closed => LinkError::Closed,
        }
    }
}

/// One streaming call that arrived, as its handler sees it (spec 7.7). The handler reads
/// the request items with [`Served::recv`] and sends the reply items with [`Served::send`];
/// each `recv` returns the credit of one item to the peer, so a handler that stops reading
/// stops the sender. Dropping it does not end the call: the handler's result does.
pub struct Served {
    /// The payload of the REQUEST: the request of a server-stream call, empty when the
    /// caller streams requests.
    pub request: Vec<u8>,
    /// The deadline the REQUEST carried, as it arrived.
    pub deadline: Duration,
    pub(super) call_id: u32,
    pub(super) channel: usize,
    pub(super) tx: mpsc::UnboundedSender<Cmd>,
    pub(super) items: Mutex<mpsc::Receiver<Vec<u8>>>,
    pub(super) phase: watch::Receiver<Phase>,
}

impl Served {
    /// The next request item and consumes it; `None` after the END. A call that ended early
    /// returns its status (CANCELLED, DEADLINE_EXCEEDED, UNAVAILABLE) after the items that
    /// arrived before.
    pub async fn recv(&self) -> Result<Option<Vec<u8>>, LinkError> {
        if let Some(item) = self.items.lock().await.recv().await {
            let _ = self.tx.send(Cmd::Consume {
                side: Side::Callee,
                call_id: self.call_id,
            });
            return Ok(Some(item));
        }
        match *self.phase.borrow() {
            Phase::RequestEnded => Ok(None),
            Phase::Over(o) => Err(o.error()),
            Phase::Running => Err(LinkError::Closed),
        }
    }

    /// Sends the next reply item, waiting for credit. After the call ended it returns the
    /// status it ended with, and after a message of the call failed (STREAM_FAILED) the
    /// status of that failure: the handler must not go on with a gap in the stream.
    pub async fn send(&self, payload: &[u8]) -> Result<(), LinkError> {
        let (done, rx) = oneshot::channel();
        let op = Op::new(
            self.channel,
            self.call_id,
            payload.to_vec(),
            Body::RItem { done },
        );
        self.tx.send(Cmd::Op(op)).map_err(|_| LinkError::Closed)?;
        match rx.await.map_err(|_| LinkError::Closed)? {
            Err(LinkError::Core(Error::NotFound)) => match *self.phase.borrow() {
                Phase::Over(o) => Err(o.error()),
                _ => Err(LinkError::Core(Error::NotFound)),
            },
            r => r,
        }
    }

    /// Resolves with the status when the call ends before the handler returns: the caller
    /// cancelled it, its deadline passed, the session was lost or a message of it failed.
    pub fn ended(&self) -> impl Future<Output = LinkError> + Send + use<> {
        wait_over(self.phase.clone())
    }
}

/// Resolves when the call is over, with why; the link closing is `Closed`.
pub(super) async fn wait_over(mut phase: watch::Receiver<Phase>) -> LinkError {
    match phase.wait_for(|p| matches!(p, Phase::Over(_))).await {
        Ok(p) => match *p {
            Phase::Over(o) => o.error(),
            _ => LinkError::Closed,
        },
        Err(_) => LinkError::Closed,
    }
}

/// Serves a streaming method. What it returns is the REPLY: the payload of a call with a
/// request stream, empty for the other shapes (status 0 and no payload end a reply stream).
/// An `Err` ends the call with its status.
#[async_trait]
pub trait StreamHandler: Send + Sync + 'static {
    /// Handles one streaming call.
    async fn handle(&self, call: Arc<Served>) -> Result<Vec<u8>, Status>;
}

struct FromFn<F>(F);

#[async_trait]
impl<F, Fut> StreamHandler for FromFn<F>
where
    F: Fn(Arc<Served>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<u8>, Status>> + Send + 'static,
{
    async fn handle(&self, call: Arc<Served>) -> Result<Vec<u8>, Status> {
        (self.0)(call).await
    }
}

/// A stream handler from an async function or closure of the call.
pub fn stream_fn<F, Fut>(f: F) -> Arc<dyn StreamHandler>
where
    F: Fn(Arc<Served>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Vec<u8>, Status>> + Send + 'static,
{
    Arc::new(FromFn(f))
}
