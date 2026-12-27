//! The contract of a link, the same for every transport.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::broadcast;

use super::{Handler, LinkError, Method, Stop, Stream, StreamHandler, Subscription, Topic};
use crate::core::{Counters, Event, PeerInfo, State};

/// A link as a program uses it. [`connect`](super::connect) and [`using`](super::using)
/// return it as `Arc<dyn Link>`.
#[async_trait]
pub trait Link: Send + Sync {
    /// Sends a message. Without `acknowledged` it returns when the core has queued it;
    /// with it, when the peer has acknowledged it or the retries ran out.
    async fn publish(&self, topic: Topic, payload: &[u8]) -> Result<(), LinkError>;

    /// Listens to a topic. Any number of subscriptions of one topic are allowed and each
    /// gets every message; an acknowledged message goes to all or to none.
    fn subscribe(&self, topic: Topic) -> Result<Subscription, LinkError>;

    /// Calls a method and waits for the reply. Dropping the future cancels the call.
    async fn call(&self, method: Method, request: &[u8]) -> Result<Vec<u8>, LinkError>;

    /// Serves a method until the returned [`Stop`] is dropped: keep the guard in a variable,
    /// `let _ = link.serve(..)` serves nothing.
    fn serve(&self, method: Method, handler: Arc<dyn Handler>) -> Result<Stop, LinkError>;

    /// Starts a streaming call (spec 7.7). `request` is the payload of the REQUEST: the
    /// request of a server-stream call, empty when the caller streams requests. It returns
    /// when the core took the REQUEST; UNSUPPORTED when either stream window is 0. The
    /// deadline of the method covers the whole stream; dropping the [`Stream`] cancels it.
    async fn open_stream(&self, method: Method, request: &[u8]) -> Result<Stream, LinkError>;

    /// Serves a streaming method until the returned [`Stop`] is dropped (keep the guard, as
    /// for [`Link::serve`]).
    fn serve_stream(
        &self,
        method: Method,
        handler: Arc<dyn StreamHandler>,
    ) -> Result<Stop, LinkError>;

    /// The state of the session.
    fn state(&self) -> State;

    /// Waits until the session is open; fails if the link ends first.
    async fn wait_open(&self) -> Result<(), LinkError>;

    /// The events of the core, from the moment of the call on.
    fn events(&self) -> broadcast::Receiver<Event>;

    /// What is known of the peer.
    async fn info(&self) -> Result<PeerInfo, LinkError>;

    /// The counters of the core.
    async fn counters(&self) -> Result<Counters, LinkError>;

    /// What the task holds, in a few lines: its state, the sends that wait, the calls
    /// open on each side and the counters that are not zero. For the report of a stall.
    async fn dump(&self) -> String;

    /// Closes the session and stops the task; a link that owns its transport closes it.
    /// Closing twice is not an error.
    async fn close(&self) -> Result<(), LinkError>;
}
