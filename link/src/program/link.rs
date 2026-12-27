//! The contract of a link, the same for every transport.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::broadcast;

use super::{Handler, LinkError, Method, Stop, Subscription, Topic};
use crate::core::{Counters, Event, PeerInfo, State};

/// A link as a program uses it. [`connect`](super::connect) and [`using`](super::using)
/// return it as `Arc<dyn Link>`.
#[async_trait]
pub trait Link: Send + Sync {
    /// Sends a message. Without `acknowledged` it returns when the core has queued it;
    /// with it, when the peer has acknowledged it or the retries ran out.
    async fn publish(&self, topic: Topic, payload: &[u8]) -> Result<(), LinkError>;

    /// Listens to a topic. The messages of a topic go to every live subscription.
    fn subscribe(&self, topic: Topic) -> Result<Subscription, LinkError>;

    /// Calls a method and waits for the reply. Dropping the future cancels the call.
    async fn call(&self, method: Method, request: &[u8]) -> Result<Vec<u8>, LinkError>;

    /// Serves a method until the returned [`Stop`] is dropped.
    fn serve(&self, method: Method, handler: Arc<dyn Handler>) -> Result<Stop, LinkError>;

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

    /// Closes the session and stops the task; a link that owns its transport closes it.
    /// Closing twice is not an error.
    async fn close(&self) -> Result<(), LinkError>;
}
