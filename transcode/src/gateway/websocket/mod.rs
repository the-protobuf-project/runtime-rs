//! WebSocket (protocol 6.4): a client-streaming or bidirectional call, or a
//! server-streaming one beside HTTP, over an upgraded HTTP/1.1 connection.
//!
//! Three layers, each ignorant of the others' business:
//!
//! - [`admit`], with [`handshake`]: everything that can fail with a real HTTP
//!   status, in the order of 6.4.3, ending in the `101`.
//! - [`conn`]: the connection. Framing, ping, idle and write timeouts, Close.
//!   It hands messages to a session and turns the session's [`conn::Final`]
//!   into the Close.
//! - [`session`]: one call. Frames, the handler, the one status. It sees only
//!   a [`conn::Wire`].
//!
//! One session runs on a connection of 6.4; the seam is [`conn::serve`], which
//! takes the session as a closure over the wire. A channel connection (protocol
//! 6.5) is the same connection around a different session, the demultiplexer
//! [`mux`], which runs each channel's call in the very same [`session`]:
//!
//! - [`channels`]: the upgrade of the endpoint, with no method and no middleware.
//! - [`mux`]: reads every frame, routes it to its channel, starts the calls.
//! - [`channel`]: one call, from its `open` to its status.
//! - [`credit`], [`chframes`]: flow control, and the frames of 6.5.2.
//! - [`phases`]: what a call does before its handler, on a channel or not.

mod admit;
mod channel;
mod channels;
mod chframes;
mod conn;
mod credit;
mod frames;
mod handshake;
mod mux;
mod observe;
mod phases;
mod session;

use crate::gateway::Dispatcher;
use crate::gateway::pipeline::Inner;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

pub(super) use admit::serve;
pub(super) use channels::serve_channels;

/// Limits, timers and origins of WebSocket calls (protocol 6.4.10, 6.4.11).
#[derive(Debug, Clone)]
pub struct WebSocketOptions {
    /// The largest message, fragments counted together; a larger one closes
    /// the connection with `1009`. 4 MiB, as the request body.
    pub max_message_bytes: usize,
    /// How often the server pings. 30 s.
    pub ping_interval: Duration,
    /// How long no frame may arrive before the client counts as gone, with
    /// Close `1001`. Any frame resets it, a Pong included. 60 s.
    pub idle_timeout: Duration,
    /// How long a write may take before the client counts as gone, and how
    /// long the gateway waits for the client's Close. 30 s.
    pub write_timeout: Duration,
    /// Response messages the send queue holds before the handler's send waits.
    pub send_queue: usize,
    /// Request messages the receive buffer holds before the gateway stops
    /// reading.
    pub receive_queue: usize,
    /// Origins allowed besides the request's own (empty by default).
    pub allowed_origins: Vec<String>,
    /// The channels one connection may have open at once (protocol 6.5.6). A
    /// channel counts until its handler has returned. 100.
    pub max_channels: usize,
    /// The bytes of messages a channel connection may have received and no
    /// handler has taken yet (protocol 6.5.4). 16 MiB.
    pub channel_buffer_bytes: usize,
}

impl Default for WebSocketOptions {
    fn default() -> Self {
        Self {
            max_message_bytes: 4 * 1024 * 1024,
            ping_interval: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(30),
            send_queue: 16,
            receive_queue: 16,
            allowed_origins: Vec::new(),
            max_channels: 100,
            channel_buffer_bytes: 16 * 1024 * 1024,
        }
    }
}

/// The options and the shutdown state of a gateway's WebSocket calls.
#[derive(Debug)]
pub(crate) struct State {
    options: WebSocketOptions,
    stop: watch::Sender<bool>,
    open: watch::Sender<usize>,
}

impl Default for State {
    fn default() -> Self {
        Self::new(WebSocketOptions::default())
    }
}

impl State {
    pub(crate) fn new(options: WebSocketOptions) -> Self {
        Self {
            options,
            stop: watch::channel(false).0,
            open: watch::channel(0).0,
        }
    }

    pub(super) fn options(&self) -> &WebSocketOptions {
        &self.options
    }

    pub(super) fn stopped(&self) -> bool {
        *self.stop.borrow()
    }

    pub(super) fn watch_stop(&self) -> watch::Receiver<bool> {
        self.stop.subscribe()
    }

    pub(crate) fn shutdown(&self) {
        self.stop.send_replace(true);
    }

    pub(crate) fn open(&self) -> usize {
        *self.open.borrow()
    }

    pub(crate) async fn closed(&self) {
        let _ = self.open.subscribe().wait_for(|n| *n == 0).await;
    }
}

/// Counts a call as open until it is dropped.
pub(super) struct Open<D: Dispatcher>(Arc<Inner<D>>);

impl<D: Dispatcher> Open<D> {
    pub(super) fn new(inner: Arc<Inner<D>>) -> Self {
        inner.ws.open.send_modify(|n| *n += 1);
        Self(inner)
    }
}

impl<D: Dispatcher> Drop for Open<D> {
    fn drop(&mut self) {
        self.0.ws.open.send_modify(|n| *n -= 1);
    }
}
