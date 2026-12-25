//! The upgrade of a channel connection (protocol 6.5.1): the handshake, the
//! Origin and the subprotocol of 6.4.3 steps 2 to 4, and the `101`.
//!
//! No method is reached and no middleware runs here: both run for each channel,
//! when it is opened.

use super::Open;
use super::channel::Conn;
use super::conn::{self, Limits};
use super::credit::Budget;
use super::handshake::{self, Handshake, Subprotocol};
use super::mux::Mux;
use crate::error::Error;
use crate::gateway::Dispatcher;
use crate::gateway::body::{Event, Sink};
use crate::gateway::pipeline::Inner;
use futures_channel::mpsc;
use http::StatusCode;
use http::request::Parts;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

/// Steps 2 to 4 of protocol 6.4.3, then the `101` and the connection.
pub(in crate::gateway) async fn serve_channels<D: Dispatcher>(
    inner: &Arc<Inner<D>>,
    mut parts: Parts,
    _started: Instant,
    sink: &mut Sink,
) {
    // The connection is no method's, so its failures name none.
    let (domain, label) = (inner.domain, "");
    macro_rules! refuse {
        ($err:expr) => {
            return inner.reject(sink, $err, None).await
        };
    }
    if inner.ws.stopped() {
        refuse!(Error::shutting_down(domain, label));
    }
    let accept = match handshake::check(&parts.headers) {
        Ok(accept) => accept,
        Err(Handshake::Malformed) => refuse!(Error::malformed_handshake(domain, label)),
        Err(Handshake::Version) => refuse!(Error::unsupported_websocket_version(domain, label)),
    };
    let options = inner.ws.options();
    if !handshake::origin_allowed(&parts.headers, &options.allowed_origins) {
        refuse!(Error::origin_not_allowed(domain, label));
    }
    let negotiated = match handshake::negotiate_channels(&parts.headers, &inner.codecs) {
        Ok(negotiated) => negotiated,
        Err(Subprotocol::NotSupported) => refuse!(Error::subprotocol_not_supported(domain, label)),
        Err(Subprotocol::MalformedBearer) => refuse!(Error::malformed_bearer(domain, label)),
    };
    let Some(on_upgrade) = parts.extensions.remove::<OnUpgrade>() else {
        refuse!(Error::upgrade_unavailable(domain, label));
    };

    let head = handshake::switching(&accept, negotiated.answer);
    let (done_tx, done_rx) = mpsc::unbounded();
    let conn = Arc::new(Conn {
        inner: Arc::clone(inner),
        headers: handshake::forwardable(&parts.headers, negotiated.bearer.as_deref()),
        http_method: parts.method.clone(),
        peer: parts.extensions.get::<SocketAddr>().copied(),
        codec: negotiated.codec,
        budget: Arc::new(Budget::new(options.channel_buffer_bytes)),
        slots: AtomicUsize::new(0),
        done: done_tx,
        recv_queue: options.receive_queue,
    });
    // The connection counts as one open call until its last channel is over.
    let open = Open::new(Arc::clone(inner));
    tokio::spawn(async move {
        run(conn, done_rx, on_upgrade).await;
        drop(open);
    });
    sink.send(Event::Head(StatusCode::SWITCHING_PROTOCOLS, head))
        .await;
}

/// Waits for the connection, then serves it.
async fn run<D: Dispatcher>(
    conn: Arc<Conn<D>>,
    done: mpsc::UnboundedReceiver<u32>,
    on_upgrade: OnUpgrade,
) {
    // The `101` never reached the client: it went away, and no call was begun.
    let Ok(upgraded) = on_upgrade.await else {
        return;
    };
    let options = conn.inner.ws.options();
    let limits = Limits {
        max_message: options.max_message_bytes,
        ping: options.ping_interval,
        idle: options.idle_timeout,
        write: options.write_timeout,
        queue: (options.receive_queue, options.send_queue),
    };
    let stop = conn.inner.ws.watch_stop();
    conn::serve(TokioIo::new(upgraded), limits, |wire| {
        Mux::new(conn, wire, done, stop).run()
    })
    .await;
}
