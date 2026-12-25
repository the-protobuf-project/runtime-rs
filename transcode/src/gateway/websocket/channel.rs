//! One channel's call (protocol 6.5.3): everything an upgrade request goes through
//! before the `101`, then the existing session, then the status.
//!
//! The demultiplexer ([`super::mux`]) never waits for a call, so each call runs
//! in a task of its own, from its `open` to the completion hooks.

use super::chframes::OpenFrame;
use super::conn::{Final, Why, Wire};
use super::credit::{Budget, Channel};
use super::frames;
use super::phases;
use super::session::{self, Setup};
use crate::codec::CodecEntry;
use crate::error::Error;
use crate::gateway::duplex::Outgoing;
use crate::gateway::gate::Flow;
use crate::gateway::pipeline::Inner;
use crate::gateway::query::Query;
use crate::gateway::upgrade::Routed;
use crate::gateway::{Call, CallStatus, Dispatcher, call_status};
use crate::middleware::{CallCx, Extensions, Metadata, Outcome, RouteCx};
use crate::route::MethodInfo;
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::FutureExt;
use futures_util::future::poll_fn;
use http::{HeaderMap, Method};
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// What the channels of a connection have in common.
pub(super) struct Conn<D> {
    pub(super) inner: Arc<Inner<D>>,
    /// The headers of the upgrade request that middleware sees, before the
    /// `metadata` of an `open` is laid over them.
    pub(super) headers: HeaderMap,
    pub(super) http_method: Method,
    pub(super) peer: Option<SocketAddr>,
    pub(super) codec: &'static CodecEntry,
    pub(super) budget: Arc<Budget>,
    /// Channels counted against the limit: from `open` until the handler has
    /// returned (protocol 6.5.6).
    pub(super) slots: AtomicUsize,
    /// Where a call says it is over, so the demultiplexer forgets it.
    pub(super) done: mpsc::UnboundedSender<u32>,
    pub(super) recv_queue: usize,
}

/// A channel's claim on its slot, and the promise to say it is over, which is
/// kept even when the task is cancelled or panics.
pub(super) struct Ticket<D> {
    conn: Arc<Conn<D>>,
    number: u32,
    slot: bool,
}

impl<D> Ticket<D> {
    pub(super) fn new(conn: &Arc<Conn<D>>, number: u32) -> Self {
        conn.slots.fetch_add(1, Ordering::AcqRel);
        Self {
            conn: Arc::clone(conn),
            number,
            slot: true,
        }
    }

    /// The handler has returned: another channel may take the slot.
    fn release_slot(&mut self) {
        if std::mem::take(&mut self.slot) {
            self.conn.slots.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl<D> Drop for Ticket<D> {
    fn drop(&mut self) {
        self.release_slot();
        let _ = self.conn.done.unbounded_send(self.number);
    }
}

/// The status frame of a failure that ends a channel without its handler, and
/// the failure as rendered, for the completion hooks. `method` and `cx` are
/// known only as far as the call got.
pub(super) fn refusal<D: Dispatcher>(
    inner: &Inner<D>,
    number: u32,
    err: Box<Error>,
    method: Option<&MethodInfo>,
    cx: Option<&CallCx<'_>>,
) -> (Outgoing, Box<Error>) {
    let err = inner.render(err, method, cx.map(|cx| &cx.route));
    if let Some(cx) = cx {
        inner.renderer.observe(&err, cx);
    }
    let status = match method {
        Some(method) => call_status(&inner.table, method, Err(&err)),
        None => CallStatus {
            code: err.code,
            http: err.http,
            close: 0,
            error: Some((*err).clone()),
        },
    };
    let text = frames::status_frame(Some(number), &status, &Metadata::new());
    (Outgoing::Text(Bytes::from(text)), err)
}

/// Writes a status, waiting for room like any frame.
async fn send(queue: &mut mpsc::Sender<Outgoing>, frame: Outgoing) {
    if poll_fn(|cx| queue.poll_ready(cx)).await.is_ok() {
        let _ = queue.start_send(frame);
    }
}

/// Runs the call of a channel, containing a panic in it: the client is owed a
/// status, and the demultiplexer is owed the ticket.
pub(super) async fn run<D: Dispatcher>(
    conn: Arc<Conn<D>>,
    open: OpenFrame,
    routed: Routed,
    started: Instant,
    flow: Arc<Channel>,
    wire: Wire,
    mut ticket: Ticket<D>,
) {
    let mut queue = wire.outgoing.clone();
    let served = AssertUnwindSafe(serve(
        &conn,
        (open, routed),
        started,
        &flow,
        wire,
        &mut queue,
        &mut ticket,
    ))
    .catch_unwind()
    .await;
    if served.is_err() {
        tracing::error!("a channel panicked");
        if !flow.finish() {
            ticket.release_slot();
            let err = Error::panicked(conn.inner.domain, "")
                .with_http(http::StatusCode::INTERNAL_SERVER_ERROR);
            let (frame, _) = refusal(&conn.inner, flow.channel(), Box::new(err), None, None);
            send(&mut queue, frame).await;
        }
    }
}

async fn serve<D: Dispatcher>(
    conn: &Conn<D>,
    (open, routed): (OpenFrame, Routed),
    started: Instant,
    flow: &Arc<Channel>,
    mut wire: Wire,
    queue: &mut mpsc::Sender<Outgoing>,
    ticket: &mut Ticket<D>,
) {
    let inner = &*conn.inner;
    let (domain, number) = (inner.domain, flow.channel());
    let OpenFrame { uri, metadata, .. } = open;

    // A refusal before any middleware ran: its status is all there is.
    macro_rules! refuse {
        ($err:expr, $method:expr) => {{
            let (frame, _) = refusal(inner, number, Box::new($err), $method, None);
            flow.finish();
            ticket.release_slot();
            return send(queue, frame).await;
        }};
    }

    // 1. Routing (protocol 6.4.2) was done by the demultiplexer, which gives a
    // slot only to a path that reaches a method. 5. What the URL binds.
    let Routed {
        method,
        route,
        captures,
    } = routed;
    let name = method.full_name;
    let captures = match captures {
        Ok(captures) => captures,
        Err(err) => refuse!(
            Error::malformed_path(err.field, err.kind.description(), domain, name),
            Some(method)
        ),
    };
    let query = match Query::parse(uri.query().unwrap_or("")) {
        Ok(query) => query,
        Err(reserved) => refuse!(
            Error::reserved_query_parameter(&reserved, domain, name),
            Some(method)
        ),
    };

    // The headers of the upgrade request, with `metadata` laid over: a name set
    // there replaces the header of that name.
    let own;
    let headers = if metadata.is_empty() {
        &conn.headers
    } else {
        let mut laid = conn.headers.clone();
        for (name, value) in metadata {
            laid.insert(name, value);
        }
        own = laid;
        &own
    };
    let mut cx = CallCx {
        route: RouteCx {
            http_method: &conn.http_method,
            uri: &uri,
            headers,
            peer: conn.peer,
            service: method.service,
            method: name,
            pattern: method.pattern,
            template: route.template,
            captures: &captures,
            metadata: Metadata::from_headers(headers, &inner.headers),
            extensions: Extensions::new(),
        },
        started,
        deadline: None,
    };
    let kind = phases::kind_of(route.body, method);
    let codec = conn.codec;
    {
        let call = Call::new(
            &cx,
            &inner.headers,
            inner.codecs.default_codec(),
            method,
            route,
            &query,
            Bytes::new(),
            Some(codec),
            codec,
            domain,
        );
        if let Err(err) = inner.dispatch.preflight(&call) {
            refuse!(*err, Some(method));
        }
    }

    // A failure from here on is the call's own, and reaches the hooks.
    macro_rules! fail {
        ($err:expr) => {{
            let (frame, err) = refusal(inner, number, $err, Some(method), Some(&cx));
            flow.finish();
            ticket.release_slot();
            send(queue, frame).await;
            inner.complete(&cx, &Outcome::Failure(&err));
            return;
        }};
    }
    // A call told to end before its middleware ran skips the middleware and the
    // dispatcher, and still reaches the completion hook, through its status.
    let told = match wire.gone.try_recv() {
        Ok(Some(why)) => Some(why),
        Ok(None) => None,
        Err(_) => Some(Why::Gone),
    };
    if let Some(why) = told {
        let (tell, gone) = futures_channel::oneshot::channel();
        let _ = tell.send(why);
        wire.gone = gone;
    } else {
        if let Err(err) = phases::middleware(inner, &mut cx) {
            fail!(err);
        }
        if !inner.dispatch.supports_websocket(method) {
            fail!(phases::unsupported(domain, method));
        }
        // Before the handler starts, so before anything it sends.
        if poll_fn(|cx| queue.poll_ready(cx)).await.is_ok() {
            flow.commit(queue, flow.state("open"));
        }
    }
    if method.client_stream {
        flow.grant_credit();
    }

    let setup = Setup {
        inner,
        cx: &cx,
        query: &query,
        method,
        route,
        codec,
        kind,
        shutdown: None,
        recv_queue: conn.recv_queue,
        flow: Some(Arc::clone(flow) as Arc<dyn Flow>),
    };
    let (fin, report) = session::run(setup, wire).await;
    // The handler has returned and holds nothing: the slot is free before the
    // client can see the status, and nothing follows it.
    flow.finish();
    ticket.release_slot();
    if let Final::Status { text, .. } = fin {
        send(queue, Outgoing::Text(Bytes::from(text))).await;
    }
    inner.complete(&cx, &session::outcome(&report));
}
