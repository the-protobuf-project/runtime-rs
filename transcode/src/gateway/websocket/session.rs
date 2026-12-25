//! One call's session: the frames of protocol 6.4.5 and 6.4.6, the handler, and
//! the single status that ends them.
//!
//! It reads messages from, and writes messages to, the [`Wire`] the connection
//! gives it, and returns what the connection should do about the end as a
//! [`Final`]. It never closes anything and never touches the socket.

use super::conn::{Event, Final, Why, Wire};
use super::frames::{self, Frame};
use crate::codec::{CodecEntry, payload};
use crate::error::{Error, Result};
use crate::gateway::duplex::{Duplex, Inbound};
use crate::gateway::gate::Flow;
use crate::gateway::pipeline::Inner;
use crate::gateway::query::Query;
use crate::gateway::{Call, Dispatcher, Stream, call_status};
use crate::middleware::{CallCx, Outcome};
use crate::route::{MethodInfo, Route};
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::future::{BoxFuture, pending, poll_fn};
use futures_util::{FutureExt, StreamExt};
use http::StatusCode;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, PoisonError};
use tokio::sync::watch;
use tokio::time::sleep;

/// How the method takes requests (protocol 6.4.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// Server streaming, the rule has a body: exactly one message.
    OneMessage,
    /// Server streaming, no body: no message.
    NoMessage,
    /// Client streaming.
    Client,
    /// Bidirectional.
    Bidi,
}

/// What the session needs to know of the call.
pub(super) struct Setup<'a, D> {
    pub(super) inner: &'a Inner<D>,
    pub(super) cx: &'a CallCx<'a>,
    pub(super) query: &'a Query,
    pub(super) method: &'static MethodInfo,
    pub(super) route: &'static Route,
    pub(super) codec: &'static CodecEntry,
    pub(super) kind: Kind,
    /// Where shutdown is announced. A call on a channel hears of it through
    /// its wire instead, from the connection that owns every channel.
    pub(super) shutdown: Option<watch::Receiver<bool>>,
    pub(super) recv_queue: usize,
    /// On a channel: its flow control, and the number its frames carry.
    pub(super) flow: Option<Arc<dyn Flow>>,
}

/// How the call ended, for the completion phase.
pub(super) struct Report {
    pub(super) failure: Option<Box<Error>>,
    pub(super) success: StatusCode,
}

/// What ends the call before the handler does.
enum Ended {
    Gone,
    Deadline,
    Shutdown,
    Frame(Box<Error>),
    Wrong(u16, &'static str),
    /// The client gave the call up, or broke a rule of the channel.
    Told(Why),
}

/// Runs the session of one call.
pub(super) async fn run<D: Dispatcher>(setup: Setup<'_, D>, wire: Wire) -> (Final, Report) {
    let Setup {
        inner,
        cx,
        query,
        method,
        route,
        codec,
        kind,
        shutdown,
        recv_queue,
        flow,
    } = setup;
    let (domain, name) = (inner.domain, method.full_name);
    let single = kind == Kind::Client;
    let channel = flow.as_ref().map(|flow| flow.channel());
    let (mut duplex, link) =
        Duplex::open_on(codec, domain, name, single, recv_queue, wire.outgoing, flow);
    let held = link.held;
    let mut guard = Guard {
        gone: wire.gone,
        deadline: cx
            .deadline
            .map(|d| Box::pin(sleep(d.saturating_sub(cx.elapsed())))),
        shutdown,
        pump: Box::pin(pump(
            wire.incoming,
            link.inbound,
            codec,
            kind,
            (domain, name),
        )),
        done: false,
    };

    let run = Run {
        inner,
        cx,
        method,
        channel,
    };
    let first = if kind == Kind::OneMessage {
        match guard.run(duplex.recv()).await {
            Ok(Ok(Some(message))) => message,
            Ok(_) => Bytes::new(),
            Err(ended) => return run.end(ended, None),
        }
    } else {
        Bytes::new()
    };

    let call = Call::new(
        cx,
        &inner.headers,
        inner.codecs.default_codec(),
        method,
        route,
        query,
        first,
        Some(codec),
        codec,
        domain,
    );
    let handler = async {
        if matches!(kind, Kind::OneMessage | Kind::NoMessage) {
            let mut out = Stream::socket(duplex.sender(), codec, domain, name);
            inner.dispatch.dispatch_stream(&call, &mut out).await
        } else {
            inner.dispatch.dispatch_duplex(&call, &mut duplex).await
        }
    };
    let ran = guard.run(AssertUnwindSafe(handler).catch_unwind()).await;
    let result = match ran {
        // The one response of a client-streaming call goes out only now that
        // the handler succeeded, just before the status.
        Ok(Ok(Ok(()))) if single => {
            let response = held.lock().unwrap_or_else(PoisonError::into_inner).take();
            match response {
                None => Err(Box::new(Error::missing_response(domain, name))),
                Some(frame) => {
                    let mut sender = duplex.sender();
                    match guard.run(sender.push(frame, true)).await {
                        Ok(sent) => sent,
                        Err(ended) => {
                            return run.end(ended, Some(duplex.take_trailers()));
                        }
                    }
                }
            }
        }
        Ok(Ok(result)) => result,
        Ok(Err(_)) => {
            tracing::error!(method = name, "a handler panicked");
            // The gateway's own error: an override of INTERNAL moves the close
            // code, never the status of the error object.
            Err(Box::new(
                Error::panicked(domain, "").with_http(http::StatusCode::INTERNAL_SERVER_ERROR),
            ))
        }
        Err(ended) => return run.end(ended, Some(duplex.take_trailers())),
    };
    run.finish(result, &duplex.take_trailers())
}

/// What ends a call: the pieces of the call its status is built from.
struct Run<'a, D> {
    inner: &'a Inner<D>,
    cx: &'a CallCx<'a>,
    method: &'static MethodInfo,
    /// The number of the channel, which the status frame names.
    channel: Option<u32>,
}

impl<D: Dispatcher> Run<'_, D> {
    /// The session's end when the call did not end by the handler's return.
    fn end(&self, ended: Ended, trailers: Option<crate::middleware::Metadata>) -> (Final, Report) {
        let (inner, method) = (self.inner, self.method);
        let (domain, name) = (inner.domain, method.full_name);
        let trailers = trailers.unwrap_or_default();
        let failure = match ended {
            Ended::Frame(err) => err,
            Ended::Deadline => Box::new(Error::deadline_expired(domain, name)),
            Ended::Shutdown | Ended::Told(Why::Shutdown) => {
                Box::new(Error::shutting_down(domain, name))
            }
            // The client gave the call up: it is told, unless a status was
            // already decided, which it was not, or this would not be here.
            Ended::Told(Why::Cancel) => Box::new(Error::channel_cancelled(domain, name)),
            Ended::Told(Why::CreditExceeded) => Box::new(Error::credit_exceeded(domain, name)),
            Ended::Told(Why::BufferFull) => Box::new(Error::buffer_full(domain, name)),
            Ended::Told(Why::Malformed) => Box::new(Error::malformed_channel_frame(domain, name)),
            Ended::Gone | Ended::Told(_) | Ended::Wrong(..) => {
                let err = inner.render(
                    Box::new(Error::client_went_away(domain, name)),
                    Some(method),
                    Some(&self.cx.route),
                );
                let fin = match ended {
                    Ended::Wrong(code, reason) => Final::Protocol(code, reason),
                    _ => Final::Cancelled,
                };
                let success = call_status(&inner.table, method, Ok(())).http;
                return (
                    fin,
                    Report {
                        failure: Some(err),
                        success,
                    },
                );
            }
        };
        self.finish(Err(failure), &trailers)
    }

    /// The status frame of a result, and the report for the completion phase.
    fn finish(
        &self,
        result: Result<()>,
        trailers: &crate::middleware::Metadata,
    ) -> (Final, Report) {
        let (inner, method) = (self.inner, self.method);
        let failure = result.err().map(|err| {
            let err = inner.render(err, Some(method), Some(&self.cx.route));
            inner.renderer.observe(&err, self.cx);
            err
        });
        let status = call_status(&inner.table, method, failure.as_deref().map_or(Ok(()), Err));
        let fin = Final::Status {
            text: frames::status_frame(self.channel, &status, trailers),
            close: status.close,
            reason: status.code.as_str().to_owned(),
        };
        (
            fin,
            Report {
                failure,
                success: status.http,
            },
        )
    }
}

/// Runs a future of the call while watching what can end it.
struct Guard<'a> {
    gone: futures_channel::oneshot::Receiver<Why>,
    deadline: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    shutdown: Option<watch::Receiver<bool>>,
    pump: BoxFuture<'a, Ended>,
    done: bool,
}

impl Guard<'_> {
    async fn run<F: Future>(&mut self, work: F) -> std::result::Result<F::Output, Ended> {
        tokio::select! {
            biased;
            ended = self.watch() => Err(ended),
            out = work => Ok(out),
        }
    }

    /// Resolves with what ended the call; never, once it has said so.
    async fn watch(&mut self) -> Ended {
        if self.done {
            return pending().await;
        }
        let deadline = async {
            match self.deadline.as_mut() {
                Some(sleep) => sleep.await,
                None => pending().await,
            }
        };
        let shutdown = async {
            match self.shutdown.as_mut() {
                Some(stop) => {
                    let _ = stop.wait_for(|stop| *stop).await;
                }
                None => pending().await,
            }
        };
        let ended = tokio::select! {
            biased;
            why = &mut self.gone => match why {
                Ok(why @ (Why::Cancel | Why::Shutdown | Why::CreditExceeded | Why::BufferFull | Why::Malformed)) => Ended::Told(why),
                _ => Ended::Gone,
            },
            ended = &mut self.pump => ended,
            () = deadline => Ended::Deadline,
            () = shutdown => Ended::Shutdown,
        };
        self.done = true;
        ended
    }
}

/// Turns the client's messages into requests (protocol 6.4.5, 6.4.6), checking
/// each against what the method takes.
async fn pump(
    mut incoming: mpsc::Receiver<Event>,
    mut inbound: mpsc::Sender<Inbound>,
    codec: &'static CodecEntry,
    kind: Kind,
    (domain, method): (&'static str, &'static str),
) -> Ended {
    let binary = payload::is_binary(codec);
    let (mut ended, mut messages) = (false, 0usize);
    loop {
        let Some(event) = incoming.next().await else {
            return pending().await;
        };
        let frame = match event {
            Event::Binary(_) if !binary => return Ended::Wrong(1003, "unsupported data"),
            Event::Binary(bytes) => Frame::Message(bytes),
            Event::Text(text) => match frames::parse(&text) {
                Frame::Message(_) if binary => return Ended::Wrong(1003, "unsupported data"),
                frame => frame,
            },
            Event::Frame(frame) => frame,
        };
        let fail = |err: Error| Ended::Frame(Box::new(err));
        if ended {
            return fail(Error::message_after_end(domain, method));
        }
        let item = match frame {
            Frame::Malformed => return fail(Error::malformed_frame(domain, method)),
            Frame::End => {
                ended = true;
                if kind == Kind::OneMessage && messages == 0 {
                    return fail(Error::missing_message(domain, method));
                }
                Inbound::End
            }
            Frame::Message(bytes) => {
                match (kind, messages) {
                    (Kind::NoMessage, _) => {
                        return fail(Error::unexpected_message(false, domain, method));
                    }
                    (Kind::OneMessage, 1..) => {
                        return fail(Error::unexpected_message(true, domain, method));
                    }
                    _ => {}
                }
                messages += 1;
                Inbound::Message(bytes)
            }
        };
        // A handler that stopped reading leaves the messages unread.
        if poll_fn(|cx| inbound.poll_ready(cx)).await.is_ok() {
            let _ = inbound.start_send(item);
        }
    }
}

/// The outcome the completion phase sees.
pub(super) fn outcome(report: &Report) -> Outcome<'_> {
    match &report.failure {
        Some(err) => Outcome::Failure(err),
        None => Outcome::Success(report.success),
    }
}
