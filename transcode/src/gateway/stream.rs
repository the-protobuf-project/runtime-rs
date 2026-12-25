//! The handle a streaming dispatcher writes messages through.

use super::body::{Event, Sink};
use super::duplex::Sender;
use crate::codec::{self, CodecEntry, Payload};
use crate::error::{Code, Error, Result};
use crate::stream::StreamWriter;
use bytes::{Bytes, BytesMut};

/// Where a stream's messages go.
#[derive(Debug)]
enum Target<'s> {
    /// The body of an HTTP response, framed as protocol 6.1 says.
    Http {
        /// The state machine enforcing protocol §6.2.
        writer: StreamWriter,
        sink: &'s mut Sink,
    },
    /// The open WebSocket of protocol 6.4, one message per frame.
    #[cfg_attr(not(feature = "websocket"), allow(dead_code))]
    Socket(Sender),
}

/// Writes the messages of a server-streaming call.
///
/// It exists so a dispatcher cannot commit the status line by accident: there
/// is no way to reach the connection through it, and the head goes out with the
/// first [`Stream::send`] rather than when the stream opens. A failure before
/// that therefore still has a real status — which covers authorization,
/// validation, quota and not-found, the overwhelming majority of real failures.
///
/// The same handle serves a WebSocket call (protocol 6.4): a handler written for
/// HTTP streaming serves both, and a message becomes one frame there. The
/// status line was spent by the `101`, so a failure is a `status` frame instead.
#[derive(Debug)]
pub struct Stream<'s> {
    target: Target<'s>,
    codec: &'static CodecEntry,
    domain: &'static str,
    method: &'static str,
}

impl<'s> Stream<'s> {
    pub(crate) fn new(
        sink: &'s mut Sink,
        codec: &'static CodecEntry,
        domain: &'static str,
        method: &'static str,
    ) -> Self {
        Self {
            target: Target::Http {
                writer: StreamWriter::new(codec.framing, codec.content_type()),
                sink,
            },
            codec,
            domain,
            method,
        }
    }

    /// A stream over an open WebSocket.
    #[cfg(feature = "websocket")]
    pub(crate) fn socket(
        sender: Sender,
        codec: &'static CodecEntry,
        domain: &'static str,
        method: &'static str,
    ) -> Stream<'static> {
        Stream {
            target: Target::Socket(sender),
            codec,
            domain,
            method,
        }
    }

    /// The writer's state once the dispatcher is done.
    pub(crate) fn into_writer(self) -> StreamWriter {
        match self.target {
            Target::Http { writer, .. } => writer,
            Target::Socket(_) => StreamWriter::new(self.codec.framing, self.codec.content_type()),
        }
    }

    /// Encodes and writes one message with the negotiated codec, committing the
    /// status line if it is the first.
    ///
    /// # Errors
    ///
    /// The message could not be encoded, or the client went away. Either way
    /// the dispatcher should return the error: it ends the stream, and how it
    /// ends is this crate's decision.
    pub async fn send<M: Payload>(&mut self, message: &M) -> Result<()> {
        let mut buf = BytesMut::new();
        codec::payload::encode(self.codec, message, &mut buf)
            .map_err(|err| Box::new(err.into_gateway_error(self.domain, self.method)))?;
        self.send_encoded(&buf).await
    }

    /// Writes one already-encoded message, committing the status line if it is
    /// the first.
    ///
    /// # Errors
    ///
    /// `CANCELLED` when the client went away.
    pub async fn send_encoded(&mut self, encoded: &[u8]) -> Result<()> {
        let (writer, sink) = match &mut self.target {
            Target::Http { writer, sink } => (writer, sink),
            Target::Socket(sender) => return sender.send_encoded(encoded).await,
        };
        let first = !writer.committed();
        let frame = writer.message(encoded);
        if first {
            let head = Event::Head(writer.status(), writer.headers());
            if !sink.send(head).await {
                return Err(self.gone());
            }
        }
        if !sink.send(Event::Data(Bytes::from(frame))).await {
            return Err(self.gone());
        }
        Ok(())
    }

    /// Writes a keepalive frame, for framings that have one.
    ///
    /// A dispatcher calls it on an idle timer: an SSE connection that is merely
    /// waiting looks identical to one that has died, and intermediaries reap
    /// it. Before the first message there is no body to keep alive, so it does
    /// nothing. Over a WebSocket the gateway pings on its own interval, so it
    /// does nothing there either.
    pub async fn keepalive(&mut self) {
        let Target::Http { writer, sink } = &mut self.target else {
            return;
        };
        if !writer.committed() {
            return;
        }
        if let Some(frame) = writer.keepalive() {
            // A failed keepalive means the peer is gone, which the next send
            // reports properly.
            let _ = sink.send(Event::Data(Bytes::from(frame))).await;
        }
    }

    /// Whether the status line has gone out. Over a WebSocket it went out with
    /// the `101`, before the handler started.
    #[must_use]
    pub const fn committed(&self) -> bool {
        match &self.target {
            Target::Http { writer, .. } => writer.committed(),
            Target::Socket(_) => true,
        }
    }

    fn gone(&self) -> Box<Error> {
        Box::new(
            Error::new(Code::Cancelled, "The client went away.").with_error_info(
                "CANCELLED",
                self.domain,
                [("method".into(), self.method.into())],
            ),
        )
    }
}
