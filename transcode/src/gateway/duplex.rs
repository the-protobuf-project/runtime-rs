//! The handle a client-streaming or bidirectional dispatcher reads and writes
//! through (protocol 6.4.6).
//!
//! It is made of two channels and knows no socket, so the crate needs no
//! runtime for it. The connection that feeds it, when the `websocket` feature
//! is on, holds the other ends: it pushes each assembled request message in,
//! and writes each response message out. Both are bounded, so a slow client
//! slows the handler rather than growing the gateway's memory (6.4.10).
#![cfg_attr(not(feature = "websocket"), allow(dead_code))]

use super::gate::{Credit, Flow};
use crate::codec::{self, CodecEntry, Payload, payload};
use crate::error::{Error, Result};
use crate::middleware::Metadata;
use bytes::{Bytes, BytesMut};
use futures_channel::mpsc;
use futures_util::StreamExt;
use futures_util::future::poll_fn;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The one response of a client-streaming call, held until the handler has
/// returned `Ok` (protocol 6.4.6): a call that fails sends none.
pub(crate) type Held = Arc<Mutex<Option<Outgoing>>>;

/// What the connection hands the handler.
#[derive(Debug)]
pub(crate) enum Inbound {
    /// One assembled request message: the raw JSON of the `message` key, or
    /// the bytes of a binary message.
    Message(Bytes),
    /// The client sent `end`.
    End,
}

/// What the handler hands the connection: one response message, already in the
/// frame it travels in.
#[derive(Debug)]
pub(crate) enum Outgoing {
    /// A text message, `{"message":...}`.
    Text(Bytes),
    /// A binary message: exactly one serialized message.
    Binary(Bytes),
}

/// The connection's ends of the channels.
#[derive(Debug)]
pub(crate) struct Link {
    /// Where assembled request messages go.
    pub(crate) inbound: mpsc::Sender<Inbound>,
    /// The held response of a client-streaming call.
    pub(crate) held: Held,
}

/// Reads the request messages of a call.
#[derive(Debug)]
pub struct Receiver {
    rx: mpsc::Receiver<Inbound>,
    ended: bool,
    codec: &'static CodecEntry,
    domain: &'static str,
    method: &'static str,
    /// On a channel: where a taken message is accounted and credit granted.
    flow: Option<(Arc<dyn Flow>, mpsc::Sender<Outgoing>)>,
}

/// Writes the response messages of a call. Cheap to clone, and owned, so a
/// bidirectional handler can hand one to a task of its own.
#[derive(Debug, Clone)]
pub struct Sender {
    tx: mpsc::Sender<Outgoing>,
    codec: &'static CodecEntry,
    domain: &'static str,
    method: &'static str,
    /// Responses sent so far, shared by every clone.
    sent: Arc<AtomicUsize>,
    /// Whether the method answers with exactly one message (client streaming),
    /// which is then held in `held` rather than written.
    single: bool,
    held: Held,
    /// On a channel: the credit a send needs, and where it may be queued.
    flow: Option<Arc<dyn Flow>>,
    /// What every text frame starts with: `{"message":`, or on a channel
    /// `{"channel":N,"message":`.
    head: Bytes,
}

/// The two directions of a WebSocket call.
///
/// A client-streaming handler reads with [`Duplex::recv`] until it returns
/// `None`, then sends its one response. A bidirectional one reads and writes
/// as it likes: [`Duplex::split`] lends both halves at once, and
/// [`Duplex::sender`] hands out an owned writer. The handler never sees
/// `end` as a message, only as the end of `recv`, and never the status: it
/// returns its `Result`, and the gateway sends the `status` frame (6.4.7).
#[derive(Debug)]
pub struct Duplex<'c> {
    receiver: Receiver,
    sender: Sender,
    trailers: Metadata,
    call: PhantomData<&'c ()>,
}

impl Duplex<'_> {
    /// Opens the request channel of a call, with room for `inbound` messages;
    /// the responses go out through `out_tx`, which the connection owns.
    #[cfg(test)]
    pub(crate) fn open(
        codec: &'static CodecEntry,
        domain: &'static str,
        method: &'static str,
        single: bool,
        inbound: usize,
        out_tx: mpsc::Sender<Outgoing>,
    ) -> (Self, Link) {
        Self::open_on(codec, domain, method, single, inbound, out_tx, None)
    }

    /// As [`Duplex::open`], for a call on a channel: `flow` meters what it
    /// takes and what it sends, and its frames carry the channel's number.
    pub(crate) fn open_on(
        codec: &'static CodecEntry,
        domain: &'static str,
        method: &'static str,
        single: bool,
        inbound: usize,
        out_tx: mpsc::Sender<Outgoing>,
        flow: Option<Arc<dyn Flow>>,
    ) -> (Self, Link) {
        let head = flow.as_ref().map_or_else(
            || Bytes::from_static(b"{\"message\":"),
            |flow| Bytes::from(format!("{{\"channel\":{},\"message\":", flow.channel())),
        );
        let (in_tx, in_rx) = mpsc::channel(inbound);
        let sent = Arc::new(AtomicUsize::new(0));
        let held = Held::default();
        let duplex = Duplex {
            receiver: Receiver {
                rx: in_rx,
                ended: false,
                codec,
                domain,
                method,
                flow: flow.clone().map(|flow| (flow, out_tx.clone())),
            },
            sender: Sender {
                tx: out_tx,
                codec,
                domain,
                method,
                sent,
                single,
                held: Arc::clone(&held),
                flow,
                head,
            },
            trailers: Metadata::new(),
            call: PhantomData,
        };
        let link = Link {
            inbound: in_tx,
            held,
        };
        (duplex, link)
    }

    /// The next request message, still encoded: the raw JSON of the `message`
    /// key under `transcode.v1.json`, the bytes of the binary message under
    /// `transcode.v1.proto`. `None` once the client has sent `end`.
    ///
    /// # Errors
    ///
    /// `CANCELLED` when the client went away.
    pub async fn recv(&mut self) -> Result<Option<Bytes>> {
        self.receiver.recv().await
    }

    /// The next request message, decoded with the call's codec.
    ///
    /// Every message is a whole request, as the body of an HTTP request would
    /// be, so a URL-bound field (a capture or a query parameter) is set on it
    /// as a handler sets it on a decoded body: in the loop, once per message.
    ///
    /// # Errors
    ///
    /// The error an HTTP body gets for the same fault (`MALFORMED_BODY`, or the
    /// field violations of the codec), or `CANCELLED` when the client went
    /// away.
    pub async fn recv_message<M: Payload>(&mut self) -> Result<Option<M>> {
        self.receiver.recv_message().await
    }

    /// Encodes and writes one response message with the call's codec.
    ///
    /// # Errors
    ///
    /// The message could not be encoded, or the client went away; the handler
    /// should return the error.
    pub async fn send<M: Payload>(&mut self, message: &M) -> Result<()> {
        self.sender.send(message).await
    }

    /// Writes one already-encoded response message.
    ///
    /// # Errors
    ///
    /// `CANCELLED` when the client went away; `INTERNAL` when a client-streaming
    /// handler sends a second message.
    pub async fn send_encoded(&mut self, encoded: &[u8]) -> Result<()> {
        self.sender.send_encoded(encoded).await
    }

    /// Both halves at once, for a handler that reads and writes concurrently.
    pub fn split(&mut self) -> (&mut Receiver, &mut Sender) {
        (&mut self.receiver, &mut self.sender)
    }

    /// An owned writer, which outlives this borrow of the call.
    #[must_use]
    pub fn sender(&self) -> Sender {
        self.sender.clone()
    }

    /// The response trailers, sent in the `trailers` of the `status` frame
    /// under their metadata names (protocol 7).
    pub fn trailers(&mut self) -> &mut Metadata {
        &mut self.trailers
    }

    /// Takes the trailers the handler set.
    pub(crate) fn take_trailers(&mut self) -> Metadata {
        std::mem::take(&mut self.trailers)
    }
}

impl Receiver {
    /// The next request message, still encoded. See [`Duplex::recv`].
    ///
    /// # Errors
    ///
    /// `CANCELLED` when the client went away.
    pub async fn recv(&mut self) -> Result<Option<Bytes>> {
        if self.ended {
            return Ok(None);
        }
        match self.rx.next().await {
            Some(Inbound::Message(message)) => {
                self.taken(message.len()).await;
                Ok(Some(message))
            }
            Some(Inbound::End) => {
                self.ended = true;
                // Every message before the `end` was taken (protocol 6.5.5).
                if let Some((flow, _)) = &self.flow {
                    let state = flow.state("half_closed");
                    self.tell(state).await;
                }
                Ok(None)
            }
            None => Err(Box::new(Error::client_went_away(self.domain, self.method))),
        }
    }

    /// The next request message, decoded. See [`Duplex::recv_message`].
    ///
    /// # Errors
    ///
    /// As [`Duplex::recv_message`].
    pub async fn recv_message<M: Payload>(&mut self) -> Result<Option<M>> {
        let Some(raw) = self.recv().await? else {
            return Ok(None);
        };
        payload::decode(self.codec, &raw)
            .map(Some)
            .map_err(|err| Box::new(err.into_gateway_error(self.domain, self.method)))
    }

    /// A message was taken: on a channel its bytes are freed, and the client is
    /// granted credit once enough were taken (protocol 6.5.4). The grant waits for
    /// room in the queue like any frame, so a client that does not read slows
    /// this handler, and never the connection.
    async fn taken(&mut self, bytes: usize) {
        let grant = match &self.flow {
            Some((flow, _)) => flow.taken(bytes),
            None => None,
        };
        if let Some(grant) = grant {
            self.tell(grant).await;
        }
    }

    /// Queues a frame about the channel itself, unless the channel has ended.
    async fn tell(&mut self, frame: Outgoing) {
        if let Some((flow, queue)) = &mut self.flow
            && poll_fn(|cx| queue.poll_ready(cx)).await.is_ok()
        {
            flow.commit(queue, frame);
        }
    }
}

impl Sender {
    /// Encodes and writes one response message. See [`Duplex::send`].
    ///
    /// # Errors
    ///
    /// As [`Duplex::send`].
    pub async fn send<M: Payload>(&mut self, message: &M) -> Result<()> {
        let mut buf = BytesMut::new();
        payload::encode(self.codec, message, &mut buf)
            .map_err(|err| Box::new(err.into_gateway_error(self.domain, self.method)))?;
        self.send_encoded(&buf).await
    }

    /// Writes one already-encoded response message. See
    /// [`Duplex::send_encoded`].
    ///
    /// # Errors
    ///
    /// As [`Duplex::send_encoded`].
    pub async fn send_encoded(&mut self, encoded: &[u8]) -> Result<()> {
        let before = self.sent.fetch_add(1, Ordering::AcqRel);
        if self.single && before > 0 {
            return Err(Box::new(Error::unexpected_response(
                self.domain,
                self.method,
            )));
        }
        let frame = if payload::is_binary(self.codec) {
            Outgoing::Binary(Bytes::copy_from_slice(encoded))
        } else {
            if std::str::from_utf8(encoded).is_err() {
                return Err(Box::new(
                    codec::CodecError::encode("a text message must be UTF-8")
                        .into_gateway_error(self.domain, self.method),
                ));
            }
            let mut text = BytesMut::with_capacity(self.head.len() + encoded.len() + 1);
            text.extend_from_slice(&self.head);
            text.extend_from_slice(encoded);
            text.extend_from_slice(b"}");
            Outgoing::Text(text.freeze())
        };
        if self.single {
            *self
                .held
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(frame);
            return Ok(());
        }
        self.push(frame, true).await
    }

    /// Queues a frame. A message (`counted`) first waits for credit when the
    /// call is on a channel; either then waits for room in the queue, first come
    /// first served, which is what gives the channels their turns (protocol 6.5.4).
    ///
    /// # Errors
    ///
    /// `CANCELLED` when the call or the connection is over.
    pub(crate) async fn push(&mut self, frame: Outgoing, counted: bool) -> Result<()> {
        let Some(flow) = self.flow.clone() else {
            poll_fn(|cx| self.tx.poll_ready(cx))
                .await
                .map_err(|_| self.gone())?;
            return self.tx.start_send(frame).map_err(|_| self.gone());
        };
        if counted {
            let granted = match flow.credit() {
                Credit::Granted => true,
                Credit::Wait => flow.wait().await,
                Credit::Ended => false,
            };
            if !granted {
                return Err(self.gone());
            }
        }
        poll_fn(|cx| self.tx.poll_ready(cx))
            .await
            .map_err(|_| self.gone())?;
        if flow.commit(&mut self.tx, frame) {
            Ok(())
        } else {
            Err(self.gone())
        }
    }

    /// The failure a send returns once the connection is gone.
    fn gone(&self) -> Box<Error> {
        Box::new(Error::client_went_away(self.domain, self.method))
    }
}
