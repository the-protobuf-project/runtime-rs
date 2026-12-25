//! The connection: framing, ping, idle and write timeouts, and Close.
//!
//! It knows nothing of messages, methods or statuses. It hands the session the
//! text and binary messages that arrive and takes the messages the session
//! writes; when the session is done it turns the outcome into the Close
//! (protocol 6.4.7, 6.4.9). The session never touches the socket, so several
//! sessions could one day share one connection.

use super::frames::Frame;
use super::observe::{Activity, Observed};
use crate::gateway::duplex::Outgoing;
use bytes::Bytes;
use futures_channel::{mpsc, oneshot};
use futures_util::future::poll_fn;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::time::{Instant, interval_at, sleep_until, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};

/// The limits and timers of a connection (protocol 6.4.10).
#[derive(Debug, Clone, Copy)]
pub(super) struct Limits {
    pub(super) max_message: usize,
    pub(super) ping: Duration,
    pub(super) idle: Duration,
    pub(super) write: Duration,
    /// Messages the receive and the send queue hold.
    pub(super) queue: (usize, usize),
}

/// A message from the client.
#[derive(Debug)]
pub(super) enum Event {
    /// A text message, shared with the frame it was read from.
    Text(Utf8Bytes),
    Binary(Bytes),
    /// A frame the connection layer already read and routed to this call, as
    /// the demultiplexer of channels does (protocol 6.5).
    Frame(Frame),
}

/// Why the client is no longer there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Why {
    /// It sent Close, which is echoed.
    Closed,
    /// Nothing arrived for the idle timeout: Close `1001`.
    Idle,
    /// The transport failed, or a write timed out: nothing can be sent.
    Gone,
    /// A framing error, bad UTF-8 or an oversize message: Close with the code.
    Protocol(u16, &'static str),
    /// The client gave this call up (`cancel`, protocol 6.5.5). The connection
    /// does not end.
    Cancel,
    /// The gateway is shutting down.
    Shutdown,
    /// The client sent a message it had no credit for (protocol 6.5.4).
    CreditExceeded,
    /// The connection's buffer for received messages is full (protocol 6.5.4).
    BufferFull,
    /// A `credit` frame that breaks the rules of protocol 6.5.2.
    Malformed,
}

/// What the session sees of the connection.
#[derive(Debug)]
pub(super) struct Wire {
    pub(super) incoming: mpsc::Receiver<Event>,
    pub(super) outgoing: mpsc::Sender<Outgoing>,
    pub(super) gone: oneshot::Receiver<Why>,
}

/// How a session ended, for the connection to act on.
#[derive(Debug)]
pub(super) enum Final {
    /// The call has its status: write `text`, then Close with `close`.
    Status {
        text: String,
        close: u16,
        reason: String,
    },
    /// The stream cannot be trusted: Close with this code, no status.
    Protocol(u16, &'static str),
    /// The client went away; the connection knows how.
    Cancelled,
    /// What is queued is written, then Close with this code: the gateway ends
    /// the connection itself (protocol 6.5.5), every call having its status.
    Close(u16, &'static str),
}

type Ws<S> = WebSocketStream<Observed<S>>;

/// Runs a connection around one session, returning what the session returned.
pub(super) async fn serve<S, T, F>(io: S, limits: Limits, session: impl FnOnce(Wire) -> F) -> T
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
    F: Future<Output = (Final, T)>,
{
    let activity = Activity::new();
    let config = WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .max_message_size(Some(limits.max_message))
        .max_frame_size(Some(limits.max_message));
    let ws = WebSocketStream::from_raw_socket(
        Observed::new(io, Arc::clone(&activity)),
        Role::Server,
        Some(config),
    )
    .await;
    let (sink, stream) = ws.split();
    let (event_tx, incoming) = mpsc::channel(limits.queue.0);
    let (outgoing_tx, outgoing) = mpsc::channel(limits.queue.1);
    let (gone_tx, gone) = oneshot::channel();
    let (finish_tx, finish_rx) = oneshot::channel();

    let mut reader = Box::pin(read(stream, event_tx, Arc::clone(&activity), limits.idle));
    let mut writer = Box::pin(write(sink, outgoing, finish_rx, limits));
    let session = session(Wire {
        incoming,
        outgoing: outgoing_tx,
        gone,
    });
    tokio::pin!(session);

    let (mut gone_tx, mut why, mut read_back, mut write_back) = (Some(gone_tx), None, None, None);
    let (fin, value) = loop {
        tokio::select! {
            biased;
            end = &mut session => break end,
            (end, back) = &mut reader, if read_back.is_none() => {
                why = Some(end);
                read_back = Some(back);
                if let Some(tx) = gone_tx.take() { let _ = tx.send(end); }
            }
            (ok, back) = &mut writer, if write_back.is_none() => {
                write_back = Some((ok, back));
                if let Some(tx) = gone_tx.take() { let _ = tx.send(Why::Gone); }
                why.get_or_insert(Why::Gone);
            }
        }
    };

    // The session is done and dropped its ends: what is left is the Close.
    let finish = match (fin, why) {
        (
            Final::Status {
                text,
                close,
                reason,
            },
            _,
        ) => Finish {
            drain: true,
            frames: vec![Message::text(text), close_frame(close, &reason)],
        },
        (Final::Protocol(code, reason), _)
        | (Final::Cancelled, Some(Why::Protocol(code, reason))) => Finish {
            drain: false,
            frames: vec![close_frame(code, reason)],
        },
        (Final::Close(code, reason), _) => Finish {
            drain: true,
            frames: vec![close_frame(code, reason)],
        },
        (Final::Cancelled, Some(Why::Idle)) => Finish {
            drain: false,
            frames: vec![close_frame(1001, "idle timeout")],
        },
        (Final::Cancelled, _) => Finish {
            drain: false,
            frames: Vec::new(),
        },
    };
    let _ = finish_tx.send(finish);
    let (ok, sink) = match write_back.take() {
        Some(done) => done,
        None => writer.await,
    };
    // Wait for the client's Close, discarding anything else, no longer than a
    // write may take; and never leave unread bytes behind a close, which would
    // turn it into a reset that can eat the Close frame.
    let back = match read_back.take() {
        Some(back) => Some((why.unwrap_or(Why::Gone), back)),
        // A client whose write failed is not going to answer.
        None if !ok => None,
        None => timeout(limits.write, reader).await.ok(),
    };
    if ok
        && let Some((end, stream)) = back
        && !matches!(end, Why::Closed | Why::Gone)
        && let Ok(mut ws) = sink.reunite(stream)
    {
        let _ = timeout(limits.write, drain(ws.get_mut(), &activity)).await;
    }
    value
}

/// What the writer does last.
struct Finish {
    drain: bool,
    frames: Vec<Message>,
}

fn close_frame(code: u16, reason: &str) -> Message {
    let mut end = reason.len().min(123);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    Message::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: reason[..end].to_owned().into(),
    }))
}

/// Reads until the client is gone, queueing messages for the session while it
/// takes them, and discarding them once it does not.
async fn read<S>(
    mut stream: SplitStream<Ws<S>>,
    mut events: mpsc::Sender<Event>,
    activity: Arc<Activity>,
    idle: Duration,
) -> (Why, SplitStream<Ws<S>>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut discard = false;
    loop {
        // Not reading while the queue is full stops the client through TCP, and
        // the idle timer starts again when reading does.
        if !discard && poll_fn(|cx| events.poll_ready(cx)).await.is_err() {
            discard = true;
        }
        activity.touch();
        let expired = async {
            loop {
                let seen = activity.last();
                sleep_until(seen + idle).await;
                if activity.last() == seen {
                    break;
                }
            }
        };
        let next = tokio::select! {
            biased;
            next = stream.next() => next,
            () = expired => return (Why::Idle, stream),
        };
        let event = match next {
            None | Some(Err(WsError::Io(_) | WsError::Protocol(
                tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
            ))) => return (Why::Gone, stream),
            Some(Ok(Message::Close(_)) | Err(WsError::ConnectionClosed | WsError::AlreadyClosed)) => {
                return (Why::Closed, stream);
            }
            Some(Err(WsError::Capacity(_))) => {
                return (Why::Protocol(1009, "message too big"), stream);
            }
            Some(Err(WsError::Utf8(_))) => {
                return (Why::Protocol(1007, "invalid payload data"), stream);
            }
            Some(Err(_)) => return (Why::Protocol(1002, "protocol error"), stream),
            Some(Ok(Message::Text(text))) => Event::Text(text),
            Some(Ok(Message::Binary(bytes))) => Event::Binary(bytes),
            Some(Ok(_)) => continue,
        };
        if !discard && events.start_send(event).is_err() {
            discard = true;
        }
    }
}

/// Writes what the session queues, pings on the interval, and finishes with
/// what the connection decides. A write that cannot complete in time ends it:
/// the client is gone.
async fn write<S>(
    mut sink: SplitSink<Ws<S>, Message>,
    mut outgoing: mpsc::Receiver<Outgoing>,
    mut finish: oneshot::Receiver<Finish>,
    limits: Limits,
) -> (bool, SplitSink<Ws<S>, Message>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let mut ping = interval_at(Instant::now() + limits.ping, limits.ping);
    let mut open = true;
    loop {
        let first = tokio::select! {
            biased;
            done = &mut finish => {
                let done = done.unwrap_or(Finish { drain: false, frames: Vec::new() });
                let mut ok = true;
                if done.drain {
                    while let Ok(queued) = outgoing.try_recv() {
                        ok &= put(&mut sink, message_of(queued), limits.write).await;
                    }
                }
                for frame in done.frames {
                    ok &= put(&mut sink, frame, limits.write).await;
                }
                ok &= timeout(limits.write, sink.flush()).await.is_ok_and(|r| r.is_ok());
                return (ok, sink);
            }
            queued = outgoing.next(), if open => match queued {
                Some(queued) => message_of(queued),
                None => { open = false; continue; }
            },
            _ = ping.tick() => Message::Ping(Bytes::new()),
        };
        // What already waits behind it goes out in the same flush, because a
        // write to the socket costs far more than a copy. It never waits for
        // more, and takes no more than a quarter of the queue, so the queue still
        // bounds what a slow client makes the gateway hold.
        let gathered = async {
            sink.feed(first).await?;
            for _ in 0..limits.queue.1 / 4 {
                let Ok(queued) = outgoing.try_recv() else {
                    break;
                };
                sink.feed(message_of(queued)).await?;
            }
            sink.flush().await
        };
        if !timeout(limits.write, gathered)
            .await
            .is_ok_and(|r| r.is_ok())
        {
            return (false, sink);
        }
    }
}

fn message_of(queued: Outgoing) -> Message {
    match queued {
        Outgoing::Binary(bytes) => Message::Binary(bytes),
        // Checked, not copied: the bytes become the text message as they are.
        Outgoing::Text(bytes) => match Utf8Bytes::try_from(bytes.clone()) {
            Ok(text) => Message::Text(text),
            Err(_) => Message::Binary(bytes),
        },
    }
}

/// One write and flush, within the write timeout.
async fn put<S>(sink: &mut SplitSink<Ws<S>, Message>, message: Message, within: Duration) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    timeout(within, sink.send(message))
        .await
        .is_ok_and(|r| r.is_ok())
}

/// Reads and discards raw bytes until the client's Close is whole or it hangs
/// up.
async fn drain<S: AsyncRead + Unpin>(io: &mut Observed<S>, activity: &Activity) {
    let mut scratch = [0u8; 4096];
    while !activity.close_seen() {
        match io.read(&mut scratch).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}
