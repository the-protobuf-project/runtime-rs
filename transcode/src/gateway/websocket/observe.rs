//! What the connection can see of the frames the library assembles.
//!
//! The library returns a message when it is whole, so a long fragmented message
//! hides the frames that arrive inside it, and "no frame received for this
//! long" (protocol 6.4.10) would fire in the middle of it. This wraps the socket
//! and follows the frame boundaries of the bytes passing through, which it
//! only observes: the library reads the same bytes as before.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Instant;

/// When a frame last arrived, and whether a Close did.
#[derive(Debug)]
pub(super) struct Activity {
    last: Mutex<Instant>,
    close: AtomicBool,
}

impl Activity {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            last: Mutex::new(Instant::now()),
            close: AtomicBool::new(false),
        })
    }

    /// Records a frame, or the end of a pause in reading.
    pub(super) fn touch(&self) {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
    }

    /// When a frame last arrived.
    pub(super) fn last(&self) -> Instant {
        *self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a Close frame has arrived whole.
    pub(super) fn close_seen(&self) -> bool {
        self.close.load(Ordering::Acquire)
    }
}

/// Where in a frame the bytes are.
#[derive(Debug)]
enum Position {
    /// Collecting a header, which is at most 14 bytes.
    Header { bytes: [u8; 14], have: usize },
    /// Skipping a payload.
    Payload { left: u64, opcode: u8 },
}

/// A socket whose frame boundaries are tracked.
#[derive(Debug)]
pub(super) struct Observed<S> {
    inner: S,
    position: Position,
    activity: Arc<Activity>,
}

impl<S> Observed<S> {
    pub(super) fn new(inner: S, activity: Arc<Activity>) -> Self {
        Self {
            inner,
            position: Position::Header {
                bytes: [0; 14],
                have: 0,
            },
            activity,
        }
    }

    /// Follows `data` through the frames it holds.
    fn follow(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            match &mut self.position {
                Position::Payload { left, opcode } => {
                    let take = usize::try_from(*left).map_or(data.len(), |l| l.min(data.len()));
                    data = &data[take..];
                    *left -= take as u64;
                    if *left == 0 {
                        let opcode = *opcode;
                        self.finish(opcode);
                    }
                }
                Position::Header { bytes, have } => {
                    bytes[*have] = data[0];
                    *have += 1;
                    data = &data[1..];
                    let Some(length) = header_length(&bytes[..*have]) else {
                        continue;
                    };
                    self.activity.touch();
                    let opcode = bytes[0] & 0x0f;
                    self.position = if length == 0 {
                        self.finish(opcode);
                        Position::Header {
                            bytes: [0; 14],
                            have: 0,
                        }
                    } else {
                        Position::Payload {
                            left: length,
                            opcode,
                        }
                    };
                }
            }
        }
    }

    /// A frame is whole: the next bytes are a header.
    fn finish(&mut self, opcode: u8) {
        self.activity.touch();
        if opcode == 8 {
            self.activity.close.store(true, Ordering::Release);
        }
        self.position = Position::Header {
            bytes: [0; 14],
            have: 0,
        };
    }
}

/// The payload length once the header is complete, `None` while it is not.
fn header_length(bytes: &[u8]) -> Option<u64> {
    let second = *bytes.get(1)?;
    let extra = match second & 0x7f {
        126 => 2,
        127 => 8,
        _ => 0,
    };
    let masked = if second & 0x80 != 0 { 4 } else { 0 };
    if bytes.len() < 2 + extra + masked {
        return None;
    }
    Some(match extra {
        0 => u64::from(second & 0x7f),
        2 => u64::from(u16::from_be_bytes([bytes[2], bytes[3]])),
        _ => u64::from_be_bytes(bytes[2..10].try_into().ok()?),
    })
}

impl<S: AsyncRead + Unpin> AsyncRead for Observed<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let ready = Pin::new(&mut this.inner).poll_read(cx, buf);
        if matches!(ready, Poll::Ready(Ok(()))) {
            this.follow(&buf.filled()[before..]);
        }
        ready
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Observed<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}
