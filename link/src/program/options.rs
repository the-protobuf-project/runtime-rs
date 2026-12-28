//! The options of [`connect_with`](super::connect_with) and [`using_with`](super::using_with).

#[cfg(feature = "trace")]
use std::sync::Arc;

#[cfg(feature = "trace")]
use super::trace::{TraceHook, TraceSink};
use crate::core::Security;

/// What a program may add when it starts a link. Today that is the protection of the link
/// (spec section 10); without it the link behaves as [`connect`](super::connect) and
/// [`using`](super::using) make it, byte for byte.
///
/// **A link with a [`Security`] needs an independent review before a product relies on it**
/// (spec section 10). A protected link is a required side: it never opens a plain session, and a
/// refused handshake shows as an [`Event`](crate::core::Event) of the code
/// [`SecurityRefused`](crate::core::EventCode::SecurityRefused) on [`Link::events`](super::Link::events),
/// with the session ESTABLISHED and never OPEN (so [`Link::wait_open`](super::Link::wait_open)
/// keeps waiting until the link ends; give it a timeout).
#[derive(Debug, Default)]
pub struct Options {
    pub(super) security: Option<Security>,
    #[cfg(feature = "trace")]
    pub(super) trace: Option<TraceHook>,
}

impl Options {
    /// No options: a plain link.
    pub fn new() -> Self {
        Self::default()
    }

    /// Protects the link with `security`; the link is then a required side (spec section 10.2).
    #[must_use]
    pub fn security(mut self, security: Security) -> Self {
        self.security = Some(security);
        self
    }

    /// Gives the events of the link to `sink` (feature `trace`): the groups in `mask`, bits of
    /// [`TraceMask`](crate::core::TraceMask); the default groups are
    /// [`TraceMask::DEFAULT`](crate::core::TraceMask::DEFAULT). Tracing changes no byte on the wire.
    #[cfg(feature = "trace")]
    #[must_use]
    pub fn trace(mut self, sink: Arc<dyn TraceSink>, mask: u8) -> Self {
        self.trace = Some(TraceHook { sink, mask });
        self
    }
}
