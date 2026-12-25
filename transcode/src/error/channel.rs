//! Failures of a WebSocket channel (protocol 6.5), carried by the `status` frame
//! of the channel they end.
//!
//! None names an HTTP status of its own: the one in the frame's `error.code` is
//! what the code resolves to, so a deployment's overrides apply as they do to
//! any other failure. `label` is the method for the `ErrorInfo`, empty while the
//! channel has none.

use super::{Code, Error};

impl Error {
    fn channel(code: Code, message: &str, reason: &str, domain: &str, label: &str) -> Self {
        let method = (!label.is_empty()).then(|| ("method".into(), label.into()));
        Error::new(code, message).with_error_info(reason, domain, method)
    }

    /// An `open` frame, or a `credit` frame, that breaks the rules of 6.5.2.
    #[must_use]
    pub fn malformed_channel_frame(domain: &str, label: &str) -> Self {
        Self::channel(
            Code::InvalidArgument,
            "The frame does not follow the rules of a channel frame.",
            "MALFORMED_FRAME",
            domain,
            label,
        )
    }

    /// `metadata` of an `open` names a header that describes the connection.
    #[must_use]
    pub fn metadata_not_allowed(name: &str, domain: &str, label: &str) -> Self {
        Self::channel(
            Code::InvalidArgument,
            &format!(
                "The metadata {name:?} describes the connection and cannot be set on a channel."
            ),
            "METADATA_NOT_ALLOWED",
            domain,
            label,
        )
    }

    /// The client sent a `message` it had no credit for.
    #[must_use]
    pub fn credit_exceeded(domain: &str, label: &str) -> Self {
        Self::channel(
            Code::InvalidArgument,
            "A message was sent without credit.",
            "CREDIT_EXCEEDED",
            domain,
            label,
        )
    }

    /// The messages received and not yet taken passed the limit of the
    /// connection.
    #[must_use]
    pub fn buffer_full(domain: &str, label: &str) -> Self {
        Self::channel(
            Code::ResourceExhausted,
            "The messages waiting to be taken passed the limit of the connection.",
            "BUFFER_FULL",
            domain,
            label,
        )
    }

    /// The client gave the call up with `cancel`.
    #[must_use]
    pub fn channel_cancelled(domain: &str, label: &str) -> Self {
        Self::channel(
            Code::Cancelled,
            "The client cancelled the call.",
            "CANCELLED",
            domain,
            label,
        )
    }

    /// The connection already has as many open channels as it may.
    #[must_use]
    pub fn too_many_channels(domain: &str, label: &str) -> Self {
        Self::channel(
            Code::ResourceExhausted,
            "This connection has too many open channels.",
            "TOO_MANY_CHANNELS",
            domain,
            label,
        )
    }
}
