//! Typed calls: the byte functions of the [`Link`](super::Link) with a [`Codec`](crate::codec::Codec) on top.
//!
//! One codec value serves a method: it encodes the request and decodes the reply, so a
//! protobuf program passes [`Prost`](crate::codec::Prost) for every message type. A
//! payload that does not decode is never delivered as a default value: a subscription
//! skips it and counts it, a request is answered INVALID_ARGUMENT, a stream read returns
//! the error. The codec is the caller's choice; the id the peers agreed is in
//! [`Link::info`](super::Link::info).

mod calls;
mod server;
mod streams;

pub use calls::{
    Typed, TypedSubscription, call_typed, publish_typed, serve_typed, subscribe_typed,
};
pub use server::{Receiver, Sender, serve_bidi_stream, serve_client_stream, serve_server_stream};
pub use streams::{
    BidiStream, ClientStream, ServerStream, call_server_stream, open_bidi_stream,
    open_client_stream,
};

use super::LinkError;
use crate::error::Status;

impl From<LinkError> for Status {
    /// The status a handler answers with when a link call fails inside it: the status of a
    /// call that ended, INVALID_ARGUMENT for a payload that did not decode, UNAVAILABLE
    /// for a closed link and INTERNAL for the rest.
    fn from(e: LinkError) -> Self {
        match e {
            LinkError::Status(s) => s,
            LinkError::Codec(_) => Self::INVALID_ARGUMENT,
            LinkError::Closed => Self::UNAVAILABLE,
            _ => Self::INTERNAL,
        }
    }
}
