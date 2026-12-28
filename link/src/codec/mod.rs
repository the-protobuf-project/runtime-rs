//! Codecs: how a value of one payload type becomes the bytes of a message and back.
//!
//! A codec is a value per payload type (`Codec<T>`): a program that talks protobuf uses
//! [`Prost`] (feature `protobuf`) for every generated message, one that talks bytes uses
//! [`Raw`]. The ids are those of spec section 9.1: 0 raw, 1 protobuf, 2 flatbuffers,
//! 3 capnp, 4 cbor, 5 json. The typed functions of `program::typed` take a codec and
//! work on top of the byte calls of the `Link`; the core agrees the id with the peer.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;

#[cfg(feature = "protobuf")]
mod prost;
#[cfg(feature = "protobuf")]
pub use self::prost::Prost;

/// The codec id of raw bytes, as the peers agree it (spec section 9.1).
pub const RAW: u8 = 0;
/// The codec id of protobuf (spec section 9.1).
pub const PROTOBUF: u8 = 1;

/// A value that did not encode, or bytes that did not decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodecError(pub String);

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "link: codec: {}", self.0)
    }
}

impl core::error::Error for CodecError {}

/// Turns a `T` into the payload of a message and back. A payload that does not decode is
/// never delivered as a default value: the typed layer drops it (a subscription counts
/// it), answers a request with INVALID_ARGUMENT, and ends a stream read with that error.
pub trait Codec<T>: Send + Sync + 'static {
    /// The id of the codec (spec section 9.1).
    fn id(&self) -> u8;

    /// The bytes of a value.
    fn encode(&self, value: &T) -> Result<Vec<u8>, CodecError>;

    /// The value of some bytes.
    fn decode(&self, bytes: &[u8]) -> Result<T, CodecError>;
}

/// The codec of bytes: the payload is the value, copied.
#[derive(Clone, Copy, Debug, Default)]
pub struct Raw;

impl Codec<Vec<u8>> for Raw {
    fn id(&self) -> u8 {
        RAW
    }

    fn encode(&self, value: &Vec<u8>) -> Result<Vec<u8>, CodecError> {
        Ok(value.clone())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(bytes.to_vec())
    }
}
