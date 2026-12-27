//! The protobuf codec, on the `prost` crate that the workspace uses.

use super::{Codec, CodecError, PROTOBUF};

/// Encodes and decodes any generated `prost` message, with codec id 1.
#[derive(Clone, Copy, Debug, Default)]
pub struct Prost;

impl<T: prost::Message + Default + 'static> Codec<T> for Prost {
    fn id(&self) -> u8 {
        PROTOBUF
    }

    fn encode(&self, value: &T) -> Result<Vec<u8>, CodecError> {
        Ok(value.encode_to_vec())
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, CodecError> {
        T::decode(bytes).map_err(|e| CodecError(e.to_string()))
    }
}
