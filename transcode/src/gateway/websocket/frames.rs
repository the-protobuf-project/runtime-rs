//! The frames of protocol 6.4.5: reading the client's, writing the server's.

use crate::error::Code;
use crate::gateway::CallStatus;
use crate::middleware::{Metadata, MetadataValue};
use bytes::Bytes;
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::{Map, Value, json, value::RawValue};

/// A client frame under the JSON codec.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Frame {
    /// `{"message": M}`: the raw text of `M`, which the codec decodes.
    Message(Bytes),
    /// `{"end": ...}`.
    End,
    /// Not a JSON object with exactly one allowed key.
    Malformed,
}

/// The members of a JSON object, duplicates kept, values left as text.
struct Members(Vec<(String, Box<RawValue>)>);

impl<'de> Deserialize<'de> for Members {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Collect;
        impl<'de> Visitor<'de> for Collect {
            type Value = Members;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Members, A::Error> {
                let mut members = Vec::new();
                while let Some(entry) = map.next_entry::<String, Box<RawValue>>()? {
                    members.push(entry);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Collect)
    }
}

/// Reads one text message of a call.
pub(super) fn parse(text: &str) -> Frame {
    let Ok(Members(mut members)) = serde_json::from_str::<Members>(text) else {
        return Frame::Malformed;
    };
    if members.len() != 1 {
        return Frame::Malformed;
    }
    let (key, value) = members.remove(0);
    match key.as_str() {
        "message" => Frame::Message(Bytes::from(value.get().to_owned())),
        "end" => Frame::End,
        _ => Frame::Malformed,
    }
}

/// The last frame of a call (protocol 6.4.5), as the JSON text to send.
///
/// `error` is there only when the status is not `OK`, and `trailers` only when
/// the handler set some. On a channel the frame names it first (protocol 6.5.2);
/// the keys keep the order they are inserted in.
pub(super) fn status_frame(
    channel: Option<u32>,
    status: &CallStatus,
    trailers: &Metadata,
) -> String {
    let mut frame = Map::new();
    if let Some(channel) = channel {
        frame.insert("channel".into(), channel.into());
    }
    frame.insert(
        "status".into(),
        json!({ "code": status.code as i32, "name": status.code.as_str() }),
    );
    if status.code != Code::Ok
        && let Some(error) = &status.error
        && let Some(object) = error.to_json().get_mut("error").map(Value::take)
    {
        frame.insert("error".into(), object);
    }
    let sent = trailer_object(trailers);
    if !sent.is_empty() {
        frame.insert("trailers".into(), Value::Object(sent));
    }
    Value::Object(frame).to_string()
}

/// Trailers under their metadata names: text as is, binary as base64, and a
/// name with several values joined as a header would be.
fn trailer_object(trailers: &Metadata) -> Map<String, Value> {
    let mut out = Map::new();
    for key in trailers.keys() {
        let values: Vec<String> = trailers
            .get(key)
            .unwrap_or_default()
            .iter()
            .map(|value| match value {
                MetadataValue::Text(text) => text.clone(),
                MetadataValue::Binary(bytes) => base64(bytes),
            })
            .collect();
        out.insert(key.to_owned(), Value::String(values.join(", ")));
    }
    out
}

/// Standard base64 with padding, the encoding of gRPC binary metadata.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[(n >> (18 - 6 * i) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}
