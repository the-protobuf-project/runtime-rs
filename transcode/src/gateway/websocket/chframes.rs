//! The frames of a channel connection (protocol 6.5.2), as the client sends them.
//!
//! Every text message is an object with a `channel` and exactly one other key;
//! it is read here without copying its parts, and what a key carries is read
//! only when the key needs it.

use super::credit::MAX;
use super::handshake::HOP;
use http::Uri;
use http::header::{HeaderName, HeaderValue};
use http::uri::{Parts, PathAndQuery};
use serde::de::{Deserialize, Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::str::FromStr;

/// What a client frame asks of its channel, with the raw text of its value.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Op<'a> {
    Open(&'a str),
    Message(&'a str),
    End,
    Cancel,
    Credit(&'a str),
}

/// A key of an object, borrowed from the text unless it holds an escape.
struct Key<'a>(Cow<'a, str>);

impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Name;
        impl<'de> Visitor<'de> for Name {
            type Value = Key<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a string")
            }

            fn visit_borrowed_str<E>(self, text: &'de str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Borrowed(text)))
            }

            fn visit_str<E>(self, text: &str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Owned(text.to_owned())))
            }
        }
        deserializer.deserialize_str(Name)
    }
}

/// The members of a JSON object, duplicates kept, values left as text.
struct Members<'a>(Vec<(Cow<'a, str>, &'a RawValue)>);

impl<'de> Deserialize<'de> for Members<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Collect;
        impl<'de> Visitor<'de> for Collect {
            type Value = Members<'de>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Members<'de>, A::Error> {
                let mut members = Vec::with_capacity(2);
                while let Some((Key(key), value)) = map.next_entry::<Key<'de>, &'de RawValue>()? {
                    members.push((key, value));
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Collect)
    }
}

fn members(text: &str) -> Option<Vec<(Cow<'_, str>, &RawValue)>> {
    serde_json::from_str::<Members<'_>>(text).ok().map(|m| m.0)
}

/// An integer from `min` to the largest credit, written as one (not `1.0`).
fn integer(raw: &str, min: u32) -> Option<u32> {
    raw.trim()
        .parse::<u32>()
        .ok()
        .filter(|n| (min..=MAX).contains(n))
}

/// A JSON string.
fn string(raw: &RawValue) -> Option<String> {
    serde_json::from_str(raw.get()).ok()
}

/// Reads a top-level frame. `None` is a framing error: not an object, no valid
/// `channel`, or not exactly one other known key. A key twice counts twice.
pub(super) fn top(text: &str) -> Option<(u32, Op<'_>)> {
    let (mut channel, mut op) = (None, None);
    for (key, value) in members(text)? {
        let raw = value.get();
        let found = match key.as_ref() {
            "channel" => {
                if channel.replace(integer(raw, 1)?).is_some() {
                    return None;
                }
                continue;
            }
            "open" => Op::Open(raw),
            "message" => Op::Message(raw),
            "end" => Op::End,
            "cancel" => Op::Cancel,
            "credit" => Op::Credit(raw),
            _ => return None,
        };
        if op.replace(found).is_some() {
            return None;
        }
    }
    Some((channel?, op?))
}

/// The credit of a `credit` frame: 1 to the largest.
pub(super) fn credit(raw: &str) -> Option<u32> {
    integer(raw, 1)
}

/// What an `open` asks for.
#[derive(Debug)]
pub(super) struct OpenFrame {
    /// The path and query the call would have had as an upgrade request.
    pub(super) uri: Uri,
    /// What the gateway may send to begin with.
    pub(super) credit: u32,
    /// Headers laid over those of the upgrade request.
    pub(super) metadata: Vec<(HeaderName, HeaderValue)>,
}

/// Why an `open` is refused before its method is looked for.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// A key, type or range outside 6.5.2.
    Malformed,
    /// `metadata` names a header that describes the connection.
    Forbidden(String),
}

/// Reads an `open`. A malformed one wins over a forbidden header, wherever each
/// stands in the frame, so that the answer does not depend on key order.
pub(super) fn open(raw: &str) -> Result<OpenFrame, Refusal> {
    let (mut path, mut credit, mut metadata) = (None, None, None);
    for (key, value) in members(raw).ok_or(Refusal::Malformed)? {
        let twice = match key.as_ref() {
            "path" => path
                .replace(string(value).ok_or(Refusal::Malformed)?)
                .is_some(),
            "credit" => credit
                .replace(integer(value.get(), 0).ok_or(Refusal::Malformed)?)
                .is_some(),
            "metadata" => metadata.replace(value).is_some(),
            _ => true,
        };
        if twice {
            return Err(Refusal::Malformed);
        }
    }
    let path = path
        .filter(|path| path.starts_with('/'))
        .ok_or(Refusal::Malformed)?;
    let mut parts = Parts::default();
    parts.path_and_query = Some(PathAndQuery::from_str(&path).map_err(|_| Refusal::Malformed)?);
    let uri = Uri::from_parts(parts).map_err(|_| Refusal::Malformed)?;
    let (metadata, forbidden) = match metadata {
        Some(raw) => headers(raw)?,
        None => (Vec::new(), None),
    };
    match forbidden {
        Some(name) => Err(Refusal::Forbidden(name)),
        None => Ok(OpenFrame {
            uri,
            credit: credit.unwrap_or(super::credit::DEFAULT_CREDIT),
            metadata,
        }),
    }
}

/// The `metadata` object as headers, and the first name among them that
/// describes the connection.
#[allow(clippy::type_complexity)]
fn headers(raw: &RawValue) -> Result<(Vec<(HeaderName, HeaderValue)>, Option<String>), Refusal> {
    let mut out: Vec<(HeaderName, HeaderValue)> = Vec::new();
    let mut forbidden = None;
    for (key, value) in members(raw.get()).ok_or(Refusal::Malformed)? {
        let name = HeaderName::from_bytes(key.as_bytes()).map_err(|_| Refusal::Malformed)?;
        let text = string(value).ok_or(Refusal::Malformed)?;
        let value = HeaderValue::from_str(&text).map_err(|_| Refusal::Malformed)?;
        // Two spellings of one name would leave it unclear which one wins.
        if out.iter().any(|(seen, _)| *seen == name) {
            return Err(Refusal::Malformed);
        }
        if forbidden.is_none() && describes_connection(name.as_str()) {
            forbidden = Some(name.as_str().to_owned());
        }
        out.push((name, value));
    }
    Ok((out, forbidden))
}

/// Whether a header describes the connection and not the call (protocol 6.5.3).
fn describes_connection(name: &str) -> bool {
    matches!(
        name,
        "host" | "origin" | "cookie" | "forwarded" | "x-real-ip"
    ) || name.starts_with("x-forwarded-")
        || name.starts_with("sec-")
        || HOP.contains(&name)
}
