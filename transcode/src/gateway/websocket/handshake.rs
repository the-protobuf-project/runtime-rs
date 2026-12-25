//! The checks of the upgrade request (protocol 6.4.3 steps 2 to 4, and 6.4.11).
//!
//! Pure functions over the request's headers: each says what is wrong, and the
//! caller turns that into the error with its real status, in the order the
//! protocol fixes.

use crate::codec::{CodecEntry, CodecRegistry};
use crate::gateway::upgrade::tokens;
use http::header::{self, HeaderMap, HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

/// The subprotocol of the JSON codec (protocol 6.4.4).
pub(super) const SUBPROTOCOL_JSON: &str = "transcode.v1.json";
/// The subprotocol of the protobuf codec.
pub(super) const SUBPROTOCOL_PROTO: &str = "transcode.v1.proto";
/// The subprotocol of a channel connection (protocol 6.5.1).
pub(super) const SUBPROTOCOL_CHANNELS: &str = "transcode.v1.channels.json";
/// The prefix of the bearer subprotocol (protocol 6.4.11).
const BEARER_PREFIX: &str = "transcode.v1.bearer.";

const SEC_KEY: HeaderName = HeaderName::from_static("sec-websocket-key");
const SEC_VERSION: HeaderName = HeaderName::from_static("sec-websocket-version");
const SEC_PROTOCOL: HeaderName = HeaderName::from_static("sec-websocket-protocol");

/// What is wrong with a handshake.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Handshake {
    /// `Connection` lacks `Upgrade`, or the key or the version is missing.
    Malformed,
    /// A version other than `13`.
    Version,
}

/// What is wrong with the offered subprotocols.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Subprotocol {
    /// Some were offered and none names a codec.
    NotSupported,
    /// A bearer token that is not base64url, or a second one.
    MalformedBearer,
}

/// What the subprotocols decided.
#[derive(Debug)]
pub(super) struct Negotiated {
    /// The codec of every message of the call.
    pub(super) codec: &'static CodecEntry,
    /// The subprotocol to answer with; `None` when none was offered.
    pub(super) answer: Option<&'static str>,
    /// The bearer token, when one was offered.
    pub(super) bearer: Option<Vec<u8>>,
}

/// Step 2: the handshake of RFC 6455 4.2.1, answered with the accept key.
pub(super) fn check(headers: &HeaderMap) -> Result<String, Handshake> {
    if !tokens(headers, &header::CONNECTION).any(|token| token.eq_ignore_ascii_case("upgrade")) {
        return Err(Handshake::Malformed);
    }
    // Exactly one line of each, and the key not blank.
    let (Some(key), Some(version)) = (only(headers, &SEC_KEY), only(headers, &SEC_VERSION)) else {
        return Err(Handshake::Malformed);
    };
    if key.as_bytes().trim_ascii().is_empty() {
        return Err(Handshake::Malformed);
    }
    if version.as_bytes().trim_ascii() == b"13" {
        Ok(derive_accept_key(key.as_bytes()))
    } else {
        Err(Handshake::Version)
    }
}

/// The one line of a header, or `None` when it has none or several.
fn only<'h>(headers: &'h HeaderMap, name: &HeaderName) -> Option<&'h HeaderValue> {
    let mut lines = headers.get_all(name).iter();
    match (lines.next(), lines.next()) {
        (Some(line), None) => Some(line),
        _ => None,
    }
}

/// Step 3: whether the `Origin` may open the call (protocol 6.4.11).
///
/// No `Origin` is not a browser and is not refused. Otherwise it passes when it
/// is on the allow-list (a trailing `/` of an entry is ignored), or is an
/// `http` or `https` origin naming the request's own host and port, a missing
/// port being the default of the origin's scheme and a port that is not a
/// number never matching. Several `Origin` lines are refused.
pub(super) fn origin_allowed(headers: &HeaderMap, allowed: &[String]) -> bool {
    if headers.get_all(header::ORIGIN).iter().count() > 1 {
        return false;
    }
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    if allowed
        .iter()
        .any(|entry| entry.trim_end_matches('/').eq_ignore_ascii_case(origin))
    {
        return true;
    }
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    let Some(host) = headers.get(header::HOST).and_then(|h| h.to_str().ok()) else {
        return false;
    };
    let default = match scheme.to_ascii_lowercase().as_str() {
        "http" => 80,
        "https" => 443,
        _ => return false,
    };
    let own = |value: &str| {
        let (name, port) = split_authority(value)?;
        Some((name.to_ascii_lowercase(), port.unwrap_or(default)))
    };
    matches!((own(authority), own(host)), (Some(a), Some(b)) if a == b)
}

/// A host and its port, with an IPv6 literal kept whole; `None` when the port
/// is present and is not a number.
fn split_authority(authority: &str) -> Option<(&str, Option<u16>)> {
    match authority.rfind(':') {
        Some(at) if !authority[at..].contains(']') => {
            Some((&authority[..at], Some(authority[at + 1..].parse().ok()?)))
        }
        _ => Some((authority, None)),
    }
}

/// Step 4: the codec the subprotocols choose, and the bearer token that may
/// come with them (protocol 6.4.4 and 6.4.11).
pub(super) fn negotiate(
    headers: &HeaderMap,
    codecs: &CodecRegistry,
) -> Result<Negotiated, Subprotocol> {
    let offered: Vec<&str> = tokens(headers, &SEC_PROTOCOL).collect();
    if offered.is_empty() {
        return Ok(Negotiated {
            codec: codecs.default_codec(),
            answer: None,
            bearer: None,
        });
    }
    let chosen = offered.iter().find_map(|token| match *token {
        SUBPROTOCOL_JSON => codecs.by_name("json").map(|c| (c, SUBPROTOCOL_JSON)),
        SUBPROTOCOL_PROTO => codecs.by_name("proto").map(|c| (c, SUBPROTOCOL_PROTO)),
        _ => None,
    });
    let Some((codec, answer)) = chosen else {
        return Err(Subprotocol::NotSupported);
    };
    Ok(Negotiated {
        codec,
        answer: Some(answer),
        bearer: bearer_of(&offered)?,
    })
}

/// Step 4 for the endpoint of channels (protocol 6.5.1): the channels subprotocol
/// must be offered, and the bearer one may come with it. The codec is JSON.
pub(super) fn negotiate_channels(
    headers: &HeaderMap,
    codecs: &CodecRegistry,
) -> Result<Negotiated, Subprotocol> {
    let offered: Vec<&str> = tokens(headers, &SEC_PROTOCOL).collect();
    let codec = codecs.by_name("json").ok_or(Subprotocol::NotSupported)?;
    if !offered.contains(&SUBPROTOCOL_CHANNELS) {
        return Err(Subprotocol::NotSupported);
    }
    Ok(Negotiated {
        codec,
        answer: Some(SUBPROTOCOL_CHANNELS),
        bearer: bearer_of(&offered)?,
    })
}

/// The bearer token of the one bearer subprotocol offered, if any (protocol
/// 6.4.11).
fn bearer_of(offered: &[&str]) -> Result<Option<Vec<u8>>, Subprotocol> {
    let mut bearers = offered.iter().filter_map(|t| t.strip_prefix(BEARER_PREFIX));
    let bearer = match (bearers.next(), bearers.next()) {
        (None, _) => None,
        (Some(token), None) => Some(base64url(token).ok_or(Subprotocol::MalformedBearer)?),
        (Some(_), Some(_)) => return Err(Subprotocol::MalformedBearer),
    };
    if let Some(token) = &bearer {
        // The token becomes a header value, so it must be one.
        let mut value = b"Bearer ".to_vec();
        value.extend_from_slice(token);
        if HeaderValue::from_bytes(&value).is_err() {
            return Err(Subprotocol::MalformedBearer);
        }
    }
    Ok(bearer)
}

/// The headers of the `101`: the accept key, and the subprotocol chosen.
pub(super) fn switching(accept: &str, answer: Option<&'static str>) -> HeaderMap {
    let mut head = HeaderMap::new();
    head.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    head.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    if let Ok(value) = HeaderValue::from_str(accept) {
        head.insert("sec-websocket-accept", value);
    }
    if let Some(answer) = answer {
        head.insert("sec-websocket-protocol", HeaderValue::from_static(answer));
    }
    head
}

/// Decodes base64url without padding; empty input is not a token.
fn base64url(token: &str) -> Option<Vec<u8>> {
    if token.is_empty() || token.len() % 4 == 1 {
        return None;
    }
    let (mut out, mut buffer, mut bits) = (Vec::new(), 0u32, 0u32);
    for byte in token.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        buffer = (buffer << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
        }
    }
    Some(out)
}

/// The hop-by-hop headers of protocol 7.
pub(super) const HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// The headers middleware sees: the request's, less the hop-by-hop headers of
/// protocol 7 and every `Sec-WebSocket-*`, which must never become metadata, and
/// with the bearer token as `Authorization` when the request sent none.
pub(super) fn forwardable(headers: &HeaderMap, bearer: Option<&[u8]>) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (name, value) in headers {
        let lower = name.as_str();
        if !(lower.starts_with("sec-websocket-") || HOP.contains(&lower)) {
            out.append(name.clone(), value.clone());
        }
    }
    if let Some(token) = bearer
        && !out.contains_key(header::AUTHORIZATION)
    {
        let mut value = b"Bearer ".to_vec();
        value.extend_from_slice(token);
        if let Ok(mut value) = HeaderValue::from_bytes(&value) {
            value.set_sensitive(true);
            out.insert(header::AUTHORIZATION, value);
        }
    }
    out
}
