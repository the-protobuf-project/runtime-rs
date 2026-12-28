//! Topic names of the binding (spec section 4.7, "Topics"): `<prefix>/<device_id>/<direction>`.
//!
//! Every PUBLISH is made from a prefix and a device_id that were checked here, and never from what
//! was received, but for the device_id a host reads out of the topic of a unit (`parse_topic`).

use super::error::{MqttError, invalid};

/// The prefix of the specification, so that two ends that were given nothing agree.
pub const DEFAULT_PREFIX: &str = "tpp/link";
/// The longest prefix, in bytes.
pub const MAX_PREFIX: usize = 128;
/// The longest device_id, in bytes.
pub const MAX_DEVICE_ID: usize = 64;
/// The longest topic name of the binding, in bytes (205).
pub const MAX_TOPIC: usize = MAX_PREFIX + 1 + MAX_DEVICE_ID + 1 + "from-device".len();

/// Which way a unit goes on a topic: the last level of its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    /// The unit goes from the device to the host.
    FromDevice,
    /// The unit goes from the host to the device.
    ToDevice,
}

impl Direction {
    /// The last level of the topic name: `from-device` or `to-device`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FromDevice => "from-device",
            Self::ToDevice => "to-device",
        }
    }
}

/// One of `A-Z`, `a-z`, `0-9`, `.`, `_` and `-`.
fn name_byte(c: u8) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-')
}

/// Whether `id` is 1 to 64 bytes of `A-Z`, `a-z`, `0-9`, `.`, `_` and `-`.
pub fn valid_device_id(id: &str) -> bool {
    (1..=MAX_DEVICE_ID).contains(&id.len()) && id.bytes().all(name_byte)
}

/// Whether `p` is one or more levels of the same characters, separated by one `/`, none empty, at
/// most 128 bytes: so it is not empty, has no wildcard and does not start with `$`.
pub fn valid_prefix(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= MAX_PREFIX
        && p.split('/')
            .all(|l| !l.is_empty() && l.bytes().all(name_byte))
}

/// The topic name of a PUBLISH: `prefix/device_id/direction`. A prefix or a device_id that breaks its
/// rules is `InvalidArgument`.
pub fn topic_name(prefix: &str, device_id: &str, dir: Direction) -> Result<String, MqttError> {
    if !valid_prefix(prefix) {
        return invalid(format!("prefix {prefix:?} breaks the rules of spec 4.7"));
    }
    if !valid_device_id(device_id) {
        return invalid(format!(
            "device_id {device_id:?} breaks the rules of spec 4.7"
        ));
    }
    Ok(format!("{prefix}/{device_id}/{}", dir.as_str()))
}

/// The device_id of a received topic name that is exactly `prefix/device_id/direction` for this prefix
/// and direction, with a valid device_id, compared byte for byte. Any other name is `InvalidArgument`.
pub fn parse_topic(prefix: &str, topic: &str, dir: Direction) -> Result<String, MqttError> {
    let id = valid_prefix(prefix)
        .then(|| topic.strip_prefix(prefix)?.strip_prefix('/'))
        .flatten()
        .and_then(|rest| rest.split_once('/'))
        .filter(|(id, last)| *last == dir.as_str() && valid_device_id(id))
        .map(|(id, _)| id);
    match id {
        Some(id) => Ok(id.to_string()),
        None => invalid(format!("{topic:?} is not a topic name of this binding")),
    }
}
