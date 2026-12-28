//! The two numbers that the CONNACK sets (spec section 4.7, "Unit size" and "H, exactly"): the unit
//! size U and the in-flight limit N. Pure functions: the vectors `mqtt_unit_size` and `mqtt_inflight`
//! run them with no broker.

/// The smallest unit: a Link packet is at least 20 bytes.
pub const MIN_UNIT: usize = 20;
/// The largest unit: a Link packet is at most 65535 bytes.
pub const MAX_UNIT: usize = 65535;
/// The most unacknowledged PUBLISH packets in one direction.
pub const MAX_INFLIGHT: usize = 64;

/// Why no unit size comes out of [`unit_size`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeError {
    /// The configured size C is below 20, whatever the broker says: the binding refuses to start.
    InvalidArgument,
    /// U is below 20 because of the Maximum Packet Size of the CONNACK: no transport up (reason 0x95).
    Down,
}

/// The bytes of a PUBLISH packet other than its payload, at most: the fixed header (1), a remaining length (3), the
/// length of the topic name (2) and the longest topic name (205), the packet identifier (2) and 5 of properties.
pub(crate) const MAX_TOPIC_HEADER: usize = 1 + 3 + 2 + super::topic::MAX_TOPIC + 2 + 5;

/// A Receive Maximum of 0 in the CONNACK, a protocol error of the broker (MQTT 5 section 3.2.2.3.3):
/// DISCONNECT, no SUBSCRIBE and no transport up (the application is told 0x82).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReceiveMaximumZero;

/// The size of the remaining length field of a packet whose remaining length is `rem`.
const fn remaining_length_size(rem: usize) -> usize {
    if rem < 128 {
        1
    } else if rem < 16384 {
        2
    } else {
        3
    }
}

/// The size of a whole PUBLISH packet with a payload of `u` bytes, a topic name of `topic` bytes and a
/// properties field of `props` bytes (its own length byte included).
const fn packet_size(u: usize, topic: usize, props: usize) -> usize {
    let rem = 2 + topic + 2 + props + u;
    1 + remaining_length_size(rem) + rem
}

/// The unit size U: the largest payload, not above min(65535, `c`), whose whole PUBLISH packet is not
/// above `p`, the Maximum Packet Size of the CONNACK (`None` when absent: U is then min(65535, c)).
/// `topic` is the length of the full topic name, also with a Topic Alias; `props` is the length of the
/// properties field with its own length byte: 1 for none, 4 with a Topic Alias. A `p` that is the size
/// of no packet (130, 16387) gives the U of `p - 1`.
pub fn unit_size(
    c: usize,
    p: Option<usize>,
    topic: usize,
    props: usize,
) -> Result<usize, SizeError> {
    if c < MIN_UNIT {
        return Err(SizeError::InvalidArgument);
    }
    let mut hi = c.min(MAX_UNIT);
    if let Some(p) = p {
        // The size of the packet grows with the payload, so the largest payload that fits is found by bisection.
        // `fit` ends as the number of payload sizes from 0 to `hi` that fit; none is U below 20 too.
        let (mut fit, mut end) = (0, hi + 1);
        while fit < end {
            let mid = (fit + end) / 2;
            if packet_size(mid, topic, props) <= p {
                fit = mid + 1;
            } else {
                end = mid;
            }
        }
        hi = fit.checked_sub(1).ok_or(SizeError::Down)?;
    }
    if hi < MIN_UNIT {
        Err(SizeError::Down)
    } else {
        Ok(hi)
    }
}

/// The in-flight limit N: the smaller of 64 and the Receive Maximum of the CONNACK (`None` when absent
/// counts as 65535). A Receive Maximum of 0 is an error of the broker.
pub fn inflight_limit(rm: Option<u32>) -> Result<usize, ReceiveMaximumZero> {
    match rm {
        Some(0) => Err(ReceiveMaximumZero),
        Some(n) => Ok((n as usize).min(MAX_INFLIGHT)),
        None => Ok(MAX_INFLIGHT),
    }
}
