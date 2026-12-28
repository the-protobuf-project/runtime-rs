//! The MQTT 5 transport (spec section 4.7): one link between a device and its host through a broker, with one
//! packet of Link as the whole payload of one PUBLISH, on two topics for each device.
//!
//! [`Mqtt::connect`] is the device: it subscribes to `<prefix>/<device_id>/to-device` and publishes on
//! `<prefix>/<device_id>/from-device`. [`Host::listen`] is the host: one connection, one link for each device (the
//! transport of a device comes from [`Host::accept`] or [`Host::open`]). Both reconnect by themselves, with the waits
//! of [`Options`], and every connection that reaches transport up is a new session.
//!
//! The binding states boundaries, integrity and order, and not reliable: a broker takes a unit and may discard it, so
//! Link adds progress ACKs and the fragment window. QoS is 1, Clean Start is 1, nothing is retained and no will is set.
//! The pure rules, with no broker, are [`topic_name`], [`parse_topic`], [`unit_size`] and [`inflight_limit`]; the shared
//! vectors `mqtt.linkvec` run them.
//!
//! Not built: TLS, WebSocket and the broker's own authentication beyond a user name and a password. A DISCONNECT that this
//! end sends has reason code 0x00 whatever the cause, because the client library has no way to give another (the
//! application is still told 0x82, 0x95 or 0xA2 by [`Event::Refused`]).

mod codes;
mod conn;
mod connect;
mod error;
mod event;
mod host;
mod hub;
mod options;
mod port;
mod pump;
mod route;
mod size;
mod topic;

pub use codes::{NO_WILDCARD, NORMAL, PACKET_TOO_LARGE, PROTOCOL_ERROR, REFUSED_FROM, TAKEN_OVER};
pub use error::MqttError;
pub use event::{Event, Stats};
pub use host::Host;
pub use options::{
    DEFAULT_INFLIGHT, DEFAULT_KEEP_ALIVE, DEFAULT_MAX_LINKS, DEFAULT_UNIT_SIZE, EventHook, Options,
};
pub use port::Mqtt;
pub use size::{
    MAX_INFLIGHT, MAX_UNIT, MIN_UNIT, ReceiveMaximumZero, SizeError, inflight_limit, unit_size,
};
pub use topic::{
    DEFAULT_PREFIX, Direction, MAX_DEVICE_ID, MAX_PREFIX, MAX_TOPIC, parse_topic, topic_name,
    valid_device_id, valid_prefix,
};

use crate::transport::Facts;

/// The facts of this binding: whole units, an intact payload and order, and no promise of arrival.
pub fn facts(unit: usize) -> Facts {
    Facts {
        mtu: unit,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: false,
    }
}
