//! What `Mqtt::connect` and `Host::listen` take.

use core::fmt;
use core::time::Duration;
use std::sync::Arc;

use super::error::{MqttError, invalid};
use super::size::{MAX_INFLIGHT, MIN_UNIT};
use super::topic::{DEFAULT_PREFIX, valid_device_id, valid_prefix};
use super::{Event, Stats, facts};
use crate::transport::{Bits, check};

/// The function the binding calls with each [`Event`].
pub type EventHook = Arc<dyn Fn(&Event) + Send + Sync>;

/// The unit size C when none is given: a message of the default max_message with its largest header is not fragmented.
pub const DEFAULT_UNIT_SIZE: usize = 1100;
/// The in-flight limit N and the hand-over (the Receive Maximum of CONNECT) when none is given.
pub const DEFAULT_INFLIGHT: usize = 16;
/// The keep-alive in seconds when none is given.
pub const DEFAULT_KEEP_ALIVE: u16 = 60;
/// The most links a host starts from received topics when no other bound is given.
pub const DEFAULT_MAX_LINKS: usize = 256;

/// Everything that spec section 4.7 fixes (QoS 1, Clean Start 1, no session expiry, no retained message, no will,
/// the subscription options and properties) has no field here.
#[derive(Clone)]
pub struct Options {
    /// The broker, `host:port` or `tcp://host:port` (`mqtt://` is the same). `tls://`, `ws://` and the like are `Unsupported`.
    pub broker: String,
    /// The first levels of the topic names, the same at both ends; the default is `tpp/link`.
    pub prefix: String,
    /// The MQTT client identifier. A device defaults to its device_id (a second connection with it takes the first
    /// over, 0x8E); a host to a random one.
    pub client_id: Option<String>,
    /// The keep-alive in seconds, 5 or more (the client library refuses less); the broker may override it.
    pub keep_alive: u16,
    /// The user name and the password of CONNECT, passed on and not kept.
    pub credentials: Option<(String, String)>,
    /// C of spec 4.7, at least 20; U, the unit size of a connection, is never above it.
    pub unit_size: usize,
    /// N of spec 4.7, 1 to 64; the Receive Maximum of the broker can lower it.
    pub inflight: usize,
    /// The units the hand-over holds, 1 to 64: the Receive Maximum of CONNECT.
    pub hand_over: usize,
    /// The shortest wait between attempts to connect; the wait doubles up to `reconnect_max`.
    pub reconnect_min: Duration,
    /// The longest wait between attempts to connect.
    pub reconnect_max: Duration,
    /// How long a dial, a CONNECT or a SUBSCRIBE may take.
    pub timeout: Duration,
    /// The devices a host serves: it subscribes to each from-device topic and not to the wildcard.
    pub devices: Vec<String>,
    /// The most links a host starts from received topics.
    pub max_links: usize,
    /// The facts the caller requires; this binding lacks reliable.
    pub require: Bits,
    /// Told what happens on the connection.
    pub on_event: Option<EventHook>,
    /// The counters that the binding updates.
    pub stats: Arc<Stats>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            broker: String::new(),
            prefix: DEFAULT_PREFIX.into(),
            client_id: None,
            keep_alive: DEFAULT_KEEP_ALIVE,
            credentials: None,
            unit_size: DEFAULT_UNIT_SIZE,
            inflight: DEFAULT_INFLIGHT,
            hand_over: DEFAULT_INFLIGHT,
            reconnect_min: Duration::from_secs(1),
            reconnect_max: Duration::from_secs(60),
            timeout: Duration::from_secs(10),
            devices: Vec::new(),
            max_links: DEFAULT_MAX_LINKS,
            require: Bits::NONE,
            on_event: None,
            stats: Arc::default(),
        }
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("broker", &self.broker)
            .field("prefix", &self.prefix)
            .field("unit_size", &self.unit_size)
            .field("inflight", &self.inflight)
            .field("hand_over", &self.hand_over)
            .finish_non_exhaustive()
    }
}

/// `host:port` of a broker address, or why it is not usable.
pub(crate) fn broker_address(url: &str) -> Result<(String, u16), MqttError> {
    let rest = match url.split_once("://") {
        Some(("tcp" | "mqtt", r)) => r,
        Some((s, _)) => return Err(MqttError::Unsupported(format!("broker scheme {s}://"))),
        None => url,
    };
    let (host, port) = rest.rsplit_once(':').unwrap_or((rest, ""));
    match (host.trim_matches(['[', ']']), port.parse::<u16>()) {
        ("", _) | (_, Err(_)) | (_, Ok(0)) => invalid(format!("broker address {url:?}")),
        (h, Ok(p)) => Ok((h.to_string(), p)),
    }
}

impl Options {
    /// Refuses a setting that breaks a rule, by name (the device_id of a device is checked by `Mqtt::connect`).
    pub fn validate(&self) -> Result<(), MqttError> {
        let in_range = |n: usize| (1..=MAX_INFLIGHT).contains(&n);
        if self.unit_size < MIN_UNIT {
            return invalid(format!("unit size {} is below {MIN_UNIT}", self.unit_size));
        }
        if !in_range(self.inflight) || !in_range(self.hand_over) {
            return invalid(format!(
                "in-flight limit {} and hand-over {} must be 1 to {MAX_INFLIGHT}",
                self.inflight, self.hand_over
            ));
        }
        if !valid_prefix(&self.prefix) {
            return invalid(format!("prefix {:?}", self.prefix));
        }
        if self.keep_alive < 5 {
            return invalid(format!("keep-alive {} s is below 5", self.keep_alive));
        }
        if self.reconnect_min.is_zero() || self.reconnect_max < self.reconnect_min {
            return invalid("the reconnect waits are 0 or in the wrong order");
        }
        if let Some(bad) = self.devices.iter().find(|d| !valid_device_id(d)) {
            return invalid(format!("device_id {bad:?}"));
        }
        broker_address(&self.broker)?;
        Ok(check(&facts(self.unit_size), self.require)?)
    }
}
