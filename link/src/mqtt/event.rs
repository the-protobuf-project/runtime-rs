//! What the binding tells the application, and the counters it keeps (spec section 4.7: "tells the
//! application the reason code").

use std::sync::atomic::{AtomicU32, AtomicU64};

/// One thing the binding tells the application, through [`Options::on_event`](super::Options::on_event).
/// The hook runs on a task of the binding and must not block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A connection reached transport up.
    Up,
    /// A connection that was up ended; `code` is the reason code of the DISCONNECT of the broker, if one came.
    Down {
        /// The MQTT 5 reason code of the broker's DISCONNECT.
        code: Option<u8>,
        /// What ended it, when it is known.
        cause: Option<String>,
    },
    /// An attempt failed before transport up. `code` is the CONNACK, SUBACK or DISCONNECT reason code;
    /// the binding's own are 0x82 for a Receive Maximum of 0, 0xA2 for a host with no list of devices and
    /// no wildcard, and 0x95 for a unit size below 20.
    Refused {
        /// The MQTT 5 reason code, when there is one.
        code: Option<u8>,
        /// Why, in words.
        cause: String,
    },
    /// A PUBACK with a reason code of 0x80 or more: the unit is lost, which Link repairs.
    PubackRejected {
        /// The reason code of the PUBACK.
        code: u8,
    },
    /// The broker sent 0x8E (session taken over): the binding does not reconnect.
    TakenOver,
}

/// The counters of a binding, safe to read at any time.
#[derive(Debug, Default)]
pub struct Stats {
    /// Connections that reached transport up.
    pub ups: AtomicU64,
    /// Connections that ended after transport up.
    pub downs: AtomicU64,
    /// Attempts that failed before transport up.
    pub refused: AtomicU64,
    /// PUBACKs with a reason code of 0x80 or more.
    pub puback_rejected: AtomicU64,
    /// The last such reason code.
    pub last_puback_code: AtomicU32,
    /// Received units that no link took: another topic, no link, the bound of links reached.
    pub ignored: AtomicU64,
    /// PUBLISH packets written.
    pub published: AtomicU64,
    /// Units given to a link.
    pub received: AtomicU64,
    /// Units the link made and the binding did not send, because their connection was gone.
    pub discarded_at_down: AtomicU64,
}
