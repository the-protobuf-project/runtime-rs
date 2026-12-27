//! The workload of the soak, the same as the Go runtime's `internal/soak`: acknowledged
//! topics, calls, and the three stream shapes, each on a channel of its own, in both
//! directions at once.

use std::time::Duration;

use link::core::Config;
use link::program::{Method, Topic};

/// How many messages each direction carries on each of its channels: four of
/// acknowledged publishes, four of calls, two of each stream shape.
#[derive(Clone, Copy, Debug)]
pub struct Plan {
    pub pubs: usize,
    pub calls: usize,
    pub client: usize,
    pub server: usize,
    pub bidi: usize,
}

impl Plan {
    /// 10,000 messages in all.
    pub const fn standard() -> Self {
        Self {
            pubs: 400,
            calls: 250,
            client: 350,
            server: 350,
            bidi: 250,
        }
    }

    /// 600 messages.
    pub const fn small() -> Self {
        Self {
            pubs: 25,
            calls: 15,
            client: 20,
            server: 20,
            bidi: 15,
        }
    }

    /// The messages of a run: both directions.
    pub const fn messages(&self) -> usize {
        2 * (4 * self.pubs + 4 * self.calls + 2 * (self.client + self.server) + 4 * self.bidi)
    }
}

const fn method(id: u32, channel: usize) -> Method {
    Method {
        id,
        channel,
        deadline: Duration::from_secs(60),
    }
}

/// The acknowledged topic `i` of four.
pub const fn topic(i: usize) -> Topic {
    Topic {
        id: 32 + i as u32,
        channel: 1 + i,
        acknowledged: true,
    }
}

/// The method `i` of four.
pub const fn call(i: usize) -> Method {
    method(36 + i as u32, 5 + i)
}

/// The client-stream method `i` of two.
pub const fn client(i: usize) -> Method {
    method(40 + i as u32, 9 + i)
}

/// The server-stream method `i` of two.
pub const fn server(i: usize) -> Method {
    method(42 + i as u32, 11 + i)
}

/// The bidi-stream method `i` of two.
pub const fn bidi(i: usize) -> Method {
    method(44 + i as u32, 13 + i)
}

/// A configuration that fits the workload: fifteen channels, sixteen slots, a table of
/// 40 names (the workload uses 14), and retries and timeouts for a bad wire.
pub fn config() -> Config {
    Config {
        channels: 15,
        rx_slots: 16,
        tx_slots: 16,
        max_calls: 12,
        ack_timeout_ms: 10,
        retries: 60,
        names_count: 40,
        ..Config::default()
    }
}

/// [`config`] with a fragment window of one, for a wire that loses, delays and reorders a
/// tenth of its units: with a larger window a fragment that overtakes or outlives the
/// first finds no slot and the message is answered BUSY (spec 6.2).
pub fn harsh_config() -> Config {
    Config {
        frag_window: 1,
        ..config()
    }
}

/// The message `i` of a kind: its number, then bytes that depend on both, from 4 to 484
/// bytes so that some messages are fragmented.
pub fn payload(kind: u8, i: usize) -> Vec<u8> {
    let mut b = vec![0u8; 4 + (i % 5) * 120];
    b[..4].copy_from_slice(&(i as u32).to_be_bytes());
    for (j, x) in b.iter_mut().enumerate().skip(4) {
        *x = (i + j) as u8 ^ kind;
    }
    b
}

/// The number of a payload; `None` for one that is too short.
pub fn number(b: &[u8]) -> Option<usize> {
    Some(u32::from_be_bytes(b.get(..4)?.try_into().ok()?) as usize)
}
