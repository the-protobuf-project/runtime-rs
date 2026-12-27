//! Limits of the wire formats and of the specification (sections 3.4, 4.2, 13),
//! and the settings of the link with every "0 = default" resolved.

use super::binding::Binding;
use super::config::{Config, ConfigError, Facts};

pub(super) const MIN_PACKET: usize = 20;
pub(super) const MAX_U16: usize = 65535;
pub(super) const MAX_U8: usize = 255;
pub(super) const MAX_CHANNELS: usize = 16;
pub(super) const MAX_NAMES: usize = 12256;
pub(super) const MAX_CODECS: usize = 8;
pub(super) const MAX_STREAM_WINDOW: usize = 15;
pub(super) const OWN_VERSION: u8 = 1;
/// The largest payload on channel 0 (section 13).
pub(super) const CONTROL_LIMIT: usize = 64;
/// The first application id (section 7.2).
pub(super) const FIRST_ID: usize = 32;
pub(super) const MAX_CALL_ID: u32 = 65535;
pub(super) const MAX_DEADLINE_MS: u32 = 2_097_151;

/// The settings of the link with every "0 = default" resolved.
#[derive(Clone, Debug)]
pub(super) struct Limits {
    pub channels: usize,
    pub max_packet: usize,
    pub max_message: usize,
    pub tx_slots: usize,
    pub rx_slots: usize,
    pub max_calls: usize,
    pub frag_window: usize,
    pub stream_window: usize,
    pub reassembly_ms: u64,
    pub setup_ms: u64,
    /// 0: the default of the mode.
    pub ack_ms: u64,
    /// 0: the default of the mode.
    pub retries: usize,
}

fn or_default(v: usize, default: usize) -> usize {
    if v == 0 { default } else { v }
}

impl Limits {
    /// Checks `cfg` and `facts` the way the C init does and resolves the defaults.
    pub fn new(cfg: &Config, facts: &Facts) -> Result<Self, ConfigError> {
        let l = Self {
            channels: or_default(cfg.channels, 4),
            max_packet: or_default(cfg.max_packet, 244),
            max_message: or_default(cfg.max_message, 1024),
            tx_slots: or_default(cfg.tx_slots, 2),
            rx_slots: or_default(cfg.rx_slots, 2),
            max_calls: or_default(cfg.max_calls, 4),
            frag_window: or_default(cfg.frag_window, 8),
            stream_window: cfg.stream_window,
            reassembly_ms: or_default(cfg.reassembly_timeout_ms, 3000) as u64,
            setup_ms: or_default(cfg.setup_timeout_ms, 10000) as u64,
            ack_ms: cfg.ack_timeout_ms as u64,
            retries: cfg.retries,
        };
        let bad = |what| Err(ConfigError(what));
        if !(MIN_PACKET..=MAX_U16).contains(&l.max_packet) {
            return bad("max_packet is not 20..65535");
        }
        if !(1..=MAX_U16).contains(&l.max_message) {
            return bad("max_message is not 1..65535");
        }
        if !(1..=MAX_CHANNELS).contains(&l.channels) {
            return bad("channels is not 1..16");
        }
        if [l.tx_slots, l.rx_slots, l.max_calls, l.frag_window]
            .iter()
            .any(|&v| v > MAX_U8)
        {
            return bad("a slot, call or window count is above 255");
        }
        if cfg.ack_timeout_ms > MAX_U16 || cfg.reassembly_timeout_ms > MAX_U16 {
            return bad("ack_timeout or reassembly_timeout is above 65535");
        }
        if cfg.retries > MAX_U8 {
            return bad("retries is above 255");
        }
        if cfg.setup_timeout_ms > (1 << 31) - 1 {
            return bad("setup_timeout is out of range");
        }
        if cfg.names_count > MAX_NAMES {
            return bad("names_count is above 12256");
        }
        if !cfg.names_digests.is_empty() && cfg.names_digests.len() != cfg.names_count + 1 {
            return bad("digests do not match names_count");
        }
        if cfg.codecs.is_empty() || cfg.codecs.len() > MAX_CODECS {
            return bad("codecs are not 1..8");
        }
        if l.stream_window > MAX_STREAM_WINDOW {
            return bad("stream_window is above 15");
        }
        if !Binding::new(facts).accepts(facts.mtu) {
            return bad("mtu is below the minimum unit or above 65535");
        }
        Ok(l)
    }

    /// The first retransmission timeout (section 6.5).
    pub fn ack_initial(&self, both: bool) -> u64 {
        match (self.ack_ms, both) {
            (0, true) => 2000,
            (0, false) => 400,
            (ms, _) => ms,
        }
    }

    /// The largest retransmission timeout, never below the initial one (section 6.4).
    pub fn ack_cap(&self, both: bool) -> u64 {
        self.ack_initial(both).max(if both { 8000 } else { 3200 })
    }

    /// The number of retransmissions before the session is lost.
    pub fn ack_retries(&self, both: bool) -> usize {
        match (self.retries, both) {
            (0, true) => 2,
            (0, false) => 5,
            (n, _) => n,
        }
    }
}
