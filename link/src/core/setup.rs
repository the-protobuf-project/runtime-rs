//! SETUP: the TLVs, the agreement of names, schemas and codecs (sections 8.5, 9).

use alloc::vec::Vec;

use super::Core;
use super::events::EventCode;
use super::limits::MAX_CODECS;
use super::listener::Listener;
use super::status::{ACK_MALFORMED, ACK_OK, ACK_UNSUPPORTED};

// The TLVs of a SETUP (spec section 8.5).
const TLV_NAMES: u8 = 1;
const TLV_SCHEMA: u8 = 2;
const TLV_CODECS: u8 = 3;
const CRITICAL: u8 = 0x80;

/// What a valid SETUP of the peer carries.
#[derive(Default)]
pub(super) struct SetupInfo {
    names_count: usize,
    names_digest: u32,
    schema: u32,
    codecs: [u8; MAX_CODECS],
    ncodecs: usize,
}

/// Notes TLV `t` as seen; false when it is a repeat or out of order.
fn in_order(seen: &mut u8, t: u8) -> bool {
    let ok = *seen & (1 << t) == 0 && *seen >> t == 0;
    if ok {
        *seen |= 1 << t;
    }
    ok
}

/// Scans the TLVs left to right; the first failure decides.
pub(super) fn parse_setup(p: &[u8]) -> (u8, SetupInfo) {
    let (mut info, mut seen, mut status, mut pos) = (SetupInfo::default(), 0u8, ACK_OK, 0);
    while pos < p.len() && status == ACK_OK {
        let n = if p.len() - pos >= 2 {
            usize::from(p[pos + 1])
        } else {
            p.len()
        };
        if pos + 2 + n > p.len() {
            status = ACK_MALFORMED;
        } else {
            let (t, v) = (p[pos], &p[pos + 2..pos + 2 + n]);
            if t == TLV_NAMES && n == 6 && in_order(&mut seen, t) {
                info.names_count = usize::from(u16::from_le_bytes([v[0], v[1]]));
                info.names_digest = u32::from_le_bytes([v[2], v[3], v[4], v[5]]);
            } else if t == TLV_SCHEMA && n == 4 && in_order(&mut seen, t) {
                info.schema = u32::from_le_bytes([v[0], v[1], v[2], v[3]]);
            } else if t == TLV_CODECS && (1..=MAX_CODECS).contains(&n) && in_order(&mut seen, t) {
                info.codecs[..n].copy_from_slice(v);
                info.ncodecs = n;
            } else if (TLV_NAMES..=TLV_CODECS).contains(&t) {
                status = ACK_MALFORMED;
            } else if t >= CRITICAL {
                status = ACK_UNSUPPORTED;
            }
        }
        pos += 2 + n;
    }
    if status == ACK_OK && seen != (1 << TLV_NAMES | 1 << TLV_SCHEMA | 1 << TLV_CODECS) {
        status = ACK_MALFORMED;
    }
    (status, info)
}

impl<L: Listener> Core<L> {
    /// The (k, digest) this side sends in its NAMES TLV (section 8.5).
    fn own_names(&self) -> (usize, u32) {
        let own = self.cfg.names_count;
        let digests = &self.cfg.names_digests;
        let agreed = own.min(self.s.peer.names_count);
        let k = if agreed == 0 {
            0
        } else if agreed < digests.len() {
            agreed
        } else {
            own
        };
        if k == 0 || k >= digests.len() {
            (k, 0)
        } else {
            (k, digests[k])
        }
    }

    /// Writes this side's SETUP payload into `out`.
    pub(super) fn build_setup(&self, out: &mut Vec<u8>) {
        let (k, digest) = self.own_names();
        out.clear();
        out.extend_from_slice(&[TLV_NAMES, 6]);
        out.extend_from_slice(&(k as u16).to_le_bytes());
        out.extend_from_slice(&digest.to_le_bytes());
        out.extend_from_slice(&[TLV_SCHEMA, 4]);
        out.extend_from_slice(&self.cfg.schema_digest.to_le_bytes());
        out.extend_from_slice(&[TLV_CODECS, self.cfg.codecs.len() as u8]);
        out.extend_from_slice(&self.cfg.codecs);
    }

    /// Computes section 9 from the peer's SETUP and reports every difference, in
    /// the order of section 8.6.
    pub(super) fn apply_agreement(&mut self, info: &SetupInfo) {
        let agreed = self.cfg.names_count.min(self.s.peer.names_count);
        let (k, digest) = self.own_names();
        let names_ok = agreed == 0
            || (k == agreed && info.names_count == agreed && digest == info.names_digest);
        self.s.agreed_names = if names_ok { agreed } else { 0 };
        self.s.schemas_equal = info.schema == self.cfg.schema_digest;
        let peer = &info.codecs[..info.ncodecs];
        let own = &self.cfg.codecs;
        self.s.tx_codec = own.iter().copied().find(|o| peer.contains(o));
        self.s.rx_codec = peer.iter().copied().find(|p| own.contains(p));
        if !names_ok {
            self.rep.event(EventCode::NamesDiffer, 0, 0);
        }
        if !self.s.schemas_equal {
            self.rep.event(EventCode::SchemasDiffer, 0, 0);
        }
        if self.s.tx_codec.is_none() {
            self.rep.event(EventCode::NoCodec, 0, 0);
        }
    }
}
