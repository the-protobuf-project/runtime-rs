//! The record of one call or publish at one end.

use crate::core::{TraceCode, TraceEvent};

/// One moment of a call: an event, without the fields that name the call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Moment {
    /// Which event.
    pub code: TraceCode,
    /// The kind of the message it belongs to: 1 for the REQUEST of a call, 2 its REPLY, 3 its CANCEL.
    pub kind: u8,
    /// The number of the event on its link.
    pub n: u32,
    /// The monotonic stamp of the event in ns (0 when the layer gave none).
    pub at_ns: i64,
    /// The time the core was given.
    pub now_ms: u64,
    /// The status of the event, by code.
    pub status: u8,
    /// The size of the event, by code.
    pub size: u32,
    /// The aux of the event, by code.
    pub aux: u32,
}

impl From<&TraceEvent> for Moment {
    fn from(e: &TraceEvent) -> Self {
        Self {
            code: e.code,
            kind: e.kind,
            n: e.n,
            at_ns: e.at_ns,
            now_ms: e.now_ms,
            status: e.status,
            size: e.size,
            aux: e.aux,
        }
    }
}

/// Whether a record is a call or a publish.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RecordKind {
    /// A REQUEST and what follows it.
    Call,
    /// A PUBLISH, acknowledged or not.
    Publish,
}

/// What two ends of one call have in common: the caller's nonce and the call id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CallKey {
    /// The nonce of the end that issued the call.
    pub caller_nonce: u32,
    /// The call id, which the caller can use again after the call ended.
    pub call_id: u16,
}

/// Everything one end saw of one call or publish, in the order of its events.
#[derive(Clone, Debug)]
pub struct CallRecord {
    /// A call or a publish.
    pub kind: RecordKind,
    /// 0: this end issued it, 1: it served or received it.
    pub side: u8,
    /// My nonce and the peer's, the key of the session.
    pub session: (u32, u32),
    /// The call id; 0 for a publish.
    pub call_id: u16,
    /// The channel.
    pub channel: u8,
    /// The method or topic id.
    pub id: u16,
    /// For a publish: the sequence number and space, once the first packet was taken.
    pub seq: Option<(u8, bool)>,
    /// The moments, in the order of the events (`n`).
    pub moments: Vec<Moment>,
    /// The Link status of DONE; 0 until the record is finished.
    pub status: u8,
    /// The retransmissions of DONE.
    pub retransmits: u32,
}

impl CallRecord {
    /// The key that joins this record with the other end's: the caller's nonce is mine at the
    /// caller and the peer's at the callee.
    pub fn key(&self) -> CallKey {
        let caller_nonce = if self.side == 0 {
            self.session.0
        } else {
            self.session.1
        };
        CallKey {
            caller_nonce,
            call_id: self.call_id,
        }
    }

    /// The first moment with this code, of any message of the call.
    pub fn moment(&self, code: TraceCode) -> Option<&Moment> {
        self.moments.iter().find(|m| m.code == code)
    }

    /// The first moment with this code and message kind (REQUEST 1, REPLY 2, CANCEL 3).
    pub fn moment_of(&self, code: TraceCode, kind: u8) -> Option<&Moment> {
        self.moments
            .iter()
            .find(|m| m.code == code && m.kind == kind)
    }

    /// The payload bytes of the REQUEST (START at the caller, IN at the callee), if seen.
    pub fn request_bytes(&self) -> Option<u32> {
        let m = self
            .moment(TraceCode::Start)
            .or_else(|| self.moment(TraceCode::In))?;
        Some(m.size)
    }
}
