//! The message headers of every kind (spec section 7.1).

use alloc::vec::Vec;

use super::varint::{append_varint, read_varint};

/// Message kinds on channels 1..15 (spec section 7.1); on channel 0 the kind
/// nibble is the control opcode.
pub mod kind {
    /// A publish: topic id, then the payload.
    pub const PUBLISH: u8 = 0;
    /// A call: method id, call id, deadline, then the request.
    pub const REQUEST: u8 = 1;
    /// The answer to a call: call id, status, then the response.
    pub const REPLY: u8 = 2;
    /// Cancels a call: call id.
    pub const CANCEL: u8 = 3;
    /// An item of the request stream of a call.
    pub const ITEM: u8 = 4;
    /// The end of the request stream.
    pub const END: u8 = 5;
    /// An item of the reply stream of a call.
    pub const RITEM: u8 = 6;
    /// Credit for the request stream, given by the callee.
    pub const GRANT: u8 = 7;
    /// Credit for the reply stream, given by the caller.
    pub const RGRANT: u8 = 8;
}

/// The largest topic or method id.
pub const MAX_ID: u16 = 16383;
/// The largest call id; 0 is a header error.
pub const MAX_CALL_ID: u16 = 65535;
/// The largest `deadline_ms` of a REQUEST; 0 is a header error.
pub const MAX_DEADLINE_MS: u32 = 2_097_151;

/// The message header of one kind. Only the fields the kind has are meaningful:
/// PUBLISH has `id`; REQUEST has `id`, `call_id` and `deadline_ms`; REPLY has
/// `call_id` and `status`; CANCEL, ITEM, END and RITEM have `call_id`; GRANT and
/// RGRANT have `call_id` and `limit`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Header {
    /// The topic or method id.
    pub id: u16,
    /// The call id, 1..=65535.
    pub call_id: u16,
    /// The relative deadline of a REQUEST in milliseconds.
    pub deadline_ms: u32,
    /// The status of a REPLY.
    pub status: u8,
    /// The stream limit of a GRANT or RGRANT.
    pub limit: u8,
}

/// Reports whether `kind` has no payload: CANCEL, END, GRANT and RGRANT.
pub const fn has_no_payload(kind: u8) -> bool {
    matches!(kind, kind::CANCEL | kind::END | kind::GRANT | kind::RGRANT)
}

/// Reads the message header of `kind` from the start of `body` and returns it
/// with the payload that follows.
///
/// `None` is any header error (spec section 5.4 step 5: the message is answered
/// MALFORMED): a cut-off, non-minimal or out-of-range field, a call id of 0, a
/// payload byte after a CANCEL, END, GRANT or RGRANT, and a kind that has no
/// header (9 to 15). The caller has already answered UNSUPPORTED for a kind it
/// does not know, and checks that a first fragment has a payload byte after its
/// header.
pub fn parse_header(kind: u8, body: &[u8]) -> Option<(Header, &[u8])> {
    let mut h = Header::default();
    let mut pos = 0;
    if kind == kind::PUBLISH || kind == kind::REQUEST {
        let (id, n) = read_varint(body, 2).ok()?;
        if !(1..=u32::from(MAX_ID)).contains(&id) {
            return None;
        }
        h.id = id as u16;
        pos = n;
    }
    match kind {
        kind::PUBLISH => return Some((h, &body[pos..])),
        kind::REQUEST..=kind::RGRANT => {}
        _ => return None,
    }
    let call = body.get(pos..pos + 2)?;
    h.call_id = u16::from_le_bytes([call[0], call[1]]);
    pos += 2;
    if h.call_id == 0 {
        return None;
    }
    match kind {
        kind::REQUEST => {
            let (ms, n) = read_varint(&body[pos..], 3).ok()?;
            if !(1..=MAX_DEADLINE_MS).contains(&ms) {
                return None;
            }
            h.deadline_ms = ms;
            pos += n;
        }
        kind::REPLY | kind::GRANT | kind::RGRANT => {
            let byte = *body.get(pos)?;
            if kind == kind::REPLY {
                h.status = byte;
            } else {
                h.limit = byte;
            }
            pos += 1;
        }
        _ => {}
    }
    if has_no_payload(kind) && body.len() > pos {
        return None;
    }
    Some((h, &body[pos..]))
}

/// Appends the message header of `kind` to `dst`. The fields must be in range; a
/// kind above 8 appends nothing.
pub fn append_header(dst: &mut Vec<u8>, kind: u8, h: &Header) {
    if kind > kind::RGRANT {
        return;
    }
    if kind == kind::PUBLISH || kind == kind::REQUEST {
        append_varint(dst, u32::from(h.id));
    }
    if kind == kind::PUBLISH {
        return;
    }
    dst.extend_from_slice(&h.call_id.to_le_bytes());
    match kind {
        kind::REQUEST => append_varint(dst, h.deadline_ms),
        kind::REPLY => dst.push(h.status),
        kind::GRANT | kind::RGRANT => dst.push(h.limit),
        _ => {}
    }
}
