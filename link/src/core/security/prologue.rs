//! The 36-byte prologue of the handshake and the HELLO bytes it binds (spec section 10.3).

use crate::wire::Hello;

/// The size of the prologue.
pub const PROLOGUE_SIZE: usize = 36;

/// HELLO bytes 1 and 10 to 17: versions, max_packet, max_message, frag_window, capabilities
/// and names_count, as they travel. The same in every HELLO of one nonce (spec section 3.4).
pub type HelloPart = [u8; 9];

/// The part of a HELLO that the prologue copies.
pub fn hello_part(h: &Hello) -> HelloPart {
    let (p, m, n) = (
        h.max_packet.to_le_bytes(),
        h.max_message.to_le_bytes(),
        h.names_count.to_le_bytes(),
    );
    [
        h.versions,
        p[0],
        p[1],
        m[0],
        m[1],
        h.frag_window,
        h.capabilities,
        n[0],
        n[1],
    ]
}

/// One side's share of the prologue: its nonce and the HELLO part it sent.
#[derive(Clone, Copy, Debug)]
pub struct Side {
    /// my_nonce of that side.
    pub nonce: u32,
    /// Its HELLO bytes 1 and 10 to 17.
    pub part: HelloPart,
}

/// The prologue: `tpp.link`, the suite, the key id, then the initiator's share, then the
/// responder's.
pub fn prologue(suite: u8, key_id: u8, initiator: &Side, responder: &Side) -> [u8; PROLOGUE_SIZE] {
    let mut p = [0u8; PROLOGUE_SIZE];
    p[..8].copy_from_slice(b"tpp.link");
    p[8] = suite;
    p[9] = key_id;
    for (at, s) in [(10, initiator), (23, responder)] {
        p[at..at + 4].copy_from_slice(&s.nonce.to_le_bytes());
        p[at + 4..at + 13].copy_from_slice(&s.part);
    }
    p
}
