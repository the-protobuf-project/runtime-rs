//! Reading the bytes of a unit: what kind it is, and what a required side may send plain.

use link::core::Key;

/// A key of 32 bytes that is the same byte repeated.
pub fn key(b: u8) -> Key {
    [b; 32]
}

/// Whether a unit is a SECURE message (DATA, channel 0, kind 3).
pub fn is_secure(u: &[u8]) -> bool {
    (u[0] >> 4) & 3 == 1 && u[1] == 0x03
}

/// Whether a unit is a SEALED packet.
pub fn is_sealed(u: &[u8]) -> bool {
    (u[0] >> 4) & 3 == 3
}

/// Whether a unit is a HELLO.
pub fn is_hello(u: &[u8]) -> bool {
    (u[0] >> 4) & 3 == 0
}

/// A unit that a required side may send plain: HELLO, SEALED, SECURE, or an ACK of channel 0.
pub fn plain_allowed(u: &[u8]) -> bool {
    match (u[0] >> 4) & 3 {
        0 | 3 => true,
        1 => u[1] == 0x03,
        _ => u[1] >> 4 == 0,
    }
}
