//! Varints (spec section 1): unsigned LEB128, minimal.

use alloc::vec::Vec;

/// The longest varint of any field of Link that a u32 can hold.
const MAX_LEN: usize = 5;

/// Why [`read_varint`] refused its input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VarintError {
    /// The input ends inside the varint before the allowed length.
    Truncated,
    /// A non-minimal varint, one that reaches the allowed length with the
    /// continuation bit still set, or one that does not fit a u32.
    Bad,
}

/// Appends `v` as an unsigned LEB128 varint.
pub fn append_varint(dst: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        dst.push((v & 0x7F) as u8 | 0x80);
        v >>= 7;
    }
    dst.push(v as u8);
}

/// Reads a minimal varint of at most `max` bytes from the start of `b` and
/// returns its value and its length.
///
/// A `max` above 5 is taken as 5, the longest varint of a u32. The range of a
/// field (for example 1..=16383 for an id) is checked by the caller.
pub fn read_varint(b: &[u8], max: usize) -> Result<(u32, usize), VarintError> {
    let max = max.min(MAX_LEN);
    let mut v = 0u32;
    for i in 0..max {
        let Some(&c) = b.get(i) else {
            return Err(VarintError::Truncated);
        };
        if i == 4 && c > 0x0F {
            return Err(VarintError::Bad); // does not fit a u32
        }
        v |= u32::from(c & 0x7F) << (7 * i);
        if c & 0x80 == 0 {
            if i > 0 && c == 0 {
                return Err(VarintError::Bad); // non-minimal
            }
            return Ok((v, i + 1));
        }
    }
    Err(VarintError::Bad) // max bytes, continuation bit still set
}
