//! COBS framing (spec section 4.4).

use alloc::vec::Vec;
use core::fmt;

/// The longest run of non-zero bytes that one COBS block carries.
const MAX_RUN: usize = 254;

/// The error of [`decode_cobs`]: a zero byte anywhere in the input, a code byte
/// that runs past the end, or a zero code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CobsError;

impl fmt::Display for CobsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("link: bad COBS input")
    }
}

impl core::error::Error for CobsError {}

/// The largest length of the COBS encoding of `n` bytes: `n` plus
/// `ceil(n / 254)`, and 1 for `n = 0` (spec section 4.4). It is exact when the
/// content has no zero byte; with zero bytes the encoding can be shorter.
pub const fn encoded_size(n: usize) -> usize {
    if n == 0 { 1 } else { n + n.div_ceil(MAX_RUN) }
}

/// Appends the canonical COBS encoding of `src` to `dst`, without the delimiter
/// (spec section 4.4). The appended bytes contain no zero.
pub fn append_cobs(dst: &mut Vec<u8>, src: &[u8]) {
    let mut i = 0;
    loop {
        let run = src[i..]
            .iter()
            .take(MAX_RUN)
            .take_while(|&&b| b != 0)
            .count();
        dst.push((run + 1) as u8);
        dst.extend_from_slice(&src[i..i + run]);
        i += run;
        if i == src.len() {
            return;
        }
        if run < MAX_RUN {
            i += 1; // the zero that ends the run, also when it is the last byte
            if i == src.len() {
                // a zero that ends the content closes one more, empty block
                dst.push(1);
                return;
            }
        }
    }
}

/// Appends the decoding of `src` to `dst`. It accepts every input the rules of
/// spec section 4.4 accept, non-canonical ones included. On an error `dst` is as
/// it was given.
pub fn decode_cobs(dst: &mut Vec<u8>, src: &[u8]) -> Result<(), CobsError> {
    if src.contains(&0) {
        return Err(CobsError);
    }
    let start = dst.len();
    let mut i = 0;
    while i < src.len() {
        let code = usize::from(src[i]);
        if src.len() - i - 1 < code - 1 {
            dst.truncate(start);
            return Err(CobsError);
        }
        dst.extend_from_slice(&src[i + 1..i + code]);
        i += code;
        if code < 255 && i < src.len() {
            dst.push(0);
        }
    }
    Ok(())
}

/// Appends the stream frame of `content`: COBS(content) and the delimiter,
/// preceded by one extra zero byte when `lead` is true (the first frame after the
/// transport came up, or a frame taken 100 ms or more after the last).
pub fn append_frame(dst: &mut Vec<u8>, content: &[u8], lead: bool) {
    if lead {
        dst.push(0);
    }
    append_cobs(dst, content);
    dst.push(0);
}
