//! The words of a line of the linkpeer 1 protocol (docs/interop.md sections 1 and 2).

/// Splits a line into words: one CR before the LF is dropped, words are separated by exactly
/// one space, and an empty word (a double space, or a space at either end) is an error.
pub fn split(line: &str) -> Result<Vec<&str>, String> {
    let line = line.strip_suffix('\r').unwrap_or(line);
    if line.is_empty() {
        return Err("empty line".into());
    }
    let words: Vec<&str> = line.split(' ').collect();
    if words.iter().any(|w| w.is_empty()) {
        return Err("empty word".into());
    }
    Ok(words)
}

/// An unsigned decimal number: digits only, at most `max`.
pub fn num(w: &str, max: u64) -> Result<u64, String> {
    if w.is_empty() || !w.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("bad number '{w}'"));
    }
    match w.parse::<u64>() {
        Ok(n) if n <= max => Ok(n),
        _ => Err(format!("number '{w}' too large")),
    }
}

/// Hex of some bytes; no bytes is the single character '-'.
pub fn hex(b: &[u8]) -> String {
    if b.is_empty() {
        return "-".into();
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// The bytes of a HEX word: '-' for none; upper or lower case.
pub fn unhex(w: &str) -> Result<Vec<u8>, String> {
    if w == "-" {
        return Ok(Vec::new());
    }
    if !w.len().is_multiple_of(2) || !w.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("bad hex '{w}'"));
    }
    Ok((0..w.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&w[i..i + 2], 16).unwrap_or(0))
        .collect())
}

/// splitmix64, the generator of the nonce series.
pub fn splitmix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}
