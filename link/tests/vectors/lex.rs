//! The lexical forms of the format: byte strings, numbers, key=value, arrows.

use std::collections::BTreeMap;

/// Reads a byte string: an even number of upper-case hex digits, or `-`.
pub fn hex_bytes(s: &str) -> Result<Vec<u8>, String> {
    if s == "-" {
        return Ok(Vec::new());
    }
    if !s.len().is_multiple_of(2) {
        return Err(format!("not a byte string (odd length): {s:?}"));
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    s.as_bytes()
        .chunks(2)
        .map(|p| match (nibble(p[0]), nibble(p[1])) {
            (Some(h), Some(l)) => Ok(h << 4 | l),
            _ => Err(format!(
                "not a byte string (upper-case hex digits only): {s:?}"
            )),
        })
        .collect()
}

/// Reads a decimal number that fits 64 bits.
pub fn dec_u64(s: &str) -> Result<u64, String> {
    if s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()) {
        return Err(format!("not a decimal number: {s:?}"));
    }
    s.parse().map_err(|_| format!("too large: {s:?}"))
}

/// Reads a decimal number that fits an int32.
pub fn num(s: &str) -> Result<usize, String> {
    let v = dec_u64(s)?;
    if v > i32::MAX as u64 {
        return Err(format!("too large: {s:?}"));
    }
    Ok(v as usize)
}

/// Reads 0 or 1.
pub fn flag(s: &str) -> Result<bool, String> {
    match s {
        "0" => Ok(false),
        "1" => Ok(true),
        _ => Err(format!("expected 0 or 1: {s:?}")),
    }
}

/// Reads a nonce, digest or crc: 8 upper-case hex digits.
pub fn hex32(s: &str) -> Result<u32, String> {
    if s.len() != 8
        || !s
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'A'..=b'F').contains(&c))
    {
        return Err(format!("not 8 upper-case hex digits: {s:?}"));
    }
    u32::from_str_radix(s, 16).map_err(|e| e.to_string())
}

/// The key=value arguments of a line; `done` fails on a missing or unused key.
pub struct Args {
    map: BTreeMap<String, String>,
    errs: Vec<String>,
}

impl Args {
    /// Parses tokens as key=value; a key twice is an error.
    pub fn new(tokens: &[String]) -> Result<Self, String> {
        let mut map = BTreeMap::new();
        for t in tokens {
            let Some((k, v)) = t.split_once('=').filter(|(k, _)| !k.is_empty()) else {
                return Err(format!("expected key=value, found {t:?}"));
            };
            if map.insert(k.to_string(), v.to_string()).is_some() {
                return Err(format!("key {k:?} twice"));
            }
        }
        Ok(Self {
            map,
            errs: Vec::new(),
        })
    }

    /// The value of a key that must be there.
    pub fn need(&mut self, k: &str) -> String {
        self.map.remove(k).unwrap_or_else(|| {
            self.errs.push(format!("missing key {k}"));
            String::new()
        })
    }

    /// The value of a key that may be absent; it is taken out.
    pub fn opt(&mut self, k: &str) -> Option<String> {
        self.map.remove(k)
    }

    /// Records a failure to read a value of this line.
    pub fn fail(&mut self, msg: impl Into<String>) {
        self.errs.push(msg.into());
    }

    /// An error for a missing or an unknown key.
    pub fn done(mut self) -> Result<(), String> {
        let unknown: Vec<String> = self
            .map
            .keys()
            .map(|k| format!("unknown key {k}"))
            .collect();
        self.errs.extend(unknown);
        if self.errs.is_empty() {
            Ok(())
        } else {
            Err(self.errs.join("; "))
        }
    }
}

/// Cuts tokens at `->`: what is in front and what follows.
pub fn split_arrow(t: &[String]) -> Option<(&[String], &[String])> {
    t.iter()
        .position(|s| s == "->")
        .map(|i| (&t[..i], &t[i + 1..]))
}

/// Prints bytes as hex, cut after 48 bytes.
pub fn show(b: &[u8]) -> String {
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02X}")).collect::<String>();
    match b.len() {
        0 => "-".to_string(),
        1..=48 => hex(b),
        n => format!("{}...[{n} bytes]", hex(&b[..48])),
    }
}

/// Says how two byte strings differ.
pub fn explain(want: &[u8], got: &[u8]) -> String {
    let mut s = format!(
        "expected {} ({} bytes), got {} ({} bytes)",
        show(want),
        want.len(),
        show(got),
        got.len()
    );
    if let Some(at) = want.iter().zip(got).position(|(w, g)| w != g) {
        s += &format!(
            "; first difference at byte {at} (expected {:02X}, got {:02X})",
            want[at], got[at]
        );
    }
    s
}
