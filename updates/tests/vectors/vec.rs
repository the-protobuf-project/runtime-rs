//! Reads the vector files.

use std::collections::HashMap;
use std::path::Path;

/// One line of a vector file.
pub struct Case {
    pub kind: String,
    pub name: String,
    pub input: HashMap<String, String>,
    pub output: HashMap<String, String>,
    /// The first word after the arrow.
    pub answer: String,
}

/// The cases of a file of testdata, in order.
pub fn read(name: &str) -> Vec<Case> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("testdata")
        .join(name);
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(parse)
        .collect()
}

fn parse(line: &str) -> Case {
    let (left, right) = line.split_once(" -> ").unwrap_or((line, ""));
    let words: Vec<&str> = left.split_whitespace().collect();
    Case {
        kind: words[0].into(),
        name: words
            .get(1)
            .filter(|w| !w.contains('='))
            .map_or(String::new(), |w| w.to_string()),
        input: pairs(left),
        output: pairs(right),
        answer: right
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_string(),
    }
}

fn pairs(s: &str) -> HashMap<String, String> {
    s.split_whitespace()
        .filter_map(|w| w.split_once('='))
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
}

/// Decodes hexadecimal digits; "-" is empty.
pub fn hex(s: &str) -> Vec<u8> {
    if s == "-" {
        return Vec::new();
    }
    assert!(s.len().is_multiple_of(2), "{s}");
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// Decodes N bytes.
pub fn array<const N: usize>(s: &str) -> [u8; N] {
    hex(s).try_into().unwrap()
}
