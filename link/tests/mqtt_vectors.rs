//! The shared vectors of the MQTT 5 binding, `mqtt.linkvec` (function cases of spec 4.7, docs/vectors.md "Function
//! cases of the MQTT 5 binding"): 117 cases of four functions, with no link and no broker. Every case runs; none is skipped.
//!
//! The file is in `testdata/pending` and not in `testdata/vectors`: the runner of the 16 files counts files and cases,
//! and this one is not among them yet. `LINK_MQTT_VECTORS` names another copy of it.
#![cfg(feature = "mqtt")]

use std::path::PathBuf;

use link::mqtt::{Direction, SizeError, inflight_limit, parse_topic, topic_name, unit_size};

/// What the file states.
const CASES: usize = 117;
/// And how many of each function.
const BY_FUNCTION: [(&str, usize); 4] = [
    ("mqtt_topic", 35),
    ("mqtt_parse_topic", 31),
    ("mqtt_unit_size", 43),
    ("mqtt_inflight", 8),
];

/// One function line of a case.
struct Case {
    name: String,
    func: String,
    args: Vec<(String, String)>,
    want: String,
}

impl Case {
    fn arg(&self, key: &str) -> &str {
        match self.args.iter().find(|(k, _)| k == key) {
            Some((_, v)) => v,
            None => panic!("{}: no argument {key}", self.name),
        }
    }

    fn number(&self, key: &str) -> Option<usize> {
        match self.arg(key) {
            "-" => None,
            n => Some(
                n.parse()
                    .unwrap_or_else(|_| panic!("{}: {key}={n}", self.name)),
            ),
        }
    }

    /// A byte string given as hex, as text when it is UTF-8 (a name that is not has no valid form).
    fn text(&self, key: &str) -> Option<String> {
        let hex = self.arg(key);
        let hex = if hex == "-" { "" } else { hex };
        let bytes: Vec<u8> = (0..hex.len() / 2)
            .map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).expect("hex"))
            .collect();
        String::from_utf8(bytes).ok()
    }

    fn dir(&self) -> Direction {
        match self.arg("dir") {
            "from-device" => Direction::FromDevice,
            "to-device" => Direction::ToDevice,
            d => panic!("{}: direction {d}", self.name),
        }
    }

    /// What this runtime says for the case, in the words of the file.
    fn got(&self) -> String {
        let hex = |s: String| s.bytes().map(|b| format!("{b:02X}")).collect::<String>();
        match self.func.as_str() {
            "mqtt_topic" => match (self.text("prefix"), self.text("device")) {
                (Some(p), Some(d)) => topic_name(&p, &d, self.dir()).map_or("ERROR".into(), hex),
                _ => "ERROR".into(),
            },
            "mqtt_parse_topic" => match (self.text("prefix"), self.text("topic")) {
                (Some(p), Some(t)) => parse_topic(&p, &t, self.dir()).map_or("ERROR".into(), hex),
                _ => "ERROR".into(),
            },
            "mqtt_unit_size" => {
                let (c, p) = (self.number("c").unwrap(), self.number("p"));
                match unit_size(
                    c,
                    p,
                    self.number("topic").unwrap(),
                    self.number("props").unwrap(),
                ) {
                    Ok(n) => n.to_string(),
                    Err(SizeError::InvalidArgument) => "INVALID_ARGUMENT".into(),
                    Err(SizeError::Down) => "DOWN".into(),
                }
            }
            "mqtt_inflight" => match inflight_limit(self.number("rm").map(|n| n as u32)) {
                Ok(n) => n.to_string(),
                Err(_) => "PROTOCOL_ERROR".into(),
            },
            f => panic!(
                "{}: a function that this runner does not have: {f}",
                self.name
            ),
        }
    }
}

/// The cases of the file: `case NAME` ... `end`, with one function line each.
fn read() -> Vec<Case> {
    let path = match std::env::var_os("LINK_MQTT_VECTORS") {
        Some(p) => PathBuf::from(p),
        None => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testdata/pending/mqtt.linkvec"),
    };
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    assert_eq!(text.lines().next(), Some("linkvec 1"), "the format line");
    let (mut cases, mut name) = (Vec::new(), String::new());
    for line in text.lines().map(str::trim) {
        if let Some(n) = line.strip_prefix("case ") {
            name = n.to_string();
        } else if line.starts_with("mqtt_") {
            let (call, want) = line
                .split_once(" -> ")
                .unwrap_or_else(|| panic!("{name}: no result"));
            let mut words = call.split_whitespace();
            let func = words.next().unwrap().to_string();
            let args = words
                .map(|w| w.split_once('=').unwrap_or_else(|| panic!("{name}: {w}")))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            cases.push(Case {
                name: name.clone(),
                func,
                args,
                want: want.trim().to_string(),
            });
        }
    }
    cases
}

#[test]
fn every_case_of_the_mqtt_vectors_passes() {
    let cases = read();
    assert_eq!(cases.len(), CASES, "the file has {CASES} cases");
    for (f, n) in BY_FUNCTION {
        assert_eq!(cases.iter().filter(|c| c.func == f).count(), n, "{f}");
    }
    let failed: Vec<String> = cases
        .iter()
        .filter_map(|c| {
            let got = c.got();
            (got != c.want).then(|| {
                format!(
                    "{}: {} gives {got}, the file says {}",
                    c.name, c.func, c.want
                )
            })
        })
        .collect();
    let passed = cases.len() - failed.len();
    println!(
        "mqtt vectors: {passed} of {} passed, {} failed, 0 skipped",
        cases.len(),
        failed.len()
    );
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
