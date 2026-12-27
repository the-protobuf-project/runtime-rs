//! A got line: the oldest recorded callback against what the line writes.

use crate::ctx::event_arg;
use crate::lex::{explain, hex_bytes};
use crate::run::Run;

impl Run {
    pub fn got(
        &mut self,
        kind: &str,
        name: &str,
        want: &std::collections::BTreeMap<String, String>,
    ) -> Result<(), String> {
        let label = if name.is_empty() {
            kind.to_string()
        } else {
            format!("{kind} {name}")
        };
        let Some(r) = self.ctx().recs.pop_front() else {
            return Err(format!("expected callback {label:?}, none recorded"));
        };
        let ev_name = r.ev.map_or("", |e| e.code.name());
        if r.kind != kind || (kind == "event" && ev_name != name) {
            return Err(format!(
                "expected a callback {label:?}, the oldest recorded one is: {}",
                r.render()
            ));
        }
        let mut have = std::collections::BTreeMap::new();
        for (k, v) in [
            ("ch", r.ch),
            ("id", r.id),
            ("call", r.call),
            ("deadline", r.deadline),
            ("status", r.status),
        ] {
            have.insert(k, v.to_string());
        }
        have.insert("ack", u8::from(r.ack).to_string());
        if let Some(e) = &r.ev {
            have.insert("arg", event_arg(e));
            have.insert("status", e.arg2.to_string());
        } else {
            have.insert("arg", "0".into());
        }
        let mut diffs = Vec::new();
        for (k, w) in want {
            if k == "payload" {
                let b = hex_bytes(w)?;
                if b != r.payload {
                    diffs.push(format!("payload: {}", explain(&b, &r.payload)));
                }
            } else if have[k.as_str()] != *w {
                diffs.push(format!("{k}: expected {w}, got {}", have[k.as_str()]));
            }
        }
        match diffs.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "got {label}: {} [recorded: {}]",
                diffs.join("; "),
                r.render()
            )),
        }
    }
}
