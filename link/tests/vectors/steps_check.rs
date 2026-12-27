//! The parse of the steps that check: got and count.

use crate::lex::{Args, dec_u64};
use crate::names::known_event;
use crate::steps::Op;

pub fn parse_got(a: &[String]) -> Result<Op, String> {
    let Some((kind, mut rest)) = a.split_first() else {
        return Err("got what?".into());
    };
    let mut name = String::new();
    if kind == "event" {
        match rest.split_first() {
            Some((n, r)) if known_event(n) => (name, rest) = (n.clone(), r),
            _ => return Err(format!("unknown event in {:?}", a.join(" "))),
        }
    } else if !matches!(
        kind.as_str(),
        "message" | "request" | "result" | "item" | "ritem"
    ) {
        return Err(format!("unknown callback {kind:?}"));
    }
    let mut kv = Args::new(rest)?;
    let keys = [
        "ch", "id", "ack", "call", "deadline", "status", "payload", "arg",
    ];
    let want = keys
        .iter()
        .filter_map(|k| kv.opt(k).map(|v| (k.to_string(), v)))
        .collect();
    kv.done()?;
    Ok(Op::Got {
        kind: kind.clone(),
        name,
        want,
    })
}

pub fn parse_count(a: &[String]) -> Result<Op, String> {
    if a.is_empty() {
        return Err("count what?".into());
    }
    let mut ws = Vec::new();
    for t in a {
        let known = |n: &str| {
            link::core::Counter::from_name(n).is_some()
                || link::core::SecurityCounter::from_name(n).is_some()
        };
        match t.split_once('=') {
            Some((n, v)) if known(n) => ws.push((n.to_string(), dec_u64(v)?)),
            _ => return Err(format!("unknown counter in {t:?}")),
        }
    }
    Ok(Op::Count(ws))
}
