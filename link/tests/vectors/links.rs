//! The link cases of a file: the link lines, the steps and the macros.

use std::collections::{BTreeMap, HashMap};

use crate::blocks::err;
use crate::model::{Block, Kind, Line, LinkCase, ParseError};
use crate::names::known_event;
use crate::spec;
use crate::steps::{self, Step};

pub fn link(
    file: &str,
    b: &Block,
    at: usize,
    macros: &HashMap<String, Vec<Step>>,
) -> Result<Kind, ParseError> {
    let (mut keys, mut ignored) = (BTreeMap::new(), Vec::new());
    for l in &b.body[..at] {
        match l.tokens[0].as_str() {
            "link" => {
                for t in &l.tokens[1..] {
                    let Some((k, v)) = t.split_once('=').filter(|(k, _)| !k.is_empty()) else {
                        return Err(err(file, l.no, format!("expected key=value, found {t:?}")));
                    };
                    keys.insert(k.to_string(), v.to_string());
                }
            }
            "ignore" => match l.tokens.as_slice() {
                [_, e, n] if e == "event" && known_event(n) => ignored.push(n.clone()),
                _ => {
                    return Err(err(
                        file,
                        l.no,
                        "expected 'ignore event NAME' with a known event",
                    ));
                }
            },
            _ => {}
        }
    }
    let spec = spec::build(keys).map_err(|m| err(file, b.head.no, m))?;
    let mut steps = Vec::new();
    for l in &b.body[at..] {
        if l.tokens[0] == "run" {
            steps.extend(run_macro(file, l, macros)?);
        } else {
            steps.push(step(file, l)?);
        }
    }
    Ok(Kind::Link(Box::new(LinkCase {
        spec,
        ignored,
        steps,
    })))
}

pub fn step(file: &str, l: &Line) -> Result<Step, ParseError> {
    steps::parse_step(l).map_err(|m| err(file, l.no, format!("{m} in '{}'", l.raw)))
}

pub fn run_macro(
    file: &str,
    l: &Line,
    macros: &HashMap<String, Vec<Step>>,
) -> Result<Vec<Step>, ParseError> {
    let found = macros.get(l.tokens.last().map_or("", String::as_str));
    let (true, Some(ms)) = (l.tokens.len() == 2, found) else {
        return Err(err(
            file,
            l.no,
            "expected 'run NAME' with a macro of this file",
        ));
    };
    ms.iter()
        .map(|m| {
            let mut s = step(
                file,
                &Line {
                    no: m.line,
                    raw: m.text.clone(),
                    tokens: m.text.split_whitespace().map(str::to_string).collect(),
                },
            )?;
            s.from = Some((l.tokens[1].clone(), l.no));
            Ok(s)
        })
        .collect()
}

/// The steps of a macro; it holds steps only.
pub fn macro_steps(file: &str, b: &Block) -> Result<Vec<Step>, ParseError> {
    b.body
        .iter()
        .map(|l| match l.tokens[0].as_str() {
            "ref" | "link" | "ignore" | "run" | "case" | "macro" => Err(err(
                file,
                l.no,
                format!("a macro holds steps only, no '{}'", l.tokens[0]),
            )),
            _ => step(file, l),
        })
        .collect()
}
