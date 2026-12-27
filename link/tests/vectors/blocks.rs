//! Reading a vector file: lines, blocks, macros and the kind of each case.

use crate::fnc;
use crate::model::{Block, Case, Kind, Line, ParseError};

fn err(file: &str, line: usize, msg: impl Into<String>) -> ParseError {
    ParseError {
        file: file.to_string(),
        line,
        msg: msg.into(),
    }
}

fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

/// Reads the text of a vector file; `file` is the name used in messages.
pub fn parse(file: &str, text: &str) -> Result<Vec<Case>, ParseError> {
    let lines: Vec<Line> = text
        .lines()
        .enumerate()
        .filter_map(|(i, l)| {
            let raw = l.split('#').next().unwrap_or("").trim().to_string();
            (!raw.is_empty()).then(|| Line {
                no: i + 1,
                tokens: raw.split_whitespace().map(str::to_string).collect(),
                raw,
            })
        })
        .collect();
    let Some(first) = lines.first() else {
        return Err(err(file, 1, "empty file"));
    };
    if first.raw != "linkvec 1" {
        return Err(err(file, first.no, "the first line is not 'linkvec 1'"));
    }
    let blocks = read_blocks(file, &lines[1..])?;
    let mut cases = Vec::new();
    for b in blocks.into_iter().filter(|b| b.head.tokens[0] == "case") {
        cases.push(case(file, b)?);
    }
    Ok(cases)
}

fn read_blocks(file: &str, lines: &[Line]) -> Result<Vec<Block>, ParseError> {
    let (mut out, mut names, mut i) = (Vec::new(), Vec::<String>::new(), 0);
    while i < lines.len() {
        let head = &lines[i];
        let word = head.tokens[0].as_str();
        if word != "case" && word != "macro" {
            return Err(err(
                file,
                head.no,
                format!("unknown directive {word:?} (expected case or macro)"),
            ));
        }
        if head.tokens.len() != 2 || !is_name(&head.tokens[1]) {
            return Err(err(
                file,
                head.no,
                format!("expected '{word} NAME' with lower case, digits and underscore"),
            ));
        }
        let name = head.tokens[1].clone();
        if names.contains(&name) {
            return Err(err(
                file,
                head.no,
                format!("the name '{name}' is used twice"),
            ));
        }
        names.push(name.clone());
        let Some(end) = lines[i + 1..].iter().position(|l| l.raw == "end") else {
            return Err(err(file, head.no, format!("{word} {name} has no 'end'")));
        };
        out.push(Block {
            head: head.clone(),
            name,
            body: lines[i + 1..i + 1 + end].to_vec(),
        });
        i += end + 2;
    }
    Ok(out)
}

/// A case is a function case when its first line after the header is a function.
fn case(file: &str, b: Block) -> Result<Case, ParseError> {
    let header = |l: &Line| matches!(l.tokens[0].as_str(), "ref" | "link" | "ignore");
    let at = b
        .body
        .iter()
        .position(|l| !header(l))
        .unwrap_or(b.body.len());
    let rest = b.body[at..].to_vec();
    let kind = match rest.first() {
        Some(l) if fnc::is_function(&l.tokens[0]) => {
            if rest.len() != 1 {
                return Err(err(
                    file,
                    rest[1].no,
                    "a function case holds one function line and no steps",
                ));
            }
            if let Some(h) = b.body[..at].iter().find(|l| l.tokens[0] != "ref") {
                return Err(err(
                    file,
                    h.no,
                    "a function case has no link and no ignore line",
                ));
            }
            let run = fnc::parse(l).map_err(|m| err(file, l.no, format!("{m} in '{}'", l.raw)))?;
            Kind::Func {
                run,
                text: l.raw.clone(),
            }
        }
        _ => Kind::Link,
    };
    Ok(Case {
        file: file.to_string(),
        name: b.name,
        line: b.head.no,
        kind,
    })
}
