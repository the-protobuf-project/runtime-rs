//! The steps of a case: what each line says, parsed once.

use std::collections::BTreeMap;

use link::core::Side;

use crate::lex::{dec_u64, hex_bytes, hex32, num, split_arrow};
use crate::model::Line;
use crate::steps_app;
use crate::steps_check::{parse_count, parse_got};

/// What a step does.
#[derive(Debug)]
pub enum Op {
    Now(u64),
    Clock(u64),
    Up(u32),
    Down,
    SetMtu(usize),
    Nonce(u32),
    Rx(Vec<u8>),
    Tx(Vec<u8>),
    /// The next private X25519 key for the key-pair source.
    Ephemeral([u8; 32]),
    /// The counter of the next SEALED packet.
    SendCounter(u32),
    Got {
        kind: String,
        name: String,
        want: BTreeMap<String, String>,
    },
    State(String),
    Count(Vec<(String, u64)>),
    Deadline(Option<u64>),
    Publish {
        ch: usize,
        id: u32,
        ack: bool,
        payload: Vec<u8>,
        want: String,
    },
    Call {
        ch: usize,
        id: u32,
        deadline: u32,
        payload: Vec<u8>,
        want: String,
        want_call: Option<u32>,
    },
    Cancel {
        call: u32,
        want: String,
    },
    Reply {
        call: u32,
        status: u32,
        payload: Vec<u8>,
        want: String,
    },
    Ping {
        want: String,
    },
    Close {
        reason: u32,
        want: String,
    },
    OnMessage(String),
    OnItem(String),
    OnRequest {
        reply: Option<(u32, Vec<u8>)>,
        want: String,
    },
    Item {
        call: u32,
        payload: Vec<u8>,
        want: String,
    },
    End {
        call: u32,
        want: String,
    },
    RItem {
        call: u32,
        payload: Vec<u8>,
        want: String,
    },
    Consume {
        side: Side,
        call: u32,
        n: u32,
        want: String,
    },
}

/// One step of a case, with its place in the file.
#[derive(Debug)]
pub struct Step {
    /// The line of the step; for a macro step the line inside the macro.
    pub line: usize,
    pub text: String,
    /// The macro that inserted it, with the line of the run line.
    pub from: Option<(String, usize)>,
    /// The step enters the core: the record of callbacks must be empty before it.
    pub enter: bool,
    pub op: Op,
}

impl Step {
    /// The place of the step in words.
    pub fn place(&self) -> String {
        match &self.from {
            None => format!("line {}", self.line),
            Some((m, at)) => format!("line {}, inserted by run {m} at line {at}", self.line),
        }
    }
}

pub fn one(a: &[String]) -> Result<&str, String> {
    match a {
        [s] => Ok(s),
        _ => Err(format!("expected one argument, found {}", a.len())),
    }
}

fn parse_core(k: &str, a: &[String]) -> Result<Option<Op>, String> {
    Ok(Some(match k {
        "now" => Op::Now(dec_u64(one(a)?)?),
        "clock" => Op::Clock(dec_u64(one(a)?)?),
        "up" => Op::Up(hex32(one(a)?)?),
        "down" if a.is_empty() => Op::Down,
        "down" => return Err(format!("unexpected arguments: {a:?}")),
        "set_mtu" => Op::SetMtu(num(one(a)?)?),
        "nonce" => Op::Nonce(hex32(one(a)?)?),
        "rx" => Op::Rx(hex_bytes(one(a)?)?),
        "tx" => Op::Tx(hex_bytes(one(a)?)?),
        "ephemeral" => Op::Ephemeral(
            hex_bytes(one(a)?)?
                .try_into()
                .map_err(|_| "an ephemeral key is 64 hex digits".to_string())?,
        ),
        "send_counter" => Op::SendCounter(hex32(one(a)?)?),
        "got" => parse_got(a)?,
        "state" => match one(a)? {
            s @ ("CLOSED" | "HELLO" | "ESTABLISHED" | "OPEN") => Op::State(s.to_string()),
            s => return Err(format!("unknown state {s:?}")),
        },
        "count" => parse_count(a)?,
        "deadline" => match one(a)? {
            "-" => Op::Deadline(None),
            s => Op::Deadline(Some(dec_u64(s)?)),
        },
        _ => return Ok(None),
    }))
}

/// Parses one step line; an unknown keyword is an unknown directive.
pub fn parse_step(l: &Line) -> Result<Step, String> {
    let (k, a) = (l.tokens[0].as_str(), &l.tokens[1..]);
    let op = match parse_core(k, a)? {
        Some(op) => op,
        None => steps_app::parse(k, a)?
            .ok_or_else(|| format!("unknown directive {k:?} in '{}'", l.raw))?,
    };
    let enter = matches!(
        op,
        Op::Now(_) | Op::Up(_) | Op::Down | Op::SetMtu(_) | Op::Rx(_) | Op::Tx(_)
    ) || steps_app::enters(&op);
    Ok(Step {
        line: l.no,
        text: l.raw.clone(),
        from: None,
        enter,
        op,
    })
}

/// Splits `front -> RESULT` into the key=value arguments and the result tokens.
pub fn arrow(a: &[String]) -> Result<(&[String], &[String]), String> {
    split_arrow(a).ok_or_else(|| "missing '-> RESULT'".to_string())
}
