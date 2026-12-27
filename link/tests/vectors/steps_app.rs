//! The steps that call the application side of the core.

use link::core::Side;

use crate::lex::{Args, flag, hex_bytes, num};
use crate::names::parse_result;
use crate::steps::{Op, arrow};
use crate::steps_call::{call, on_request};

/// Whether the step calls the core, so that no callback may be left unmatched.
pub fn enters(op: &Op) -> bool {
    matches!(
        op,
        Op::Publish { .. }
            | Op::Call { .. }
            | Op::Cancel { .. }
            | Op::Reply { .. }
            | Op::Ping { .. }
            | Op::Close { .. }
            | Op::Item { .. }
            | Op::End { .. }
            | Op::RItem { .. }
            | Op::Consume { .. }
    )
}

pub fn int(kv: &mut Args, k: &str) -> usize {
    num(&kv.need(k)).unwrap_or_else(|e| {
        kv.fail(format!("{k}: {e}"));
        0
    })
}

pub fn payload(kv: &mut Args) -> Vec<u8> {
    hex_bytes(&kv.need("payload")).unwrap_or_else(|e| {
        kv.fail(e);
        Vec::new()
    })
}

/// `key=value ... -> RESULT`: the arguments and the result name.
fn with_result(a: &[String]) -> Result<(Args, String), String> {
    let (front, back) = arrow(a)?;
    Ok((Args::new(front)?, parse_result(back, false)?))
}

fn on(a: &[String], what: &str) -> Result<String, String> {
    match arrow(a)? {
        (&[], back) => parse_result(back, true),
        _ => Err(format!("expected '{what} -> RESULT'")),
    }
}

/// Parses an application step; none when the keyword is not one of them.
pub fn parse(k: &str, a: &[String]) -> Result<Option<Op>, String> {
    let known = [
        "publish",
        "call",
        "cancel",
        "reply",
        "ping",
        "close",
        "on_message",
        "on_request",
        "on_item",
        "item",
        "end",
        "ritem",
        "consume",
    ];
    if !known.contains(&k) {
        return Ok(None);
    }
    match k {
        "on_message" => return Ok(Some(Op::OnMessage(on(a, k)?))),
        "on_item" => return Ok(Some(Op::OnItem(on(a, k)?))),
        "on_request" => return on_request(a).map(Some),
        "call" => return call(a).map(Some),
        _ => {}
    }
    let (mut own, want) = with_result(a)?;
    let kv = &mut own;
    let op = match k {
        "publish" => {
            let (ch, id) = (int(kv, "ch"), int(kv, "id"));
            let ack = flag(&kv.need("ack")).unwrap_or_else(|e| {
                kv.fail(e);
                false
            });
            Op::Publish {
                ch,
                id: id as u32,
                ack,
                payload: payload(kv),
                want,
            }
        }
        "cancel" => Op::Cancel {
            call: int(kv, "call") as u32,
            want,
        },
        "reply" => {
            let (call, status) = (int(kv, "call") as u32, int(kv, "status") as u32);
            Op::Reply {
                call,
                status,
                payload: payload(kv),
                want,
            }
        }
        "ping" => Op::Ping { want },
        "close" => Op::Close {
            reason: int(kv, "reason") as u32,
            want,
        },
        "item" => Op::Item {
            call: int(kv, "call") as u32,
            payload: payload(kv),
            want,
        },
        "end" => Op::End {
            call: int(kv, "call") as u32,
            want,
        },
        "ritem" => Op::RItem {
            call: int(kv, "call") as u32,
            payload: payload(kv),
            want,
        },
        _ => {
            let side = match kv.need("side").as_str() {
                "caller" => Side::Caller,
                "callee" => Side::Callee,
                s => {
                    kv.fail(format!("side is caller or callee: {s}"));
                    Side::Caller
                }
            };
            Op::Consume {
                side,
                call: int(kv, "call") as u32,
                n: int(kv, "n") as u32,
                want,
            }
        }
    };
    own.done()?;
    Ok(Some(op))
}
