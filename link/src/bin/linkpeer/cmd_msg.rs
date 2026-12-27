//! The commands that carry a tag, a call or an item (docs/interop.md sections 2, 6.2 and 8.2).

use crate::cmd::Cmd;
use crate::words::{num, unhex};

const U32: u64 = u32::MAX as u64;
const T: u64 = i64::MAX as u64;

/// Parses a line whose first word is one of these commands, or an unknown one.
pub fn parse(w: &[&str]) -> Result<Cmd, String> {
    let want = |n: usize| {
        if w.len() == n {
            Ok(())
        } else {
            Err(format!("'{}' takes {} words", w[0], n - 1))
        }
    };
    let (t, u) = (
        || num(w.get(1).copied().unwrap_or(""), T),
        |i: usize| num(w[i], U32),
    );
    Ok(match w[0] {
        "publish" | "call" => {
            want(7)?;
            let (t, ch, id, tag, data) = (t()?, u(2)? as usize, u(3)? as u32, u(5)?, unhex(w[6])?);
            if w[0] == "call" {
                Cmd::Call {
                    t,
                    ch,
                    id,
                    dl: u(4)? as u32,
                    tag,
                    data,
                }
            } else {
                let ack = match w[4] {
                    "ack" => true,
                    "be" => false,
                    x => return Err(format!("bad mode '{x}'")),
                };
                Cmd::Publish {
                    t,
                    ch,
                    id,
                    ack,
                    tag,
                    data,
                }
            }
        }
        "cancel" => {
            want(3)?;
            Cmd::Cancel(t()?, u(2)?)
        }
        "ping" => {
            want(3)?;
            Cmd::Ping(t()?, u(2)?)
        }
        "reply" => {
            want(5)?;
            Cmd::Reply {
                t: t()?,
                call: u(2)? as u32,
                status: u(3)? as u32,
                data: unhex(w[4])?,
            }
        }
        "item" => {
            want(4)?;
            Cmd::Item {
                t: t()?,
                tag: u(2)?,
                data: unhex(w[3])?,
            }
        }
        "end" => {
            want(3)?;
            Cmd::End(t()?, u(2)?)
        }
        "ritem" => {
            want(4)?;
            Cmd::RItem {
                t: t()?,
                call: u(2)? as u32,
                data: unhex(w[3])?,
            }
        }
        "consume" => {
            want(5)?;
            let callee = match w[2] {
                "caller" => false,
                "callee" => true,
                x => return Err(format!("bad side '{x}'")),
            };
            Cmd::Consume {
                t: t()?,
                callee,
                r: u(3)?,
                n: u(4)? as u32,
            }
        }
        x => return Err(format!("unknown command '{x}'")),
    })
}
