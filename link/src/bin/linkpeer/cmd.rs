//! The commands of the linkpeer 1 protocol, parsed (docs/interop.md sections 2, 6.2 and 8.2).

use crate::peer::Init;
use crate::words::{num, split, unhex};

const U32: u64 = u32::MAX as u64;
const T: u64 = i64::MAX as u64;

/// One command. The T word is parsed and kept out of the way: the lockstep profile passes
/// it to the core, the real-time profile ignores it.
#[derive(Clone, Debug)]
pub enum Cmd {
    Init(Init),
    Up(u64),
    Down(u64),
    Close(u64),
    Restart(u64),
    Tick(u64),
    Poll(u64),
    Deadline,
    Counters,
    Quit,
    SetMtu(u64, usize),
    Rx(u64, Vec<u8>),
    Publish {
        t: u64,
        ch: usize,
        id: u32,
        ack: bool,
        tag: u64,
        data: Vec<u8>,
    },
    Call {
        t: u64,
        ch: usize,
        id: u32,
        dl: u32,
        tag: u64,
        data: Vec<u8>,
    },
    Cancel(u64, u64),
    Reply {
        t: u64,
        call: u32,
        status: u32,
        data: Vec<u8>,
    },
    Ping(u64, u64),
    Item {
        t: u64,
        tag: u64,
        data: Vec<u8>,
    },
    End(u64, u64),
    RItem {
        t: u64,
        call: u32,
        data: Vec<u8>,
    },
    Consume {
        t: u64,
        callee: bool,
        r: u64,
        n: u32,
    },
}

fn init(w: &[&str]) -> Result<Cmd, String> {
    if w.len() != 11 && w.len() != 12 {
        return Err("init takes 10 or 11 words".into());
    }
    let role = match w[1] {
        "A" => 0,
        "B" => 1,
        r => return Err(format!("bad role '{r}'")),
    };
    let n = |i: usize| num(w[i], U32);
    let flags = n(3)?;
    if flags & 1 == 0 || flags > 15 {
        return Err("bad flags".into());
    }
    Ok(Cmd::Init(Init {
        role,
        unit: n(2)? as usize,
        flags,
        channels: n(4)? as usize,
        max_message: n(5)? as usize,
        rx_slots: n(6)? as usize,
        tx_slots: n(7)? as usize,
        max_calls: n(8)? as usize,
        ids: n(9)? as usize,
        seed: num(w[10], u64::MAX)?,
        window: if w.len() == 12 { n(11)? as usize } else { 0 },
    }))
}

/// Parses a line; an `Err` is the reason of the `err` answer.
pub fn parse(line: &str) -> Result<Cmd, String> {
    let w = split(line)?;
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
        "init" => return init(&w),
        "deadline" => {
            want(1)?;
            Cmd::Deadline
        }
        "counters" => {
            want(1)?;
            Cmd::Counters
        }
        "quit" => {
            want(1)?;
            Cmd::Quit
        }
        "up" => {
            want(2)?;
            Cmd::Up(t()?)
        }
        "down" => {
            want(2)?;
            Cmd::Down(t()?)
        }
        "close" => {
            want(2)?;
            Cmd::Close(t()?)
        }
        "restart" => {
            want(2)?;
            Cmd::Restart(t()?)
        }
        "tick" => {
            want(2)?;
            Cmd::Tick(t()?)
        }
        "poll" => {
            want(2)?;
            Cmd::Poll(t()?)
        }
        "set_mtu" => {
            want(3)?;
            Cmd::SetMtu(t()?, u(2)? as usize)
        }
        "rx" => {
            want(3)?;
            Cmd::Rx(t()?, unhex(w[2])?)
        }
        _ => return crate::cmd_msg::parse(&w),
    })
}
