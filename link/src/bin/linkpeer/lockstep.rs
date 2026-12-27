//! The lockstep profile: the core alone, with the time of each command (interop.md 1 to 5, 8).

use std::io::{BufRead, Write};

use link::core::Core;

use crate::cmd::{Cmd, parse};
use crate::exec::{call, counters_line, poll, rc};
use crate::peer::{Init, Peer, build};
use crate::protect;

/// What a lockstep peer holds: the core, and the init it was built from.
struct State {
    core: Option<Core<Peer>>,
    init: Option<Init>,
    buf: Vec<u8>,
}

impl State {
    /// Runs one command; the answer line (poll, deadline, counters) and the result code.
    fn run(&mut self, c: Cmd) -> (Option<String>, i32) {
        if let Cmd::Init(i) = c {
            return match build(&i, false, 0) {
                Ok(mut core) => match protect::enable(&mut core) {
                    Ok(()) => {
                        self.buf = vec![0; core.wire_unit_size()];
                        (self.core, self.init) = (Some(core), Some(i));
                        (None, 0)
                    }
                    // A link that cannot be protected leaves no link at all (10.3).
                    Err(code) => {
                        (self.core, self.init) = (None, None);
                        (None, code)
                    }
                },
                Err(code) => (None, code),
            };
        }
        let (Some(core), Some(init)) = (self.core.as_mut(), self.init.as_ref()) else {
            return (None, 0);
        };
        match c {
            Cmd::Up(t) => {
                let nonce = core.listener().next_nonce();
                (None, rc(core.transport_up(nonce, t)))
            }
            Cmd::Down(t) => (None, rc(core.transport_down(t))),
            Cmd::Close(t) => (None, rc(core.close(0, t))),
            Cmd::Poll(t) => {
                let (line, code) = poll(core, &mut self.buf, t);
                (Some(line), code)
            }
            Cmd::Deadline => {
                let d = core.next_deadline();
                (
                    Some(d.map_or("none".into(), |d| format!("deadline {d}"))),
                    0,
                )
            }
            Cmd::Counters => (Some(counters_line(core)), 0),
            Cmd::Quit => (None, 0),
            Cmd::Restart(t) => {
                // A reboot: down (its results and LOST are reported), a new link, up.
                let _ = core.transport_down(t);
                let mut lines = std::mem::take(&mut core.listener().lines);
                let k = core.listener().k;
                match build(init, false, k) {
                    Ok(mut n) => {
                        if let Err(code) = protect::enable(&mut n) {
                            (self.core, self.init) = (None, None);
                            return (None, code);
                        }
                        let nonce = n.listener().next_nonce();
                        let r = n.transport_up(nonce, t);
                        lines.append(&mut n.listener().lines);
                        n.listener().lines = lines;
                        self.core = Some(n);
                        (None, rc(r))
                    }
                    Err(code) => (None, code),
                }
            }
            other => (None, call(core, other)),
        }
    }
}

/// Answers one line per line read until `quit` or the end of the input.
pub fn run(input: impl BufRead, mut out: impl Write) {
    let mut st = State {
        core: None,
        init: None,
        buf: Vec::new(),
    };
    for line in input.lines() {
        let Ok(line) = line else { break };
        let cmd = match parse(&line) {
            Ok(c) => c,
            Err(why) => {
                let _ = writeln!(out, "err {why}");
                let _ = out.flush();
                continue;
            }
        };
        let quit = matches!(cmd, Cmd::Quit);
        if st.core.is_none() && !matches!(cmd, Cmd::Init(_) | Cmd::Quit) {
            let _ = writeln!(out, "err not initialised");
            let _ = out.flush();
            continue;
        }
        let (answer, code) = st.run(cmd);
        if let Some(core) = st.core.as_mut() {
            for l in std::mem::take(&mut core.listener().lines) {
                let _ = writeln!(out, "{l}");
            }
        }
        if let Some(a) = answer {
            let _ = writeln!(out, "{a}");
        }
        let _ = writeln!(out, "rc {code}\nok");
        let _ = out.flush();
        if quit {
            break;
        }
    }
}
