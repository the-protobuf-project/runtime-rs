//! linkpeer: a peer of the linkpeer 1 protocol (docs/interop.md) over the Rust core.
//!
//! No arguments: the lockstep profile on stdin and stdout, where the orchestrator owns the
//! clock. `--udp LOCAL_PORT PEER_PORT`: the real-time profile, a UDP socket on 127.0.0.1
//! and a clock of its own. There is no bad link of its own: `--bad` exits with 2, and the
//! orchestrator is run with `--profile none`.

mod cmd;
mod cmd_msg;
mod exec;
mod lockstep;
mod peer;
mod rt;
mod rtq;
mod words;

use std::io::Write;

fn usage(why: &str) -> ! {
    eprintln!("linkpeer: {why}; usage: linkpeer [--udp LOCAL_PORT PEER_PORT]");
    std::process::exit(2);
}

fn port(w: &str) -> u16 {
    match w.parse::<u16>() {
        Ok(p) if p > 0 && w.bytes().all(|b| b.is_ascii_digit()) => p,
        _ => usage(&format!("bad port '{w}'")),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = match args.as_slice() {
        [] => None,
        [u, l, p] if u == "--udp" => Some((port(l), port(p))),
        [_, _, _, b, ..] if b == "--bad" => usage("--bad is not implemented: use --profile none"),
        _ => usage("unknown arguments"),
    };
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "linkpeer 1");
    let _ = o.flush();
    drop(o);
    match mode {
        None => lockstep::run(std::io::stdin().lock(), std::io::stdout().lock()),
        Some((local, remote)) => rt::run(local, remote),
    }
}
