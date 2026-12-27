//! linkpeer: a peer of the linkpeer 1 protocol (docs/interop.md) over the Rust core.
//!
//! No arguments: the lockstep profile on stdin and stdout, where the orchestrator owns the
//! clock. `--udp LOCAL_PORT PEER_PORT`: the real-time profile, a UDP socket on 127.0.0.1
//! and a clock of its own. There is no bad link of its own: `--bad` exits with 2, and the
//! orchestrator is run with `--profile none`.
//!
//! `--key HEX64`, `--key-id N` and `--wrong-key` (lockstep only, section 10 of the protocol):
//! every link of the peer is a required side with that key. This design needs an independent
//! review before a product relies on it.

mod cmd;
mod cmd_msg;
mod exec;
mod lockstep;
mod peer;
mod protect;
mod rt;
mod rtq;
mod words;

use std::io::Write;

use words::num;

const USAGE: &str =
    "usage: linkpeer [--udp LOCAL_PORT PEER_PORT | [--key HEX64] [--key-id N] [--wrong-key]]";

fn usage(why: &str) -> ! {
    eprintln!("linkpeer: {why}; {USAGE}");
    std::process::exit(2);
}

fn port(w: &str) -> u16 {
    match w.parse::<u16>() {
        Ok(p) if p > 0 && w.bytes().all(|b| b.is_ascii_digit()) => p,
        _ => usage(&format!("bad port '{w}'")),
    }
}

/// What the command line asks for.
#[derive(Default)]
struct Args {
    udp: Option<(u16, u16)>,
    key: Option<link::core::Key>,
    key_id: u8,
    wrong_key: bool,
}

fn parse(args: &[String]) -> Args {
    let mut a = Args::default();
    let mut it = args.iter();
    let value = |name: &str, it: &mut std::slice::Iter<String>| match it.next() {
        Some(v) => v.clone(),
        None => usage(&format!("{name} needs a value")),
    };
    while let Some(w) = it.next() {
        match w.as_str() {
            "--udp" => {
                let (l, p) = (value("--udp", &mut it), value("--udp", &mut it));
                a.udp = Some((port(&l), port(&p)));
            }
            "--key" => {
                let v = value("--key", &mut it);
                a.key = Some(protect::parse_key(&v).unwrap_or_else(|e| usage(&e)));
            }
            "--key-id" => {
                let v = value("--key-id", &mut it);
                a.key_id = num(&v, 255).unwrap_or_else(|e| usage(&e)) as u8;
            }
            "--wrong-key" => a.wrong_key = true,
            "--bad" => usage("--bad is not implemented: use --profile none"),
            _ => usage(&format!("unknown argument '{w}'")),
        }
    }
    if a.wrong_key && a.key.is_none() {
        usage("--wrong-key needs --key");
    }
    if a.key.is_some() && !protect::AVAILABLE {
        usage("this build has no crypto provider (feature provider): --key is refused");
    }
    if a.udp.is_some() && (a.key.is_some() || a.wrong_key || args.iter().any(|w| w == "--key-id")) {
        usage("the real-time profile takes no protection options");
    }
    a
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut a = parse(&args);
    if let Some(mut key) = a.key.take() {
        if a.wrong_key {
            key[0] ^= 1;
        }
        protect::set(protect::Protect {
            key,
            key_id: a.key_id,
        });
    }
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "linkpeer 1");
    let _ = o.flush();
    drop(o);
    match a.udp {
        None => lockstep::run(std::io::stdin().lock(), std::io::stdout().lock()),
        Some((local, remote)) => rt::run(local, remote),
    }
}
