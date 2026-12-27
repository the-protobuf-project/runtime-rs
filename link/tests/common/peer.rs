//! A peer process of the linkpeer 1 protocol: lines written to it, lines read back.
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

pub const PEER: &str = env!("CARGO_BIN_EXE_linkpeer");

/// A peer process: lines written to it, lines read back.
pub struct Proc {
    pub child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
}

pub fn peer(args: &[&str]) -> Proc {
    peer_at(PEER, args)
}

/// A peer process of another program, for example the Go peer.
pub fn peer_at(path: &str, args: &[&str]) -> Proc {
    let mut child = Command::new(path)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the peer binary");
    let out = child.stdout.take().unwrap();
    let (tx, lines) = channel();
    std::thread::spawn(move || {
        for l in BufReader::new(out).lines().map_while(Result::ok) {
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    let stdin = child.stdin.take().unwrap();
    let mut p = Proc {
        child,
        stdin,
        lines,
    };
    assert_eq!(p.line(), "linkpeer 1", "the banner comes first");
    p
}

impl Proc {
    pub fn line(&mut self) -> String {
        self.lines
            .recv_timeout(Duration::from_secs(10))
            .expect("a line")
    }

    pub fn send(&mut self, l: &str) {
        writeln!(self.stdin, "{l}").unwrap();
    }

    /// Sends a lockstep command and reads its answer: every line up to and including `ok`.
    pub fn ask(&mut self, l: &str) -> Vec<String> {
        self.send(l);
        let mut v = Vec::new();
        loop {
            let s = self.line();
            let end = s == "ok" || s.starts_with("err ");
            v.push(s);
            if end {
                return v;
            }
        }
    }

    /// Reads lines until one satisfies `f`, within the time given.
    pub fn wait(&mut self, within: Duration, f: impl Fn(&str) -> bool) -> String {
        let end = Instant::now() + within;
        while let Some(left) = end.checked_duration_since(Instant::now()) {
            if let Ok(s) = self.lines.recv_timeout(left)
                && f(&s)
            {
                return s;
            }
        }
        panic!("no such line in time");
    }
}
