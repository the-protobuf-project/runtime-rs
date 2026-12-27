//! The real-time profile: one loop over the core, a UDP socket on 127.0.0.1 and a clock
//! (interop.md section 6). A thread reads stdin and passes the lines on; the loop alone
//! calls the core and prints the lines of its callbacks as they happen.

use std::collections::{BTreeMap, VecDeque};
use std::io::{BufRead, Write};
use std::net::{SocketAddr, UdpSocket};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use link::core::Core;

use crate::cmd::{Cmd, parse};
use crate::exec::{call, counters_line, poll};
use crate::peer::{Init, Peer, build};

/// The link, its socket and the commands that wait for it.
pub(crate) struct Rt {
    pub(crate) core: Core<Peer>,
    pub(crate) sock: UdpSocket,
    pub(crate) to: SocketAddr,
    pub(crate) unit: usize,
    pub(crate) start: Instant,
    pub(crate) queues: BTreeMap<usize, VecDeque<Cmd>>,
    pub(crate) pings: VecDeque<Cmd>,
    pub(crate) closed: bool,
    pub(crate) held: Option<Vec<u8>>,
    pub(crate) buf: Vec<u8>,
}

pub(crate) fn say(s: &str) {
    let mut o = std::io::stdout().lock();
    let _ = writeln!(o, "{s}");
    let _ = o.flush();
}

impl Rt {
    pub(crate) fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64 + 1
    }

    /// One turn of the loop: datagrams in, the timer, units out, the commands that wait.
    fn step(&mut self) {
        let mut d = vec![0u8; 65_536];
        while let Ok((n, from)) = self.sock.recv_from(&mut d) {
            if from == self.to && n <= self.unit {
                let now = self.now();
                let _ = self.core.receive(&d[..n], now);
            }
        }
        let now = self.now();
        if self.core.next_deadline().is_some_and(|t| t <= now) {
            let _ = self.core.tick(now);
        }
        self.retry();
        self.send_units();
    }

    fn send_units(&mut self) {
        loop {
            if let Some(u) = self.held.take()
                && self.sock.send_to(&u, self.to).is_err()
            {
                self.held = Some(u);
                return;
            }
            let now = self.now();
            let (a, _) = poll(&mut self.core, &mut self.buf, now);
            let Some(hex) = a.strip_prefix("unit ") else {
                return;
            };
            let n = hex.len() / 2;
            self.held = Some(self.buf[..n].to_vec());
        }
    }

    fn command(&mut self, c: Cmd) {
        let now = self.now();
        match c {
            Cmd::Publish { ch, .. } | Cmd::Call { ch, .. } => {
                self.queues.entry(ch).or_default().push_back(c);
            }
            Cmd::Ping(..) => self.pings.push_back(c),
            Cmd::Cancel(_, tag) => self.cancel(tag),
            Cmd::Reply { .. } => {
                let _ = call(&mut self.core, c);
            }
            Cmd::Close(_) => {
                let _ = self.core.close(0, now);
                self.closed = true;
                let all: Vec<Cmd> = std::mem::take(&mut self.queues)
                    .into_values()
                    .flatten()
                    .chain(self.pings.drain(..))
                    .collect();
                all.iter().for_each(Self::end_closed);
            }
            Cmd::Counters => say(&counters_line(&self.core)),
            _ => say("err not in the real-time profile"),
        }
        self.step();
    }

    fn start(i: &Init, local: u16, remote: u16) -> Result<Self, String> {
        if i.flags != 1 {
            return Err("only FLAGS 1 (boundaries) fits a UDP socket".into());
        }
        let sock = UdpSocket::bind(("127.0.0.1", local)).map_err(|e| e.to_string())?;
        sock.set_nonblocking(true).map_err(|e| e.to_string())?;
        let mut core =
            build(i, true, 0).map_err(|c| format!("the link refused the settings ({c})"))?;
        let buf = vec![0; core.wire_unit_size()];
        let start = Instant::now();
        let nonce = core.listener().next_nonce();
        let _ = core.transport_up(nonce, 1);
        Ok(Self {
            core,
            sock,
            to: SocketAddr::from(([127, 0, 0, 1], remote)),
            unit: i.unit,
            start,
            queues: BTreeMap::new(),
            pings: VecDeque::new(),
            closed: false,
            held: None,
            buf,
        })
    }
}

/// Runs the real-time profile until `quit` or the end of stdin.
pub fn run(local: u16, remote: u16) {
    let (tx, rx) = mpsc::channel::<String>();
    std::thread::spawn(move || {
        for l in std::io::stdin().lock().lines().map_while(Result::ok) {
            if tx.send(l).is_err() {
                break;
            }
        }
    });
    let mut rt: Option<Rt> = None;
    let mut ended = false;
    while !ended {
        let line = match rx.recv_timeout(Duration::from_millis(1)) {
            Ok(l) => Some(l),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                ended = true;
                None
            }
        };
        if let Some(l) = line {
            match parse(&l) {
                Err(why) => say(&format!("err {why}")),
                Ok(Cmd::Quit) => ended = true,
                Ok(Cmd::Init(_)) if rt.is_some() => say("err already initialised"),
                Ok(Cmd::Init(i)) => match Rt::start(&i, local, remote) {
                    Ok(r) => rt = Some(r),
                    Err(why) => say(&format!("err {why}")),
                },
                Ok(c) => match rt.as_mut() {
                    Some(r) => r.command(c),
                    None => say("err not initialised"),
                },
            }
        }
        if let Some(r) = rt.as_mut() {
            r.step();
        }
    }
    match rt.as_ref() {
        Some(r) => say(&counters_line(&r.core)),
        None => say("counters 0 0 0 0 0 0 0 0 0 0"),
    }
    say("bye");
}
