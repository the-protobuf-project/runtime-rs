//! Sends an image to one device over UDP and shows how it goes: the same flags, lines and exit codes as
//! `updates_host` in C and in Go.
//!
//! ```sh
//! cargo run -p tpp-updates --example updates_host -- --port 4001 --device 192.0.2.7:4000 --image app.bin --manifest app.manifest
//! ```
//!
//! The exit code is 0 for confirmed, 18 + the number of any other outcome, 24 after `--timeout-s`, 4 for a
//! port in use, 2 for wrong arguments and 1 for the rest.
#![forbid(unsafe_code)]

use std::io::ErrorKind;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::core::Config;
use link::udp::{Options, Udp, UdpError};
use updates::{Attempt, Outcome, Release, RunOptions, Signed, Trial};

const USAGE: &str = "usage: updates_host --port PORT --device HOST:PORT|PORT --image FILE --manifest FILE
                    [--attempt 7] [--in-trial confirm|revert|wait] [--no-apply] [--chunk 0] [--timeout-s 600]";
/// The unit of the devices of the examples.
const UNIT: usize = 244;

/// The command line.
struct Args {
    port: u16,
    device: String,
    image: String,
    manifest: String,
    attempt: u32,
    timeout: Duration,
    run: RunOptions,
}

fn parse(argv: impl Iterator<Item = String>) -> Option<Args> {
    let mut a = Args {
        port: 0,
        device: String::new(),
        image: String::new(),
        manifest: String::new(),
        attempt: 7,
        timeout: Duration::from_secs(600),
        run: RunOptions::default(),
    };
    let mut argv = argv;
    while let Some(flag) = argv.next() {
        if flag == "--no-apply" {
            a.run.no_apply = true;
            continue;
        }
        let v = argv.next()?;
        match flag.as_str() {
            "--port" => a.port = v.parse().ok()?,
            "--device" if v.contains(':') => a.device = v,
            "--device" => a.device = format!("127.0.0.1:{v}"),
            "--image" => a.image = v,
            "--manifest" => a.manifest = v,
            "--attempt" => a.attempt = v.parse().ok()?,
            "--chunk" => a.run.chunk = v.parse().ok()?,
            "--timeout-s" => a.timeout = Duration::from_secs(v.parse().ok()?),
            "--in-trial" => {
                a.run.trial = match v.as_str() {
                    "confirm" => Trial::Confirm,
                    "revert" => Trial::Revert,
                    "wait" => Trial::Leave,
                    _ => return None,
                }
            }
            _ => return None,
        }
    }
    a.run.connect = a.timeout;
    let missing = a.device.is_empty() || a.image.is_empty() || a.manifest.is_empty();
    (a.port != 0 && a.attempt != 0 && !missing).then_some(a)
}

fn release(a: &Args) -> Result<Release, updates::Error> {
    let signed = Signed::from_bytes(&std::fs::read(&a.manifest)?)?;
    Release::open(signed, &a.image)
}

/// Says a line for each change of the state, and keeps the record.
fn record(kept: &Mutex<Attempt>, a: &Attempt) {
    let mut last = kept.lock().expect("no holder panics");
    if last.state != a.state || a.outcome.is_some() {
        println!(
            "host: record attempt {} state {} ({}) offset {} of {} segments {} sent {} resent {} calls {} errors {}",
            a.id,
            a.state.0,
            a.state,
            a.offset,
            a.size,
            a.segments,
            a.bytes_sent,
            a.resent,
            a.calls,
            a.error_count
        );
    }
    *last = a.clone();
}

#[tokio::main]
async fn main() -> ExitCode {
    let Some(a) = parse(std::env::args().skip(1)) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let release = match release(&a) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("host: {e}");
            return ExitCode::from(2);
        }
    };
    let here = if a.device.starts_with("127.0.0.1:") {
        "127.0.0.1"
    } else {
        "0.0.0.0"
    };
    let local = format!("{here}:{}", a.port);
    println!(
        "host: updates_host (Rust, runtime-rs), UDP {local} to {}",
        a.device
    );
    let opts = Options {
        local: Some(local),
        mtu: UNIT,
        ..Options::default()
    };
    let udp = match Udp::connect(&a.device, &opts).await {
        Ok(u) => u,
        Err(e) => {
            println!("host: cannot open the link: {e}");
            let used = matches!(&e, UdpError::Io(e) if e.kind() == ErrorKind::AddrInUse);
            return ExitCode::from(if used { 4 } else { 1 });
        }
    };
    let base = Config {
        max_packet: UNIT,
        ..Config::default()
    };
    let kept = Arc::new(Mutex::new(Attempt::default()));
    let recorder = kept.clone();
    let host = match updates::connect(udp, base) {
        Ok(h) => h.with_recorder(move |a| record(&recorder, a)),
        Err(e) => {
            println!("host: cannot open the link: {e}");
            return ExitCode::from(1);
        }
    };
    let end = tokio::time::timeout(a.timeout, host.run(&release, a.attempt, &a.run)).await;
    let r = kept.lock().expect("no holder panics").clone();
    let outcome = r.outcome.map_or("none".into(), |o| o.to_string());
    println!(
        "host: outcome {} ({outcome}) reason {} ({}) segments {} sent {} resent {} calls {} errors {}",
        r.outcome.map_or(0, Outcome::code),
        r.outcome_reason.0,
        r.outcome_reason,
        r.segments,
        r.bytes_sent,
        r.resent,
        r.calls,
        r.error_count
    );
    let _ = host.close().await;
    match end {
        Err(_) => ExitCode::from(24),
        Ok(Err(e)) => {
            println!("host: {e}");
            ExitCode::from(1)
        }
        Ok(Ok(_)) if r.outcome == Some(Outcome::Confirmed) => ExitCode::SUCCESS,
        Ok(Ok(_)) => ExitCode::from(18 + r.outcome.map_or(0, Outcome::code)),
    }
}
