//! The host of the starter over a broker: `starter_host [-case bounds] -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link]`.
//!
//! The same eight phases, the same lines and the same exit codes as the host of the Go starter in this mode: the host
//! serves the one device that the command line names and runs the case over its link.

use std::io::Write;
use std::time::Duration;

use link::mqtt::{Host, Options, valid_device_id, valid_prefix};
use link::program::connect;
use tokio::time::timeout;

use super::cli::{Case, EXIT_FAILED, EXIT_USAGE};
use super::host;

const USAGE: &str =
    "usage: starter_host [-case bounds] -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link]";
const LIMIT: Duration = Duration::from_secs(60);

/// What the command line of the MQTT mode names.
pub struct Target<'a> {
    pub broker: &'a str,
    pub prefix: &'a str,
    pub device: &'a str,
}

/// Whether `args` ask for the MQTT mode: they have `-mqtt`.
pub fn wanted(args: &[String]) -> bool {
    let name = |a: &String| {
        a.strip_prefix("--")
            .or_else(|| a.strip_prefix('-'))
            .map(|s| s.split('=').next() == Some("mqtt"))
    };
    args.iter().any(|a| name(a) == Some(true))
}

/// The broker, the prefix and the device of `args` (`-name V` or `-name=V`, with one or two dashes), or `None`
/// for a wrong command line: another argument, a flag with no value, a bad device_id or prefix.
pub fn target<'a>(args: &'a [String], allowed: &[&str]) -> Option<Target<'a>> {
    let (mut broker, mut prefix, mut device) = ("", link::mqtt::DEFAULT_PREFIX, "");
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let flag = a.strip_prefix("--").or_else(|| a.strip_prefix('-'))?;
        let (name, value) = match flag.split_once('=') {
            Some((n, v)) => (n, v),
            None => (flag, it.next()?.as_str()),
        };
        match name {
            "mqtt" => broker = value,
            "device" => device = value,
            "prefix" => prefix = value,
            n if allowed.contains(&n) => {}
            _ => return None,
        }
    }
    let ok = !broker.is_empty() && valid_device_id(device) && valid_prefix(prefix);
    ok.then_some(Target {
        broker,
        prefix,
        device,
    })
}

/// The program in this mode: the exit code, with the transcript on `out` and the usage on `errw`.
pub async fn run(args: &[String], case: Case, out: &mut dyn Write, errw: &mut dyn Write) -> i32 {
    let Some(t) = target(args, &[]) else {
        let _ = writeln!(errw, "{USAGE}");
        return EXIT_USAGE;
    };
    let _ = writeln!(
        out,
        "host: starter_host (Rust, runtime-rs), MQTT {}, prefix {}, device {}",
        t.broker, t.prefix, t.device
    );
    let opts = Options {
        broker: t.broker.to_string(),
        prefix: t.prefix.to_string(),
        devices: vec![t.device.to_string()],
        ..Options::default()
    };
    let started = match Host::listen(&opts).await {
        Ok(h) => h.open(t.device).map(|p| (h, p)),
        Err(e) => Err(e),
    };
    let (mut hub, port) = match started {
        Ok(v) => v,
        Err(e) => {
            let _ = writeln!(out, "host: cannot start: {e}");
            return EXIT_USAGE;
        }
    };
    let code = match connect(port, host::config()) {
        Ok(link) => {
            let run = async {
                match case {
                    Case::Phases => host::run(&link, out).await,
                    Case::Bounds => host::bounds(&link, out).await,
                }
            };
            let result = match timeout(LIMIT, run).await {
                Ok(r) => r,
                Err(_) => Err(format!("the run took longer than {} s", LIMIT.as_secs())),
            };
            let closed = link.close().await;
            match (result, closed) {
                (Ok(()), Ok(())) => 0,
                (Ok(()), Err(e)) => {
                    let _ = writeln!(out, "host: closing the link: {e}");
                    0
                }
                (Err(e), _) => {
                    let _ = writeln!(out, "host: {e}");
                    EXIT_FAILED
                }
            }
        }
        Err(e) => {
            let _ = writeln!(out, "host: cannot start the link: {e}");
            EXIT_FAILED
        }
    };
    hub.close().await;
    code
}
