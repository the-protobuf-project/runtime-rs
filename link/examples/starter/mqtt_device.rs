//! The device of the starter over a broker: `starter_device -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link] [-seconds N]`.
//!
//! The device of [`super::device`] on the link of an [`Mqtt`](link::mqtt::Mqtt) transport, with the lines of the Go device
//! (each begins with `device: `). It runs for `-seconds` (until it is stopped when that is 0 or absent).

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use link::mqtt::{Event, Mqtt, Options};
use link::program::connect;
use tokio::time::sleep;

use super::cli::{EXIT_FAILED, EXIT_USAGE};
use super::device::{self, Device};
use super::host;
use super::mqtt_host::target;

const USAGE: &str =
    "usage: starter_device -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link] [-seconds N]";

/// The seconds that the command line asks for: `Some(0)` when it says none, `None` when it is not a number.
fn seconds(args: &[String]) -> Option<u64> {
    let at = args
        .iter()
        .position(|a| a.trim_start_matches('-') == "seconds");
    let joined = args
        .iter()
        .find_map(|a| a.trim_start_matches('-').strip_prefix("seconds="));
    joined
        .or_else(|| at.and_then(|i| args.get(i + 1).map(String::as_str)))
        .map_or(Some(0), |s| s.parse().ok())
}

/// The program: the exit code, with the lines on `out` and the usage on `errw`.
pub async fn run(
    args: &[String],
    out: Arc<Mutex<dyn Write + Send>>,
    errw: &mut (dyn Write + Send),
) -> i32 {
    let (Some(t), Some(secs)) = (target(args, &["seconds"]), seconds(args)) else {
        let _ = writeln!(errw, "{USAGE}");
        return EXIT_USAGE;
    };
    let say = {
        let out = out.clone();
        move |line: String| {
            let _ = writeln!(out.lock().unwrap(), "device: {line}");
        }
    };
    say(format!(
        "starter_device (Rust, runtime-rs), MQTT {}, prefix {}, device {}",
        t.broker, t.prefix, t.device
    ));
    say(host::table_line());
    let first = Arc::new(std::sync::Once::new());
    let hook = {
        let (say, first) = (say.clone(), first.clone());
        Arc::new(move |e: &Event| match e {
            Event::Up if !first.is_completed() => {
                first.call_once(|| {});
                say("listening".into());
            }
            Event::Up => say("connected to the broker again".into()),
            Event::Down { code, .. } => {
                say(format!(
                    "the connection to the broker ended (reason code 0x{:02X})",
                    code.unwrap_or(0)
                ));
            }
            Event::Refused { code, cause } => {
                say(format!(
                    "the broker refused the connection (reason code 0x{:02X}): {cause}",
                    code.unwrap_or(0)
                ));
            }
            Event::TakenOver => say("another connection took over the client identifier".into()),
            Event::PubackRejected { .. } => {}
        })
    };
    let opts = Options {
        broker: t.broker.to_string(),
        prefix: t.prefix.to_string(),
        on_event: Some(hook),
        ..Options::default()
    };
    let link = match Mqtt::connect(t.device, &opts)
        .await
        .map(|p| connect(p, device::config()))
    {
        Ok(Ok(l)) => l,
        Ok(Err(e)) => {
            say(format!("set-up failed: {e}"));
            return EXIT_FAILED;
        }
        Err(e) => {
            say(format!("set-up failed: {e}"));
            return EXIT_FAILED;
        }
    };
    let said = say.clone();
    let dev = Device::new(&link, said);
    let running = match dev.start() {
        Ok(r) => r,
        Err(e) => {
            say(format!("set-up failed: {e}"));
            return EXIT_FAILED;
        }
    };
    let waiting = link.clone();
    let opened = say.clone();
    tokio::spawn(async move {
        if waiting.wait_open().await.is_ok() {
            opened("session open".into());
        }
    });
    if secs == 0 {
        std::future::pending::<()>().await;
    }
    sleep(Duration::from_secs(secs)).await;
    drop(running);
    let _ = link.close().await;
    say("stopped".into());
    0
}
