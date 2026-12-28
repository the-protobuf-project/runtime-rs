//! The cross-language case `bounds` (starter README): the host's twelve steps against the Rust
//! device over the memory transport and, through the command line, over UDP on 127.0.0.1. About
//! eight seconds each.

use std::net::UdpSocket;
use std::time::Duration;

use link::memory::{Wire, WireOptions};
use link::program::connect;
use link::udp::{Options, Udp};
use tokio::time::timeout;

use crate::rig::{has, rig};
use crate::starter::cli::{self, Case};
use crate::starter::device;
use crate::starter::host;

/// The lines the case must print: twelve steps and the end.
fn expect_transcript(text: &str) {
    for step in 1..=host::BOUNDS_STEPS {
        let want = format!("host: bounds {step}: ok");
        let got: Vec<String> = text.lines().map(String::from).collect();
        assert_eq!(has(&got, &want), 1, "no line {want:?}:\n{text}");
    }
    assert_eq!(
        text.lines().filter(|l| *l == "host: bounds passed").count(),
        1,
        "{text}"
    );
    assert!(!text.contains("FAILED"), "{text}");
}

/// What the device said in the case: the three intervals, four refusals of the first call and
/// three of the second (the README's numbers).
fn expect_device(said: &[String]) {
    let intervals: Vec<&String> = said.iter().filter(|l| l.starts_with("interval ")).collect();
    assert_eq!(
        intervals,
        ["interval 1000 ms", "interval 60000 ms", "interval 100 ms"],
        "{said:?}"
    );
    assert_eq!(has(said, "refused ConfigureReporting"), 4, "{said:?}");
    assert_eq!(has(said, "refused ReplayReadings"), 3, "{said:?}");
}

#[tokio::test]
async fn the_case_passes_against_the_rust_device_over_memory() {
    let r = rig();
    let mut out = Vec::new();
    let result = timeout(Duration::from_secs(60), host::bounds(&r.host, &mut out)).await;
    let text = String::from_utf8(out).unwrap();
    assert_eq!(result.unwrap(), Ok(()), "{text}");
    expect_transcript(&text);
    expect_device(&r.device_lines());
}

#[tokio::test]
async fn a_host_with_no_device_fails_before_step_1_and_says_so() {
    // With no device at all the session never opens: the case fails before step 1 and says so.
    let wire = Wire::new(WireOptions::default());
    let host_link = connect(wire.a(), host::config()).unwrap();
    let mut out = Vec::new();
    let result = host::bounds(&host_link, &mut out).await;
    let text = String::from_utf8(out).unwrap();
    assert!(result.is_err(), "{text}");
    assert!(
        text.contains("host: FAILED before bounds step 1: "),
        "{text}"
    );
    assert!(!text.contains("bounds passed"), "{text}");
}

/// Two UDP ports on 127.0.0.1 that are free now.
fn two_ports() -> Option<(u16, u16)> {
    let a = UdpSocket::bind("127.0.0.1:0").ok()?;
    let b = UdpSocket::bind("127.0.0.1:0").ok()?;
    Some((a.local_addr().ok()?.port(), b.local_addr().ok()?.port()))
}

#[tokio::test]
async fn the_command_line_runs_the_case_over_udp_with_the_switch() {
    let Some((hp, dp)) = two_ports() else {
        eprintln!("no loopback: not run");
        return;
    };
    let opts = Options {
        local: Some(format!("127.0.0.1:{dp}")),
        mtu: 244,
        ..Options::default()
    };
    let udp = Udp::connect(&format!("127.0.0.1:{hp}"), &opts)
        .await
        .unwrap();
    let dl = connect(udp, device::config()).unwrap();
    let said = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink = said.clone();
    let dev = device::Device::new(&dl, move |l| sink.lock().unwrap().push(l));
    let _running = dev.start().unwrap();
    let args: Vec<String> = ["-case", "bounds", &hp.to_string(), &dp.to_string()]
        .map(String::from)
        .into();
    let (mut out, mut errw) = (Vec::new(), Vec::new());
    let rc = cli::run(&args, &mut out, &mut errw).await;
    let text = String::from_utf8(out).unwrap();
    assert_eq!(rc, 0, "{text}");
    expect_transcript(&text);
    expect_device(&said.lock().unwrap());
    assert_eq!(cli::split_case(&args).map(|(_, c)| c), Some(Case::Bounds));
}
