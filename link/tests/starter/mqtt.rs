//! The MQTT mode of the starter: the command line, and the host against the device over a broker on 127.0.0.1.
#![cfg(feature = "mqtt")]

#[allow(dead_code)] // the proxy of the tests of the transport
#[path = "../mqtt/broker.rs"]
mod broker;

use std::sync::{Arc, Mutex};

use crate::starter::cli::{EXIT_USAGE, run};
use crate::starter::mqtt_device;

fn args(a: &[&str]) -> Vec<String> {
    a.iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn a_wrong_command_line_in_the_mqtt_mode_is_exit_code_2_and_a_usage_line() {
    let cases: [&[&str]; 5] = [
        &["-mqtt"],
        &["-mqtt", "tcp://127.0.0.1:1883"],
        &["-mqtt", "tcp://127.0.0.1:1883", "-device", "a/b"],
        &[
            "-mqtt",
            "tcp://127.0.0.1:1883",
            "-device",
            "d",
            "-prefix",
            "#",
        ],
        &["-mqtt", "tcp://127.0.0.1:1883", "-device", "d", "extra"],
    ];
    for a in cases {
        let (mut out, mut errw) = (Vec::new(), Vec::new());
        let rc = run(&args(a), &mut out, &mut errw).await;
        let usage = String::from_utf8_lossy(&errw).to_string();
        assert!(
            rc == EXIT_USAGE && out.is_empty() && usage.contains("-mqtt"),
            "{a:?}: {rc} {usage}"
        );
    }
}

/// Runs the device of this folder for `seconds` and the host over one broker; the transcript of the host and its exit code.
async fn run_pair(case: &[&str], device: &str) -> (i32, String) {
    let url = format!("tcp://127.0.0.1:{}", broker::broker());
    let lines = Arc::new(Mutex::new(Vec::<u8>::new()));
    let said = lines.clone();
    let dev = args(&["-mqtt", &url, "-device", device, "-seconds", "40"]);
    let device_task =
        tokio::spawn(async move { mqtt_device::run(&dev, said, &mut std::io::sink()).await });
    for _ in 0..100 {
        if String::from_utf8_lossy(&lines.lock().unwrap()).contains("listening") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let mut host = case.iter().map(ToString::to_string).collect::<Vec<_>>();
    host.extend(args(&["-mqtt", &url, "-device", device]));
    let (mut out, mut errw) = (Vec::new(), Vec::new());
    let rc = run(&host, &mut out, &mut errw).await;
    device_task.abort();
    (rc, String::from_utf8_lossy(&out).to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_eight_phases_and_the_bounds_run_over_a_broker() {
    let (rc, out) = run_pair(&[], "starter-1").await;
    assert!(
        rc == 0 && out.contains("host: all 8 phases passed"),
        "{rc}\n{out}"
    );
    let (rc, out) = run_pair(&["-case", "bounds"], "starter-2").await;
    assert!(
        rc == 0 && out.contains("host: bounds passed"),
        "{rc}\n{out}"
    );
}
