//! The device of the starter over MQTT 5: `starter_device -mqtt tcp://HOST:PORT -device ID [-prefix tpp/link] [-seconds N]`.
//!
//! It serves the starter Thermometer and publishes a reading every interval, over a broker, for a host that is the Go
//! host or the Rust host of this folder (`starter_host -mqtt ...`). See examples/README.md.
#![forbid(unsafe_code)]

#[allow(dead_code)] // the messages that the example does not send
#[path = "starter/acme.rs"]
mod acme;
#[allow(dead_code)]
#[path = "starter/mod.rs"]
mod starter;

use std::sync::{Arc, Mutex};

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let out = Arc::new(Mutex::new(std::io::stdout()));
    let code = starter::mqtt_device::run(&args, out, &mut std::io::stderr()).await;
    std::process::exit(code);
}
