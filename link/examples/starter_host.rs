//! The host of the starter over UDP: `starter_host [-case bounds] LOCAL_PORT REMOTE_PORT [REMOTE_HOST]`.
//!
//! It runs eight phases (with `-case bounds`, the twelve steps of the case of the starter README
//! at and around the limits of the contract) against a device that serves the starter Thermometer (the C device of
//! runtime-cpp, the Go device, or the Rust device of the test `starter`) and says what it saw,
//! one line each, beginning with `host: `. See examples/README.md.
#![forbid(unsafe_code)]

#[allow(dead_code)] // the messages that the example does not send
#[path = "starter/acme.rs"]
mod acme;
#[allow(dead_code)]
#[path = "starter/mod.rs"]
mod starter;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = starter::cli::run(&args, &mut std::io::stdout(), &mut std::io::stderr()).await;
    std::process::exit(code);
}
