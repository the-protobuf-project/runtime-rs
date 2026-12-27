//! The command line of the host: `starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]`.
//!
//! The same arguments, the same lines and the same exit codes as the Go host and the C host:
//! 0 when every phase passed, 1 when one failed, 2 for a wrong command line, 4 when the local
//! port is taken.

use std::io::Write;
use std::time::Duration;

use link::program::connect;
use link::udp::{Options, Udp, UdpError};
use tokio::time::timeout;

use super::host;

/// A phase failed, or the link could not be made.
pub const EXIT_FAILED: i32 = 1;
/// The command line is wrong.
pub const EXIT_USAGE: i32 = 2;
/// The local port is taken.
pub const EXIT_PORT: i32 = 4;
/// The unit of the devices of the starter.
const UNIT: usize = 244;
/// The whole run.
const LIMIT: Duration = Duration::from_secs(60);
const LOOPBACK: &str = "127.0.0.1";

/// A port number, 1 to 65535.
fn port(s: &str) -> Option<u16> {
    s.parse().ok().filter(|p| *p >= 1)
}

/// The program: the exit code, with the transcript on `out` and the usage on `errw`.
pub async fn run(args: &[String], out: &mut dyn Write, errw: &mut dyn Write) -> i32 {
    let ports = match args {
        [l, r] | [l, r, _] => port(l).zip(port(r)),
        _ => None,
    };
    let Some((local, remote)) = ports else {
        let _ = writeln!(
            errw,
            "usage: starter_host LOCAL_PORT REMOTE_PORT [REMOTE_HOST]"
        );
        return EXIT_USAGE;
    };
    let peer = args.get(2).map_or(LOOPBACK, String::as_str);
    let bind = match peer {
        LOOPBACK | "localhost" | "::1" => format!("{LOOPBACK}:{local}"),
        _ => format!("0.0.0.0:{local}"),
    };
    let address = if peer.contains(':') {
        format!("[{peer}]:{remote}")
    } else {
        format!("{peer}:{remote}")
    };
    let _ = writeln!(out, "host: {}", host::banner(&bind, &address));
    let opts = Options {
        local: Some(bind.clone()),
        mtu: UNIT,
        ..Options::default()
    };
    let udp = match Udp::connect(&address, &opts).await {
        Ok(u) => u,
        Err(e) => {
            let _ = writeln!(out, "host: cannot open the socket on {bind}: {e}");
            let taken =
                matches!(&e, UdpError::Io(io) if io.kind() == std::io::ErrorKind::AddrInUse);
            return if taken { EXIT_PORT } else { EXIT_FAILED };
        }
    };
    let link = match connect(udp, host::config()) {
        Ok(l) => l,
        Err(e) => {
            let _ = writeln!(out, "host: cannot start the link: {e}");
            return EXIT_FAILED;
        }
    };
    let result = match timeout(LIMIT, host::run(&link, out)).await {
        Ok(r) => r,
        Err(_) => Err(format!("the run took longer than {} s", LIMIT.as_secs())),
    };
    let closed = link.close().await;
    if let (Ok(()), Err(e)) = (&result, closed) {
        let _ = writeln!(out, "host: closing the link: {e}");
    }
    match result {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(out, "host: {e}");
            EXIT_FAILED
        }
    }
}
