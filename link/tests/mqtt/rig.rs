//! Two links over one broker: a device and its host, each on its own connection.

use std::sync::Arc;
use std::time::Duration;

use link::core::{Config, State};
use link::mqtt::{Host, Mqtt, Options};
use link::program::{Link, Method, connect};
use tokio::time::timeout;

/// Long enough for a test on a clean broker, short enough to end a hang.
pub const T: Duration = Duration::from_secs(10);

/// The settings of the tests: short waits to reconnect, a short time to dial.
pub fn options(port: u16) -> Options {
    Options {
        broker: format!("127.0.0.1:{port}"),
        reconnect_min: Duration::from_millis(50),
        reconnect_max: Duration::from_millis(400),
        timeout: Duration::from_secs(3),
        ..Options::default()
    }
}

/// The settings of a link whose unit is `unit` bytes, with room for many calls at once.
pub fn config(unit: usize) -> Config {
    Config {
        max_packet: unit,
        max_message: 2000.max(unit),
        names_count: 16,
        max_calls: 64,
        tx_slots: 8,
        rx_slots: 8,
        ..Config::default()
    }
}

/// The method of the tests: id 40, channel 2.
pub const fn method(id: u32, secs: u64) -> Method {
    Method {
        id,
        channel: 2,
        deadline: Duration::from_secs(secs),
    }
}

/// A device and its host, both open.
pub struct Pair {
    pub device: Arc<dyn Link>,
    pub host: Arc<dyn Link>,
    /// Kept so that the connection of the host stays up.
    #[allow(dead_code)]
    pub listener: Host,
}

/// Starts a host and a device named `id`, the device on `dev` and the host on `host`, and waits until the session is open.
pub async fn open_on(dev: &Options, host: &Options, id: &str) -> Pair {
    let mut listener = Host::listen(host).await.unwrap();
    let device = connect(Mqtt::connect(id, dev).await.unwrap(), config(dev.unit_size)).unwrap();
    let (heard, transport) = timeout(T, listener.accept())
        .await
        .expect("a device was heard")
        .unwrap();
    assert_eq!(heard, id);
    let host = connect(transport, config(host.unit_size)).unwrap();
    timeout(T, device.wait_open())
        .await
        .expect("the device opens")
        .unwrap();
    timeout(T, host.wait_open())
        .await
        .expect("the host opens")
        .unwrap();
    Pair {
        device,
        host,
        listener,
    }
}

/// As `open_on`, with the same options at both ends.
pub async fn open(opts: &Options, id: &str) -> Pair {
    open_on(opts, opts, id).await
}

/// Waits until `link` is open, for at most `secs` seconds.
pub async fn reopened(link: &Arc<dyn Link>, secs: u64) -> bool {
    crate::broker::until(secs, || link.state() == State::Open).await
}
