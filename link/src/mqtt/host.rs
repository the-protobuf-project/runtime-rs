//! The host end of spec 4.7: one connection to the broker, one subscription (the wildcard, or one for each listed
//! device) and one transport for each device.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use tokio::sync::mpsc;

use super::hub::Hub;
use super::port::Mqtt;
use super::topic::{Direction, valid_device_id};
use super::{MqttError, Options, Stats};

/// How many new links wait for [`Host::accept`]; a device that would be a further one is ignored until one is taken
/// (it sends HELLOs again).
const BACKLOG: usize = 16;

/// A host: a device is heard when a unit comes from it; the binding then makes its transport, at most
/// [`Options::max_links`] of them, and [`Host::accept`] gives it out. [`Host::open`] makes the transport of a device the
/// application names.
#[must_use = "dropping a host closes its connection"]
pub struct Host {
    hub: Arc<Hub>,
    accept: mpsc::Receiver<(String, Mqtt)>,
}

impl Host {
    /// Starts the connection of a host and returns at once, as `Mqtt::connect` does. `opts.devices` is the list of
    /// devices it serves, or empty for the wildcard.
    pub async fn listen(opts: &Options) -> Result<Self, MqttError> {
        opts.validate()?;
        let (tx, accept) = mpsc::channel(BACKLOG);
        let hub = Hub::new(opts.clone(), None, Some(tx))?;
        hub.start();
        Ok(Self { hub, accept })
    }

    /// The transport of the next device that was heard, and its device_id; `None` after `close`.
    pub async fn accept(&mut self) -> Option<(String, Mqtt)> {
        self.accept.recv().await
    }

    /// The transport of a device that the application names. A device that has one, or that is not in
    /// `Options::devices` when that list was given, is `InvalidArgument`.
    pub fn open(&self, device_id: &str) -> Result<Mqtt, MqttError> {
        let listed =
            self.hub.o.devices.is_empty() || self.hub.o.devices.iter().any(|d| d == device_id);
        let mut st = self.hub.lock();
        if !valid_device_id(device_id) || !listed || st.ports.contains_key(device_id) {
            return Err(MqttError::InvalidArgument(format!(
                "device {device_id:?} is not served by this host, or has a link"
            )));
        }
        self.hub
            .new_port(&mut st, device_id, Direction::ToDevice, false, false)
    }

    /// The number of devices that have a link now.
    pub fn links(&self) -> usize {
        self.hub.lock().ports.len()
    }

    /// The counters of the host connection.
    pub fn stats(&self) -> &Stats {
        &self.hub.o.stats
    }

    /// How many links the host started from received topics and that are not closed yet.
    pub fn started(&self) -> usize {
        self.hub.started.load(Relaxed)
    }

    /// Ends the connection with a DISCONNECT and the transports of every link, and drops the links that wait for `accept`.
    pub async fn close(&mut self) {
        self.hub.close().await;
        self.accept.close();
        while self.accept.try_recv().is_ok() {}
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.hub.stop.send_replace(true);
    }
}
