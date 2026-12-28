//! The transport of one device: the events of the connection and the units of that device's topic, in order, for one link.

use std::collections::VecDeque;
use std::sync::Arc;

use async_trait::async_trait;
use rumqttc::v5::mqttbytes::v5::Publish;
use tokio::sync::mpsc;

use super::conn::Conn;
use super::hub::Hub;
use super::{MqttError, Stats, facts};
use crate::transport::{Event, Facts, Transport, TransportError};

/// What the hub gives a port, in order.
pub(crate) enum Msg {
    /// A connection reached transport up.
    Up(Arc<Conn>),
    /// One received PUBLISH of a connection; it is acknowledged when the link takes it.
    Unit(Arc<Conn>, Publish),
    /// The connection with this number ended, for this cause.
    Down(u64, Option<String>),
}

/// The transport of one device over an MQTT 5 broker (spec 4.7). A device makes it with [`Mqtt::connect`]; a host gets
/// one for each device from [`Host`](super::Host). It reports Up for every connection that reached transport up and
/// Down for every connection that ended; the binding reconnects by itself, so after a Down the next Up is a new
/// session. Closing the transport of a device closes its connection with a DISCONNECT.
#[must_use = "dropping the transport of a device closes its connection"]
pub struct Mqtt {
    hub: Arc<Hub>,
    id: String,
    no: u64,
    out: String,
    rx: mpsc::UnboundedReceiver<Msg>,
    /// The connection of the last Up that the link took.
    on: Option<Arc<Conn>>,
    queued: VecDeque<Event>,
    /// The unit size that the link was last told.
    sized: usize,
    own: bool,
    counted: bool,
}

impl Mqtt {
    pub(super) fn new(
        hub: Arc<Hub>,
        id: String,
        no: u64,
        out: String,
        rx: mpsc::UnboundedReceiver<Msg>,
        own: bool,
        counted: bool,
    ) -> Self {
        let sized = hub.o.unit_size;
        Self {
            hub,
            id,
            no,
            out,
            rx,
            on: None,
            queued: VecDeque::new(),
            sized,
            own,
            counted,
        }
    }

    /// The device_id this transport serves.
    pub fn device_id(&self) -> &str {
        &self.id
    }

    /// The counters of the connection this transport is on.
    pub fn stats(&self) -> &Arc<Stats> {
        &self.hub.o.stats
    }

    /// Ends the port: nothing more is delivered, and what waits is acknowledged and dropped.
    fn shut(&mut self) {
        self.hub.release(&self.id, self.no, self.counted);
        self.rx.close();
        while let Ok(m) = self.rx.try_recv() {
            if let Msg::Unit(c, p) = m {
                c.ack(&p);
            }
        }
        self.on = None;
    }
}

#[async_trait]
impl Transport for Mqtt {
    fn facts(&self) -> Facts {
        facts(self.hub.o.unit_size)
    }

    /// Up (with a UnitSize before it when U differs from the last), Received for each unit and Down, in order. A unit of a
    /// connection that is not the one the link was told is up is dropped. The PUBACK of a unit is sent as it is returned.
    async fn recv(&mut self) -> Option<Event> {
        loop {
            if let Some(e) = self.queued.pop_front() {
                return Some(e);
            }
            match self.rx.recv().await? {
                Msg::Up(c) => {
                    if c.unit != self.sized {
                        self.queued.push_back(Event::UnitSize(c.unit));
                        self.sized = c.unit;
                    }
                    self.queued.push_back(Event::Up { size: c.unit });
                    self.on = Some(c);
                }
                Msg::Unit(c, p) if self.on.as_ref().is_some_and(|o| o.id == c.id) => {
                    c.ack(&p);
                    self.hub
                        .o
                        .stats
                        .received
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Some(Event::Received(p.payload.to_vec()));
                }
                Msg::Unit(..) => {}
                Msg::Down(n, why) if self.on.as_ref().is_some_and(|o| o.id == n) => {
                    self.on = None;
                    return Some(Event::Down(why));
                }
                Msg::Down(..) => {}
            }
        }
    }

    /// Publishes one unit with QoS 1 on the connection the link was told is up. A unit that meets none is discarded: the
    /// Down event told the link.
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        match &self.on {
            Some(c) => c.publish(&self.out, unit).await,
            None => {
                self.hub
                    .o
                    .stats
                    .discarded_at_down
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            }
        }
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.shut();
        if self.own {
            self.hub.close().await;
        }
        Ok(())
    }
}

impl Drop for Mqtt {
    fn drop(&mut self) {
        self.shut();
        if self.own {
            self.hub.stop.send_replace(true);
        }
    }
}

impl Mqtt {
    /// The transport of a device (spec 4.7): it dials the broker, subscribes to the to-device topic of `device_id` and
    /// publishes on its from-device topic, and connects again after a connection ends, by the waits of the options.
    /// It returns when the task runs, not when the session is open. A setting that breaks a rule, a bad device_id and a
    /// missing fact are refused by name and no connection is made.
    pub async fn connect(device_id: &str, opts: &super::Options) -> Result<Self, MqttError> {
        opts.validate()?;
        if !super::topic::valid_device_id(device_id) {
            return Err(MqttError::InvalidArgument(format!(
                "device_id {device_id:?}"
            )));
        }
        let hub = Hub::new(opts.clone(), Some(device_id.to_string()), None)?;
        let port = hub.new_port(
            &mut hub.lock(),
            device_id,
            super::Direction::FromDevice,
            true,
            false,
        )?;
        hub.start();
        Ok(port)
    }
}
