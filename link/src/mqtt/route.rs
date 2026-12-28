//! What passes between the hub and its ports: up, down, the units that come in, and the making and the ending of a port.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

use rumqttc::v5::mqttbytes::v5::{PubAck, Publish};
use tokio::sync::mpsc;

use super::Event;
use super::codes::{self, REFUSED_FROM};
use super::conn::Conn;
use super::error::MqttError;
use super::hub::{Hub, State};
use super::port::{Mqtt, Msg};
use super::pump::Ended;
use super::topic::{Direction, MAX_DEVICE_ID, parse_topic, topic_name};

impl Hub {
    /// A connection reached transport up: every port is told, before the first unit of it.
    pub(super) fn up(&self, c: &Arc<Conn>) {
        self.o.stats.ups.fetch_add(1, Relaxed);
        let mut st = self.lock();
        st.cur = Some(c.clone());
        for (_, tx) in st.ports.values() {
            let _ = tx.send(Msg::Up(c.clone()));
        }
        drop(st);
        self.emit(Event::Up);
    }

    /// A connection ended: nothing is sent on it from now on, and every port is told.
    pub(super) fn down(&self, c: &Arc<Conn>, ended: &Ended) {
        c.end();
        self.o.stats.downs.fetch_add(1, Relaxed);
        let mut st = self.lock();
        if st.cur.as_ref().is_some_and(|x| x.id == c.id) {
            st.cur = None;
        }
        for (_, tx) in st.ports.values() {
            let _ = tx.send(Msg::Down(c.id, ended.cause.clone()));
        }
        drop(st);
        self.emit(Event::Down {
            code: ended.code,
            cause: ended.cause.clone(),
        });
    }

    /// Makes the port of one device and registers it; the port that is made on a hub that is closed has no events.
    /// `own`: closing the port closes the hub (a device). `counted`: the port was started by a received unit.
    pub(super) fn new_port(
        self: &Arc<Self>,
        st: &mut State,
        id: &str,
        dir: Direction,
        own: bool,
        counted: bool,
    ) -> Result<Mqtt, MqttError> {
        let out = topic_name(&self.o.prefix, id, dir)?;
        let (tx, rx) = mpsc::unbounded_channel();
        let no = self.ports.fetch_add(1, Relaxed);
        if !st.closed {
            if let Some(c) = &st.cur {
                let _ = tx.send(Msg::Up(c.clone()));
            }
            st.ports.insert(id.to_string(), (no, tx));
            if counted {
                self.started.fetch_add(1, Relaxed);
            }
        }
        Ok(Mqtt::new(
            self.clone(),
            id.to_string(),
            no,
            out,
            rx,
            own,
            counted,
        ))
    }

    /// A port ended: its device is no longer served, and a counted port gives its place back.
    pub(super) fn release(&self, id: &str, no: u64, counted: bool) {
        let mut st = self.lock();
        if st.ports.get(id).is_some_and(|(n, _)| *n == no) {
            st.ports.remove(id);
            if counted {
                self.started.fetch_sub(1, Relaxed);
            }
        }
    }

    /// The topic filters of the subscriptions.
    pub(super) fn filters(&self) -> Vec<String> {
        let (p, from) = (&self.o.prefix, Direction::FromDevice.as_str());
        match (&self.device, self.o.devices.is_empty()) {
            (Some(_), _) => vec![self.in_topic.clone()],
            (None, true) => vec![format!("{p}/+/{from}")],
            (None, false) => self
                .o
                .devices
                .iter()
                .map(|d| format!("{p}/{d}/{from}"))
                .collect(),
        }
    }

    /// The length of the longest topic name this end publishes on, for U.
    pub(super) fn topic_len(&self) -> usize {
        let id = match (&self.device, self.o.devices.iter().map(String::len).max()) {
            (Some(d), _) => d.len(),
            (None, Some(longest)) => longest,
            (None, None) => MAX_DEVICE_ID,
        };
        let dir = if self.device.is_some() {
            Direction::FromDevice
        } else {
            Direction::ToDevice
        };
        self.o.prefix.len() + 1 + id + 1 + dir.as_str().len()
    }

    /// Counts a PUBACK of 0x80 or more: the unit is lost, which Link repairs.
    pub(super) fn puback(&self, a: &PubAck) {
        let code = codes::puback(&a.reason);
        if code >= REFUSED_FROM {
            self.o.stats.puback_rejected.fetch_add(1, Relaxed);
            self.o.stats.last_puback_code.store(code.into(), Relaxed);
            self.emit(Event::PubackRejected { code });
        }
    }

    /// Gives a received PUBLISH to the port of its device, and starts the port when a host hears a new device.
    pub(super) fn deliver(self: &Arc<Self>, conn: &Arc<super::conn::Conn>, p: Publish) {
        let topic = std::str::from_utf8(&p.topic).unwrap_or("");
        let id = match &self.device {
            Some(d) => (topic == self.in_topic).then(|| d.clone()),
            None => parse_topic(&self.o.prefix, topic, Direction::FromDevice).ok(),
        };
        let tx = id.and_then(|id| {
            let mut st = self.lock();
            match st.ports.get(&id) {
                Some((_, tx)) => Some(tx.clone()),
                None => self.heard(&mut st, id),
            }
        });
        match tx {
            Some(tx) if tx.send(Msg::Unit(conn.clone(), p.clone())).is_ok() => {}
            _ => {
                self.o.stats.ignored.fetch_add(1, Relaxed);
                conn.ack(&p);
            }
        }
    }

    /// A host heard a device that has no link: start one, unless the bound or the backlog forbids it.
    fn heard(self: &Arc<Self>, st: &mut State, id: String) -> Option<mpsc::UnboundedSender<Msg>> {
        let accept = self.accept.as_ref()?;
        let place = accept
            .try_reserve()
            .ok()
            .filter(|_| !st.closed && self.started.load(Relaxed) < self.o.max_links)?;
        let port = self
            .new_port(st, &id, Direction::ToDevice, false, true)
            .ok()?;
        let tx = st.ports.get(&id).map(|(_, tx)| tx.clone())?;
        place.send((id, port));
        Some(tx)
    }
}
