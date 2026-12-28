//! The reading side of a connection that is up: it polls the event loop and routes what comes. Nothing here
//! waits for a link, so the broker's PUBACKs and PINGs are never held back by a slow one.

use std::sync::Arc;

use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{Packet, Publish};
use rumqttc::v5::{ConnectionError, Event, EventLoop, StateError};

use super::conn::Conn;
use super::hub::Hub;

/// How a connection that was up ended.
pub(super) struct Ended {
    /// The reason code of the DISCONNECT of the broker, if one came.
    pub(super) code: Option<u8>,
    /// What ended it, if it is known.
    pub(super) cause: Option<String>,
}

impl Ended {
    /// This end closed the connection.
    pub(super) fn local() -> Self {
        Self {
            code: None,
            cause: None,
        }
    }

    fn of(e: &ConnectionError) -> Self {
        Self {
            code: disconnect_code(e),
            cause: Some(e.to_string()),
        }
    }
}

/// The reason code of the DISCONNECT of the broker that ended a connection, if that is what it was.
pub(super) fn disconnect_code(e: &ConnectionError) -> Option<u8> {
    match e {
        ConnectionError::MqttState(StateError::ServerDisconnect { reason_code, .. }) => {
            Some(*reason_code as u8)
        }
        _ => None,
    }
}

/// Routes every PUBLISH and PUBACK of the connection until it ends: a DISCONNECT of either end, an error of the
/// network or of the keep-alive.
pub(super) async fn run(
    hub: &Arc<Hub>,
    conn: &Arc<Conn>,
    mut el: EventLoop,
    early: Vec<Publish>,
) -> Ended {
    for p in early {
        hub.deliver(conn, p);
    }
    loop {
        match el.poll().await {
            Ok(Event::Incoming(Packet::Publish(p))) => hub.deliver(conn, p),
            Ok(Event::Incoming(Packet::PubAck(a))) => {
                conn.freed();
                hub.puback(&a);
            }
            Ok(Event::Outgoing(Outgoing::Disconnect)) => return Ended::local(),
            Ok(_) => {}
            Err(e) => return Ended::of(&e),
        }
    }
}
