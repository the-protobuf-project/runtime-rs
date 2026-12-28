//! Making one connection that reaches transport up (spec 4.7, "Transport up and down"): the checks are
//! those of the list there, in its order, and the first that fails decides the reason.

use std::sync::Arc;
use std::time::Duration;

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::{Filter, Packet, Publish, RetainForwardRule, SubscribeReasonCode};
use rumqttc::v5::{AsyncClient, ConnectionError, Event, EventLoop, MqttOptions, Request};
use tokio::time::timeout;

use super::codes::{self, NO_WILDCARD, PACKET_TOO_LARGE, PROTOCOL_ERROR};
use super::conn::Conn;
use super::hub::Hub;
use super::options::broker_address;
use super::pump::disconnect_code;
use super::size::{MAX_TOPIC_HEADER, inflight_limit, unit_size};

/// A connection that is up, with its event loop and the PUBLISH packets that came before the link was told.
pub(super) struct Dialed {
    pub(super) conn: Arc<Conn>,
    pub(super) el: EventLoop,
    pub(super) early: Vec<Publish>,
}

/// An attempt that failed before transport up.
pub(super) struct Refusal {
    pub(super) code: Option<u8>,
    pub(super) cause: String,
}

fn refusal(code: Option<u8>, cause: impl Into<String>) -> Refusal {
    Refusal {
        code,
        cause: cause.into(),
    }
}

/// Ends the connection with a DISCONNECT. rumqttc has no way to give the reason code, so it is 0x00 on the wire
/// and the application is told the code of the specification.
async fn abandon(mut el: EventLoop) {
    el.pending.push_back(Request::Disconnect);
    let _ = timeout(Duration::from_millis(300), el.poll()).await;
}

/// The options of the client for one connection: Clean Start, no session expiry, no will, manual acknowledgements.
fn client_options(hub: &Hub) -> Result<MqttOptions, Refusal> {
    let o = &hub.o;
    let (host, port) = broker_address(&o.broker).map_err(|e| refusal(None, e.to_string()))?;
    let mut mo = MqttOptions::new(hub.client_id.clone(), host, port);
    mo.set_keep_alive(Duration::from_secs(o.keep_alive.into()))
        .set_clean_start(true)
        .set_manual_acks(true)
        .set_receive_maximum(Some(o.hand_over as u16))
        .set_connection_timeout(o.timeout.as_secs().max(1));
    if let Some((u, p)) = &o.credentials {
        mo.set_credentials(u.clone(), p.clone());
    }
    // The client library refuses a packet above 10 KiB unless CONNECT states a limit: state one only then, with
    // room for the largest PUBLISH header and the 256 bytes that a broker adds (spec 4.7, "Unit size").
    let own = o.unit_size + MAX_TOPIC_HEADER + 256;
    if own > 10 * 1024 {
        mo.set_max_packet_size(Some(own as u32));
    }
    Ok(mo)
}

/// Dials the broker, checks the CONNACK, subscribes, checks every SUBACK and computes U.
pub(super) async fn dial(hub: &Hub, id: u64) -> Result<Dialed, Refusal> {
    let o = &hub.o;
    let (client, mut el) = AsyncClient::new(client_options(hub)?, o.inflight + o.hand_over + 8);
    let first = timeout(o.timeout + Duration::from_secs(1), el.poll()).await;
    let ack = match first {
        Ok(Ok(Event::Incoming(Packet::ConnAck(a)))) => a,
        Ok(Ok(other)) => return Err(refusal(None, format!("expected a CONNACK, got {other:?}"))),
        Ok(Err(ConnectionError::ConnectionRefused(c))) => {
            return Err(refusal(
                codes::connack(c),
                format!("CONNECT refused: {c:?}"),
            ));
        }
        Ok(Err(e)) => return Err(refusal(None, e.to_string())),
        Err(_) => return Err(refusal(None, "CONNECT timed out")),
    };
    let props = ack.properties;
    let (rm, max_qos, wildcard, mps) = props.as_ref().map_or((None, None, None, None), |p| {
        (
            p.receive_max.map(u32::from),
            p.max_qos,
            p.wildcard_subscription_available,
            p.max_packet_size.map(|n| n as usize),
        )
    });
    let Ok(n) = inflight_limit(rm) else {
        abandon(el).await;
        return Err(refusal(
            Some(PROTOCOL_ERROR),
            "Receive Maximum of 0 in the CONNACK",
        ));
    };
    if max_qos.is_some_and(|q| q < 1) {
        abandon(el).await;
        return Err(refusal(None, "the broker has no QoS 1"));
    }
    if wildcard == Some(0) && hub.device.is_none() && o.devices.is_empty() {
        abandon(el).await;
        return Err(refusal(
            Some(NO_WILDCARD),
            "no wildcard subscription at the broker and no devices listed",
        ));
    }
    let filters: Vec<Filter> = hub
        .filters()
        .into_iter()
        .map(|path| Filter {
            path,
            qos: QoS::AtLeastOnce,
            nolocal: true,
            preserve_retain: false,
            retain_forward_rule: RetainForwardRule::Never,
        })
        .collect();
    let want = filters.len();
    if client.subscribe_many(filters).await.is_err() {
        return Err(refusal(None, "the SUBSCRIBE could not be queued"));
    }
    let mut early = Vec::new();
    let suback = timeout(o.timeout, async {
        loop {
            match el.poll().await {
                Ok(Event::Incoming(Packet::SubAck(s))) => return Ok(s),
                Ok(Event::Incoming(Packet::Publish(p))) => early.push(p),
                Ok(_) => {}
                Err(e) => return Err(e),
            }
        }
    })
    .await;
    let reasons = match suback {
        Ok(Ok(s)) => s.return_codes,
        Ok(Err(e)) => return Err(refusal(disconnect_code(&e), format!("SUBSCRIBE: {e}"))),
        Err(_) => return Err(refusal(None, "SUBSCRIBE timed out")),
    };
    let granted =
        |r: &&SubscribeReasonCode| matches!(r, SubscribeReasonCode::Success(QoS::AtLeastOnce));
    if let Some(bad) = reasons
        .iter()
        .find(|r| !granted(r))
        .or((reasons.len() != want).then_some(&SubscribeReasonCode::Failure))
    {
        abandon(el).await;
        let code = codes::suback(bad);
        return Err(refusal(
            Some(code),
            format!("the SUBACK does not grant QoS 1 (reason code {code:#04x})"),
        ));
    }
    let Ok(u) = unit_size(o.unit_size, mps, hub.topic_len(), 1) else {
        abandon(el).await;
        return Err(refusal(
            Some(PACKET_TOO_LARGE),
            "the Maximum Packet Size of the CONNACK leaves no room for a unit of 20 bytes",
        ));
    };
    let conn = Arc::new(Conn::new(id, u, n.min(o.inflight), client, o.stats.clone()));
    Ok(Dialed { conn, el, early })
}
