//! One connection to the broker, as the transports see it: the places of the in-flight limit and the way to
//! publish and to acknowledge. A connection is never reused: a new one has a new client and a new event loop,
//! so no PUBLISH of an older connection can be sent after a reconnect (spec 4.7, "Duplicates").

use std::sync::Arc;

use rumqttc::v5::AsyncClient;
use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::Publish;
use tokio::sync::Semaphore;

use super::Stats;
use crate::transport::TransportError;

/// A connection that reached transport up.
pub(crate) struct Conn {
    /// Different for every connection of a hub.
    pub(crate) id: u64,
    /// The unit size U of this connection.
    pub(crate) unit: usize,
    client: AsyncClient,
    /// One place for each PUBLISH that may still be unacknowledged, N in all.
    places: Semaphore,
    most: usize,
    stats: Arc<Stats>,
}

impl Conn {
    pub(super) fn new(
        id: u64,
        unit: usize,
        n: usize,
        client: AsyncClient,
        stats: Arc<Stats>,
    ) -> Self {
        Self {
            id,
            unit,
            client,
            places: Semaphore::new(n),
            most: n,
            stats,
        }
    }

    /// The client of the connection, for SUBSCRIBE and DISCONNECT.
    pub(super) fn client(&self) -> &AsyncClient {
        &self.client
    }

    /// A PUBACK came: one place is free again (never above N, whatever a broker sends).
    pub(super) fn freed(&self) {
        if self.places.available_permits() < self.most {
            self.places.add_permits(1);
        }
    }

    /// Marks the connection as over: a sender that waits for a place wakes up and discards its unit.
    pub(super) fn end(&self) {
        self.places.close();
    }

    /// Acknowledges a received PUBLISH. The request channel holds the most that can be outstanding, so it is never full.
    pub(super) fn ack(&self, p: &Publish) {
        let _ = self.client.try_ack(p);
    }

    /// Publishes one unit with QoS 1, in order. It waits for a place while N PUBLISH packets are unacknowledged
    /// and sends nothing when the connection ends meanwhile: the unit is then discarded and the Down event of the
    /// transport tells the link.
    pub(crate) async fn publish(&self, topic: &str, unit: &[u8]) -> Result<(), TransportError> {
        if unit.len() > self.unit {
            return Err(TransportError::UnitTooLarge);
        }
        let Ok(place) = self.places.acquire().await else {
            self.discard();
            return Ok(());
        };
        place.forget(); // the PUBACK gives the place back
        if self
            .client
            .publish(topic, QoS::AtLeastOnce, false, unit.to_vec())
            .await
            .is_err()
        {
            self.end();
            self.discard();
            return Ok(());
        }
        self.stats
            .published
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Counts a unit that was not sent because its connection is gone.
    pub(crate) fn discard(&self) {
        self.stats
            .discarded_at_down
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}
