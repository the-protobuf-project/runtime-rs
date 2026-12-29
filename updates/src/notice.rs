//! What a device says by itself.

use link::codec::Prost;
use link::program::LinkError;
use link::program::typed::{TypedSubscription, subscribe_typed};

use crate::status::unsigned;
use crate::tpp::updates::v1 as pb;
use crate::{Host, Reason, State};

/// What a device says by itself while an attempt goes on. A lost one costs nothing:
/// [`Host::status`] has the truth.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Notice {
    /// The attempt.
    pub id: u32,
    /// Where it is.
    pub state: State,
    /// Why it failed or went back.
    pub reason: Reason,
    /// The bytes that the device holds; 0 for a change of state.
    pub offset: u64,
    /// The bytes of the image; 0 for a change of state.
    pub size: u64,
}

/// What a device says about its attempts: about one notice a second of an upload, and one for each
/// change of state. Dropping it ends it.
#[must_use = "dropping it unsubscribes: keep it and read it"]
pub struct Notices {
    progress: TypedSubscription<pb::PublishUpdateProgressRequest, Prost>,
    event: TypedSubscription<pb::PublishUpdateEventRequest, Prost>,
}

impl Host {
    /// Listens to what the device says about its attempts.
    pub fn notices(&self) -> Result<Notices, LinkError> {
        Ok(Notices {
            progress: subscribe_typed(&*self.link, self.table.progress, Prost)?,
            event: subscribe_typed(&*self.link, self.table.event, Prost)?,
        })
    }
}

impl Notices {
    /// The next notice, or `None` when the link is closed.
    pub async fn next(&mut self) -> Option<Notice> {
        tokio::select! {
            Some(p) = self.progress.next() => Some(Notice {
                id: p.value.attempt_id as u32,
                state: State::of(p.value.state),
                offset: unsigned(p.value.offset),
                size: unsigned(p.value.size),
                ..Notice::default()
            }),
            Some(e) = self.event.next() => Some(Notice {
                id: e.value.attempt_id as u32,
                state: State::of(e.value.state),
                reason: Reason::of(e.value.reason),
                ..Notice::default()
            }),
            else => None,
        }
    }
}
