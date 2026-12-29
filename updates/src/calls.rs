//! The calls of the service, one method each. [`Host::run`](crate::Host::run) makes them in the
//! right order and repeats what a lost reply leaves open; these are for a tool that does one step.

use std::time::Duration;

use link::codec::Prost;
use link::program::typed::{call_server_stream, call_typed};
use link::program::{LinkError, Method};
use prost::Message;

use crate::status::{duration, unsigned};
use crate::tpp::updates::v1 as pb;
use crate::{AttemptStatus, Decision, Error, Host, Reason, Release, Reply, State, Status};

impl Host {
    async fn ask<Q, R>(&self, method: Method, request: &Q) -> Result<R, LinkError>
    where
        Q: Message + Default + 'static,
        R: Message + Default + 'static,
    {
        call_typed(&*self.link, method, &Prost, request).await
    }

    /// Reads the facts of the device and an attempt: the latest for id 0.
    pub async fn status(&self, id: u32) -> Result<Status, LinkError> {
        let q = pb::InspectUpdateStatusRequest {
            attempt_id: id as i32,
        };
        let r: pb::InspectUpdateStatusResponse = self.ask(self.table.inspect, &q).await?;
        Ok(Status {
            device: r.device.unwrap_or_default().into(),
            attempt: r.attempt.unwrap_or_default().into(),
        })
    }

    /// Hands the manifest of `release` to the device as attempt `id`. `chunk` is a wish for the
    /// chunk size, 0 for none. A refusal is a [`Reply`] and not an error.
    pub async fn offer(&self, release: &Release, id: u32, chunk: usize) -> Result<Reply, Error> {
        if id == 0 {
            return Err(Error::InvalidArgument("an attempt id is not 0"));
        }
        let s = &release.signed;
        let q = pb::OfferUpdateRequest {
            attempt_id: id as i32,
            preferred_chunk: i32::try_from(chunk).unwrap_or(i32::MAX),
            manifest: Some(pb::SignedManifest {
                body: s.body.to_vec(),
                key_id: s.key_id.into(),
                signature: s.signature.to_vec(),
            }),
        };
        let r: pb::OfferUpdateResponse = self.ask(self.table.offer, &q).await?;
        Ok(Reply {
            decision: Decision::of(r.decision),
            reason: Reason::of(r.reason),
            state: State::of(r.state),
            offset: unsigned(r.offset),
            chunk_size: usize::try_from(r.chunk_size).unwrap_or(0),
            current: r.current_attempt_id as u32,
            retry: duration(r.retry_delay),
        })
    }

    /// Asks the device to restart into the image of a ready attempt, `delay` after it marked the
    /// slot (zero: the device's own, one second). Accepted does not mean that it restarted: the
    /// state says so.
    pub async fn apply(&self, id: u32, delay: Duration) -> Result<Reply, LinkError> {
        let q = pb::ApplyUpdateRequest {
            attempt_id: id as i32,
            reboot_delay: (!delay.is_zero()).then(|| delay.try_into().ok()).flatten(),
        };
        let r: pb::ApplyUpdateResponse = self.ask(self.table.apply, &q).await?;
        Ok(Reply {
            decision: Decision::of(r.decision),
            reason: Reason::of(r.reason),
            state: State::of(r.state),
            ..Reply::default()
        })
    }

    /// Keeps the image that is on trial. The state is still [`State::TRIAL`] while the device waits
    /// for its own health check.
    pub async fn confirm(&self, id: u32) -> Result<State, LinkError> {
        let q = pb::ConfirmUpdateRequest {
            attempt_id: id as i32,
        };
        let r: pb::ConfirmUpdateResponse = self.ask(self.table.confirm, &q).await?;
        Ok(State::of(r.state))
    }

    /// Ends a trial: the device restarts into the old image.
    pub async fn revert(&self, id: u32) -> Result<State, LinkError> {
        let q = pb::RevertUpdateRequest {
            attempt_id: id as i32,
        };
        let r: pb::RevertUpdateResponse = self.ask(self.table.revert, &q).await?;
        Ok(State::of(r.state))
    }

    /// Ends an attempt before the restart. An attempt that ended before keeps its state.
    pub async fn cancel(&self, id: u32) -> Result<State, LinkError> {
        let q = pb::CancelUpdateRequest {
            attempt_id: id as i32,
        };
        let r: pb::CancelUpdateResponse = self.ask(self.table.cancel, &q).await?;
        Ok(State::of(r.state))
    }

    /// Reads up to `count` attempts from the device, 1 to 32, the newest first.
    pub async fn history(&self, count: u8) -> Result<Vec<AttemptStatus>, LinkError> {
        let q = pb::ReplayUpdateAttemptsRequest {
            max_count: count.into(),
        };
        let s = call_server_stream::<_, pb::ReplayUpdateAttemptsResponse, _>(
            &*self.link,
            self.table.history,
            Prost,
            &q,
        )
        .await?;
        let mut out = Vec::new();
        while let Some(r) = s.recv().await? {
            out.push(r.attempt.unwrap_or_default().into());
        }
        Ok(out)
    }
}
