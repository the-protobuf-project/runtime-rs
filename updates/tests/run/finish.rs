//! The service of the device after the upload: apply, confirm, revert, cancel, history.

use std::sync::Arc;

use link::codec::Prost;
use link::error::Status as Code;
use link::program::typed::Sender;
use updates::tpp::updates::v1 as pb;
use updates::{Decision, Reason, State};

use super::device::Device;
use super::serve::wire;

impl Device {
    pub fn apply(&self, q: pb::ApplyUpdateRequest) -> Result<pb::ApplyUpdateResponse, Code> {
        let id = q.attempt_id as u32;
        let mut m = self.memory();
        let a = m
            .log
            .iter()
            .find(|a| a.status.id == id)
            .ok_or(Code::NOT_FOUND)?;
        let mut out = pb::ApplyUpdateResponse {
            decision: Decision::ALREADY_ACCEPTED.0.into(),
            state: a.status.state.0.into(),
            ..pb::ApplyUpdateResponse::default()
        };
        if a.status.state == State::READY {
            out.decision = Decision::ACCEPTED.0.into();
            self.set(&mut m, id, State::SWITCHING, Reason::NONE);
            self.restart.notify_one();
        }
        Ok(out)
    }

    /// Ends a trial, or an attempt that has not ended.
    fn finish(&self, id: i32, from: Option<State>, to: State, why: Reason) -> Result<i32, Code> {
        let id = id as u32;
        let mut m = self.memory();
        let a = m
            .log
            .iter()
            .find(|a| a.status.id == id)
            .ok_or(Code::NOT_FOUND)?;
        let (state, old) = (a.status.state, a.status.from);
        if from.is_some_and(|f| state != f && state != to) {
            return Err(Code::FAILED_PRECONDITION);
        }
        if state.ended() {
            return Ok(state.0.into());
        }
        self.set(&mut m, id, to, why);
        if to == State::ROLLED_BACK {
            m.running = old;
            self.restart.notify_one();
        }
        Ok(to.0.into())
    }

    pub fn confirm(&self, q: pb::ConfirmUpdateRequest) -> Result<pb::ConfirmUpdateResponse, Code> {
        self.finish(
            q.attempt_id,
            Some(State::TRIAL),
            State::CONFIRMED,
            Reason::NONE,
        )
        .map(|state| pb::ConfirmUpdateResponse { state })
    }

    pub fn revert(&self, q: pb::RevertUpdateRequest) -> Result<pb::RevertUpdateResponse, Code> {
        self.finish(
            q.attempt_id,
            Some(State::TRIAL),
            State::ROLLED_BACK,
            Reason::HOST_ROLLBACK,
        )
        .map(|state| pb::RevertUpdateResponse { state })
    }

    pub fn cancel(&self, q: pb::CancelUpdateRequest) -> Result<pb::CancelUpdateResponse, Code> {
        self.finish(q.attempt_id, None, State::FAILED, Reason::CANCELLED)
            .map(|state| pb::CancelUpdateResponse { state })
    }

    pub async fn history(
        self: Arc<Self>,
        q: pb::ReplayUpdateAttemptsRequest,
        tx: Sender<pb::ReplayUpdateAttemptsResponse, Prost>,
    ) -> Result<(), Code> {
        let past: Vec<_> = self
            .memory()
            .log
            .iter()
            .rev()
            .map(|a| wire(&a.status))
            .collect();
        for attempt in past.into_iter().take(q.max_count as usize) {
            tx.send(&pb::ReplayUpdateAttemptsResponse { attempt })
                .await?;
        }
        Ok(())
    }
}
