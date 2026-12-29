//! The steps of a run after the look at the device: offer, apply, trial, end.

use std::time::Duration;

use link::error::Status as Code;
use link::program::LinkError;
use tokio::time::sleep;

use crate::attempt::stamp;
use crate::run::Run;
use crate::upload::MAX_CHUNK;
use crate::{AttemptStatus, Decision, Error, Outcome, Reason, State, Trial};

/// How long an offer is repeated to a device that says "not now".
const PATIENCE: Duration = Duration::from_secs(600);

/// The pause that a device asked for, within reason.
pub(crate) fn retry_after(d: Duration) -> Duration {
    if d.is_zero() || d > Duration::from_secs(30) {
        return Duration::from_secs(2);
    }
    d
}

impl Run<'_> {
    /// Hands over the manifest.
    pub(crate) async fn offer(&mut self) -> Result<(), Error> {
        self.rec.calls += 1;
        let offer = self.host.offer(self.release, self.rec.id, self.opt.chunk);
        let a = match offer.await {
            Ok(a) => a,
            Err(Error::Link(LinkError::Status(Code::ALREADY_EXISTS))) => {
                return Err(Error::OtherManifest(self.rec.id));
            }
            Err(Error::Link(e)) => return self.call_failed("OfferUpdate", e).await,
            Err(e) => return Err(e),
        };
        if a.decision == Decision::REFUSED {
            if a.reason.not_now() && self.begun.elapsed() < PATIENCE {
                sleep(retry_after(a.retry)).await;
                return Ok(());
            }
            self.rec.foreign = a.current;
            self.end(Outcome::Refused, a.reason);
            return Ok(());
        }
        if (1..=MAX_CHUNK).contains(&a.chunk_size) {
            self.chunk = a.chunk_size;
        }
        stamp(&mut self.rec.offered);
        (self.rec.state, self.rec.offset) = (a.state, a.offset);
        self.emit();
        Ok(())
    }

    /// Finds out what became of this attempt, which is no longer the latest of the device.
    pub(crate) async fn look_back(&mut self) -> Result<(), Error> {
        self.rec.calls += 1;
        let past = match self.host.history(8).await {
            Ok(past) => past,
            Err(e) => return self.call_failed("ReplayUpdateAttempts", e).await,
        };
        let id = self.rec.id;
        match past.iter().find(|a| a.id == id && a.state.ended()) {
            Some(a) => {
                (self.rec.state, self.rec.reason) = (a.state, a.reason);
                self.over(a);
            }
            None => self.end(Outcome::Lost, Reason::NONE),
        }
        Ok(())
    }

    /// Closes the record with the end that the device gives.
    fn over(&mut self, a: &AttemptStatus) {
        let outcome = match (a.state, a.reason) {
            (State::CONFIRMED, _) => Outcome::Confirmed,
            (State::ROLLED_BACK, _) => Outcome::RolledBack,
            (_, Reason::CANCELLED) => Outcome::Cancelled,
            _ => Outcome::Failed,
        };
        self.end(outcome, a.reason);
    }

    /// Does the step that the state of this attempt asks for.
    pub(crate) async fn follow(&mut self, a: &AttemptStatus) -> Result<(), Error> {
        match a.state {
            s if s.ended() => self.over(a),
            State::OFFERED | State::DOWNLOADING => {
                if self.stalled(a.offset) {
                    self.end(Outcome::Stalled, Reason::NONE);
                    return Ok(());
                }
                self.upload(a.offset).await?;
                self.pause(self.opt.poll / 5).await; // the last chunks are still being written
            }
            State::READY if self.opt.no_apply => self.end(Outcome::Ready, Reason::NONE),
            State::READY => return self.apply().await,
            State::TRIAL => return self.trial().await,
            _ => self.pause(self.opt.poll).await,
        }
        Ok(())
    }

    /// Asks for the restart. The device stays ready while it reads the image back; asking again
    /// costs nothing and finds a device that lost the request in a restart.
    async fn apply(&mut self) -> Result<(), Error> {
        self.rec.calls += 1;
        let a = match self.host.apply(self.rec.id, self.opt.reboot_delay).await {
            Ok(a) => a,
            Err(e) => return self.call_failed("ApplyUpdate", e).await,
        };
        if a.decision == Decision::REFUSED {
            if a.reason.not_now() {
                sleep(retry_after(a.retry)).await;
            } else {
                self.end(Outcome::Failed, a.reason);
            }
            return Ok(());
        }
        if self.rec.applied.is_none() {
            stamp(&mut self.rec.applied);
            self.emit();
        }
        self.pause(self.opt.poll / 5).await;
        Ok(())
    }

    /// Confirms or reverts, as the run was asked.
    async fn trial(&mut self) -> Result<(), Error> {
        let id = self.rec.id;
        let (name, answer) = match self.opt.trial {
            Trial::Leave => {
                self.end(Outcome::Trial, Reason::NONE);
                return Ok(());
            }
            Trial::Confirm => ("ConfirmUpdate", self.host.confirm(id).await),
            Trial::Revert => ("RevertUpdate", self.host.revert(id).await),
        };
        self.rec.calls += 1;
        match answer {
            Err(e) => return self.call_failed(name, e).await,
            Ok(State::TRIAL) => self.pause(self.opt.poll).await,
            Ok(_) => {} // over: the next look closes the record
        }
        Ok(())
    }
}
