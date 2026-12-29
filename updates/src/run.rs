//! A whole update: read the device, do the one thing that follows, until there is an outcome.

use std::convert::Infallible;
use std::time::{Duration, SystemTime};

use link::error::{Error as Core, Status as Code};
use link::program::LinkError;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

use crate::attempt::stamp;
use crate::upload::{DEFAULT_CHUNK, MAX_CHUNK};
use crate::{Attempt, AttemptStatus, Error, Host, Outcome, Reason, Release, RunOptions, State};

/// Status reads in a row without an answer.
const MAX_FAILURES: u32 = 200;
/// "I have no such service" in a row: one may come from a session that was just cut.
const MAX_DENIALS: u32 = 5;
/// The pause after a call that failed.
const AFTER_FAILURE: Duration = Duration::from_millis(250);

/// One [`Host::run`].
pub(crate) struct Run<'a> {
    pub(crate) host: &'a Host,
    pub(crate) release: &'a Release,
    pub(crate) opt: &'a RunOptions,
    pub(crate) wake: &'a Notify,
    pub(crate) rec: Attempt,
    pub(crate) begun: Instant,
    pub(crate) chunk: usize,
    /// The end of the bytes ever sent.
    pub(crate) high: u64,
    /// The last upload: where the device was, and the bytes sent.
    pub(crate) from: u64,
    pub(crate) sent: u64,
    /// Uploads in a row that brought nothing.
    pub(crate) idle: u32,
    failures: u32,
    denials: u32,
}

impl Host {
    /// Brings the release to the device as attempt `id`, whatever has happened to that attempt
    /// before, until it has an outcome. The record says how it ended; a refusal, a failure and a
    /// rollback are outcomes and not errors. When the future is dropped the device keeps the
    /// attempt, and a later run with the same id goes on; the recorder has the record until then.
    pub async fn run(
        &self,
        release: &Release,
        id: u32,
        opt: &RunOptions,
    ) -> Result<Attempt, Error> {
        if id == 0 {
            return Err(Error::InvalidArgument("an attempt id is not 0"));
        }
        if opt.chunk > MAX_CHUNK || !opt.chunk.is_multiple_of(16) {
            return Err(Error::InvalidArgument(
                "a chunk is a multiple of 16, at most 240",
            ));
        }
        if opt.reboot_delay > Duration::from_secs(60) {
            return Err(Error::InvalidArgument("a restart waits a minute at most"));
        }
        let _one = self.running.try_lock().map_err(|_| Error::Running)?;
        let (wake, mut events) = (Notify::new(), self.link.subscribe(self.table.event)?);
        let mut run = Run {
            host: self,
            release,
            opt,
            wake: &wake,
            rec: Attempt {
                id,
                size: release.manifest.image_size.into(),
                to: release.manifest.version,
                planned: Some(SystemTime::now()),
                ..Attempt::default()
            },
            begun: Instant::now(),
            chunk: if opt.chunk == 0 {
                DEFAULT_CHUNK
            } else {
                opt.chunk
            },
            high: 0,
            from: 0,
            sent: 0,
            idle: 0,
            failures: 0,
            denials: 0,
        };
        // A change of state that the device tells ends a pause early.
        let listen = async {
            while events.next().await.is_some() {
                wake.notify_one();
            }
            std::future::pending::<Infallible>().await
        };
        let steps = async {
            run.emit();
            while run.rec.outcome.is_none() {
                run.step().await?;
            }
            Ok(run.rec)
        };
        tokio::select! {
            r = steps => r,
            never = listen => match never {},
        }
    }
}

impl Run<'_> {
    /// Reads the device and does the one thing that follows.
    async fn step(&mut self) -> Result<(), Error> {
        match timeout(self.opt.connect, self.host.link.wait_open()).await {
            Ok(r) => r?,
            Err(_) => {
                self.end(Outcome::Unreachable, Reason::NONE);
                return Ok(());
            }
        }
        self.rec.calls += 1;
        let st = match self.host.status(0).await {
            Ok(st) => st,
            Err(e) => {
                self.failures += 1;
                if self.failures > MAX_FAILURES {
                    self.end(Outcome::Unreachable, Reason::NONE);
                    return Ok(());
                }
                return self.call_failed("InspectUpdateStatus", e).await;
            }
        };
        (self.failures, self.denials) = (0, 0);
        if st.attempt.id != self.rec.id {
            return self.other(&st.attempt).await;
        }
        stamp(&mut self.rec.offered); // taken up: an earlier run offered it
        self.read(&st);
        self.follow(&st.attempt).await
    }

    /// A device whose latest attempt is not this one: ours is new, or over, or another's is in the way.
    async fn other(&mut self, a: &AttemptStatus) -> Result<(), Error> {
        if a.id != 0 && a.state != State::IDLE && !a.state.ended() {
            self.rec.foreign = a.id;
            self.end(Outcome::Foreign, Reason::NONE);
            return Ok(());
        }
        if self.rec.offered.is_some() {
            return self.look_back().await;
        }
        self.offer().await
    }

    /// Notes a failed call and pauses, unless a repeat cannot help.
    pub(crate) async fn call_failed(
        &mut self,
        call: &'static str,
        e: LinkError,
    ) -> Result<(), Error> {
        if e == LinkError::Closed {
            return Err(e.into());
        }
        self.failed(call, &e);
        if matches!(
            e,
            LinkError::Status(Code::UNIMPLEMENTED)
                | LinkError::Core(Core::Unsupported | Core::UnknownId | Core::NoCodec)
        ) {
            self.denials += 1;
            if self.denials >= MAX_DENIALS {
                self.end(Outcome::Unsupported, Reason::NONE);
                return Ok(());
            }
        }
        sleep(AFTER_FAILURE).await;
        Ok(())
    }

    /// Waits for `d`, or for a change of state that the device tells.
    pub(crate) async fn pause(&self, d: Duration) {
        let _ = timeout(d, self.wake.notified()).await;
    }
}
