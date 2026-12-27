//! Time: the timers of the core, in the order in which timers that are due at the
//! same moment run (spec section 1).

use super::Core;
use super::listener::Listener;
use super::types::LostCause;

/// A time that has not happened, and a timer that is not running.
pub(super) const NEVER: u64 = u64::MAX;

/// Adds `b` to `a` and stops one short of [`NEVER`].
pub(super) fn plus(a: u64, b: u64) -> u64 {
    if a > NEVER - 1 - b { NEVER - 1 } else { a + b }
}

/// Whether `span` ms have passed since `since` (or since [`NEVER`]).
pub(super) fn elapsed(since: u64, now: u64, span: u64) -> bool {
    since == NEVER || now.wrapping_sub(since) >= span
}

/// One timer: its kind, and the index inside its kind.
#[derive(Clone, Copy, Debug)]
pub(super) enum Timer {
    Hello,
    Ack(usize),
    Busy(usize),
    Reassembly(usize),
    Setup,
    Issued(usize),
    Served(usize),
}

impl<L: Listener> Core<L> {
    /// Every timer with its deadline, in firing order.
    fn timers(&self) -> impl Iterator<Item = (Timer, u64)> + '_ {
        let ch = &self.ch;
        core::iter::once((Timer::Hello, self.hello.deadline))
            .chain(
                ch.ack
                    .iter()
                    .enumerate()
                    .map(|(i, a)| (Timer::Ack(i), a.retransmit_at)),
            )
            .chain(
                ch.ack
                    .iter()
                    .enumerate()
                    .map(|(i, a)| (Timer::Busy(i), a.resend_at)),
            )
            .chain(
                ch.slots
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (Timer::Reassembly(i), s.deadline)),
            )
            .chain(core::iter::once((Timer::Setup, self.setup_at)))
            .chain(
                self.calls
                    .issued
                    .iter()
                    .enumerate()
                    .map(|(i, e)| (Timer::Issued(i), e.timer_at)),
            )
            .chain(
                self.calls
                    .served
                    .iter()
                    .enumerate()
                    .map(|(i, e)| (Timer::Served(i), e.timer_at)),
            )
    }

    /// The earliest deadline of any timer.
    pub(super) fn earliest(&self) -> Option<u64> {
        self.timers().map(|(_, d)| d).filter(|&d| d != NEVER).min()
    }

    /// Runs the timers that are due at `now`, earliest first, until none is.
    pub(super) fn run_due(&mut self, now: u64) {
        for _ in 0..1 << 20 {
            let due = self
                .timers()
                .filter(|&(_, d)| d != NEVER && d <= now)
                .min_by_key(|&(_, d)| d);
            match due {
                Some((t, _)) => self.fire(t),
                None => return,
            }
        }
    }

    fn fire(&mut self, t: Timer) {
        match t {
            Timer::Hello => self.hello.fire(),
            Timer::Ack(i) => self.ack_timeout(i),
            Timer::Busy(i) => self.busy_resend(i),
            Timer::Reassembly(i) => self.slot_timeout(i),
            Timer::Setup => {
                self.setup_at = NEVER;
                self.lose(LostCause::SetupTimeout);
            }
            Timer::Issued(i) => self.issued_expired(i),
            Timer::Served(i) => self.served_expired(i),
        }
    }
}
