//! The wire: two connected ends, the shared state under one lock, the clock.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::Notify;

use super::end::End;
use super::impair::{Impairment, mix};
use super::lane::{Lane, Stats};
use super::shared::{EndState, Inner, Shared};
use crate::transport::{Event, Facts};

/// The reason of the Down event after [`Wire::cut`].
pub const CUT: &str = "link/memory: wire cut";
/// The reason of the Down event of an end whose peer closed.
pub const PEER_CLOSED: &str = "link/memory: peer closed";

/// How a wire is built; the default is boundaries, integrity, ordered and
/// reliable with a unit size of 244, no impairment and the real clock.
#[derive(Clone, Debug, Default)]
pub struct WireOptions {
    /// The facts the wire states. An impairment lowers the facts it breaks: drop
    /// takes reliable, corruption takes integrity, and repeat, reorder and delay take ordered.
    pub facts: Option<Facts>,
    /// How the wire spoils what it carries.
    pub impairment: Impairment,
    /// The delays follow [`Wire::advance`] instead of the clock, so that a test runs
    /// without sleeping and replays exactly.
    pub manual_time: bool,
}

/// Two connected ends. Both start up; [`Wire::cut`] takes them down and
/// [`Wire::restore`] up again.
pub struct Wire {
    shared: Arc<Shared>,
}

impl Wire {
    /// Returns a wire with two ends, both up.
    pub fn new(opts: WireOptions) -> Self {
        let mut facts = opts.facts.unwrap_or(Facts {
            mtu: 244,
            boundaries: true,
            integrity: true,
            ordered: true,
            reliable: true,
        });
        if facts.mtu == 0 {
            facts.mtu = 244;
        }
        let im = opts.impairment;
        facts.reliable &= im.drop == 0.0;
        facts.integrity &= im.corrupt == 0.0;
        facts.ordered &= im.repeat == 0.0 && im.reorder == 0.0 && im.delay == 0.0;
        let inner = Inner {
            size: facts.mtu,
            facts,
            manual: opts.manual_time,
            start: Instant::now(),
            vnow: 0,
            lanes: [Lane::new(im, im.seed), Lane::new(im, mix(im.seed))],
            ends: [EndState::default(), EndState::default()],
        };
        let shared = Arc::new(Shared {
            inner: Mutex::new(inner),
            notify: Default::default(),
        });
        let w = Self { shared };
        {
            let mut g = w.shared.lock();
            g.set_up(0);
            g.set_up(1);
        }
        w
    }

    /// The first end.
    pub fn a(&self) -> End {
        End::new(self.shared.clone(), 0)
    }

    /// The second end.
    pub fn b(&self) -> End {
        End::new(self.shared.clone(), 1)
    }

    /// The facts both ends state, with the unit size now.
    pub fn facts(&self) -> Facts {
        let g = self.shared.lock();
        Facts {
            mtu: g.size,
            ..g.facts
        }
    }

    /// The counters of the two directions: from A to B, and from B to A.
    pub fn stats(&self) -> (Stats, Stats) {
        let g = self.shared.lock();
        (g.lanes[0].stats, g.lanes[1].stats)
    }

    fn wake(&self) {
        self.shared.notify.iter().for_each(Notify::notify_one);
    }

    /// Moves the manual clock forward by `ms` milliseconds and delivers what became
    /// due. On a wire with the real clock it only delivers what is due.
    pub fn advance(&self, ms: u64) {
        {
            let mut g = self.shared.lock();
            if g.manual {
                g.vnow += ms;
            }
            g.flush(0);
            g.flush(1);
        }
        self.wake();
    }

    /// Takes both ends down: units in the air are lost, each end gets a Down event
    /// with [`CUT`], and a send that follows loses its unit, until [`Wire::restore`].
    pub fn cut(&self) {
        {
            let mut g = self.shared.lock();
            g.lanes.iter_mut().for_each(Lane::reset);
            g.set_down(0, CUT);
            g.set_down(1, CUT);
        }
        self.wake();
    }

    /// Takes both ends up again, each with an Up event, unless one was closed.
    pub fn restore(&self) {
        {
            let mut g = self.shared.lock();
            if g.ends.iter().any(|e| e.closed) {
                return;
            }
            g.set_up(0);
            g.set_up(1);
        }
        self.wake();
    }

    /// Changes the unit size of the wire: both ends that are up get a UnitSize
    /// event. A unit longer than the new size is refused by send.
    pub fn set_unit_size(&self, n: usize) {
        {
            let mut g = self.shared.lock();
            g.size = n;
            for e in g.ends.iter_mut().filter(|e| e.up) {
                e.q.push_back(Event::UnitSize(n));
            }
        }
        self.wake();
    }
}
