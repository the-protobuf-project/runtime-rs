//! One direction of a wire: it applies the fates to what its sender sends and
//! hands out what is due. Times are milliseconds of the clock of the wire.

use super::impair::{Impairment, Rng, ms};

/// What one direction of a wire did to the units it carried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Units taken from the sender.
    pub input: u64,
    /// Units delivered to the receiver.
    pub output: u64,
    /// Units lost, by fate or because the wire was down.
    pub dropped: u64,
    /// Units that arrived twice.
    pub repeated: u64,
    /// Units held behind the next one.
    pub reordered: u64,
    /// Units that arrived late.
    pub delayed: u64,
    /// Units with one byte changed.
    pub corrupted: u64,
}

struct Item {
    data: Vec<u8>,
    due: u64,
    seq: u64,
}

pub(super) struct Lane {
    imp: Impairment,
    on: bool,
    rng: Rng,
    items: Vec<Item>,
    /// The `seq` of the unit held for a reorder.
    held: Option<u64>,
    seq: u64,
    pub stats: Stats,
}

impl Lane {
    pub fn new(imp: Impairment, seed: u64) -> Self {
        Self {
            on: imp.active(),
            imp,
            rng: Rng(seed),
            items: Vec::new(),
            held: None,
            seq: 0,
            stats: Stats::default(),
        }
    }

    /// Takes one unit from the sender: it is copied, spoiled, and what is due now returned.
    pub fn send(&mut self, unit: &[u8], now: u64) -> Vec<Vec<u8>> {
        self.stats.input += 1;
        if !self.on {
            self.stats.output += 1;
            return vec![unit.to_vec()];
        }
        self.ingest(unit, now);
        self.flush(now)
    }

    /// Counts a unit that the wire could not carry.
    pub fn lose(&mut self) {
        self.stats.input += 1;
        self.stats.dropped += 1;
    }

    /// Forgets every unit in the air.
    pub fn reset(&mut self) {
        self.items.clear();
        self.held = None;
    }

    /// The earliest due time of a unit still stored.
    pub fn next_due(&self) -> Option<u64> {
        self.items.iter().map(|i| i.due).min()
    }

    /// Draws the five fates of a unit, in the order of the C bad link.
    fn ingest(&mut self, unit: &[u8], now: u64) {
        let (im, r) = (self.imp, &mut self.rng);
        let drop = r.permille(im.drop);
        let corrupt = r.permille(im.corrupt);
        let repeat = r.permille(im.repeat);
        let reorder = r.permille(im.reorder);
        let delay = r.permille(im.delay);
        if drop {
            self.stats.dropped += 1;
            self.release(now);
            return;
        }
        let mut data = unit.to_vec();
        if corrupt && !data.is_empty() {
            let at = r.below(data.len() as u32) as usize;
            data[at] ^= (1 + r.below(255)) as u8;
            self.stats.corrupted += 1;
        }
        let mut due = now;
        if delay {
            let (lo, hi) = (ms(im.delay_min), ms(im.delay_max).max(ms(im.delay_min)));
            due += lo + u64::from(r.below((hi - lo) as u32 + 1));
            if !reorder {
                self.stats.delayed += 1;
            }
        }
        if reorder {
            self.release(now);
            let hold = if im.reorder_hold.is_zero() {
                20
            } else {
                ms(im.reorder_hold)
            };
            self.held = Some(self.store(&data, now + hold));
            self.stats.reordered += 1;
            if repeat {
                self.store(&data, now);
                self.stats.repeated += 1;
            }
            return;
        }
        self.store(&data, due);
        if repeat {
            self.store(&data, due);
            self.stats.repeated += 1;
        }
        self.release(due);
    }

    fn store(&mut self, data: &[u8], due: u64) -> u64 {
        let seq = self.seq;
        self.seq += 1;
        self.items.push(Item {
            data: data.to_vec(),
            due,
            seq,
        });
        seq
    }

    /// Lets the held unit go: it is ready at `due`, after everything stored so far.
    fn release(&mut self, due: u64) {
        if let Some(h) = self.held.take()
            && let Some(it) = self.items.iter_mut().find(|i| i.seq == h)
        {
            (it.due, it.seq) = (due, self.seq);
            self.seq += 1;
        }
    }

    /// Returns the units that are due at `now`, earliest first.
    pub fn flush(&mut self, now: u64) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(best) = self
            .items
            .iter()
            .enumerate()
            .filter(|(_, i)| i.due <= now)
            .min_by_key(|(_, i)| (i.due, i.seq))
            .map(|(k, _)| k)
        {
            let it = self.items.remove(best);
            if self.held == Some(it.seq) {
                self.held = None;
            }
            self.stats.output += 1;
            out.push(it.data);
        }
        out
    }
}
