//! How a wire spoils the units it carries, as the bad link of the C and Go runtimes.

use std::time::Duration;

/// Says how a wire spoils the units it carries. Each probability is per unit, 0 to
/// 1 (the draw has a resolution of one per mille); `seed` makes a run replayable:
/// the same seed and the same units give the same fates and the same deliveries.
///
/// The five fates of a unit are drawn in this order, whatever the probabilities:
/// drop (the unit is gone), corrupt (one byte is xor-ed with a non-zero mask; the
/// length never changes), repeat (a second copy follows), reorder (the unit is held
/// and delivered after the next unit, or after `reorder_hold` when none follows),
/// delay (`delay_min` to `delay_max` is added). The wire invents no unit: every
/// delivery is a unit that was sent, at most twice.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Impairment {
    /// The probability that a unit is lost.
    pub drop: f64,
    /// The probability that a unit arrives twice.
    pub repeat: f64,
    /// The probability that a unit is held back behind the next one.
    pub reorder: f64,
    /// The probability that a unit is late.
    pub delay: f64,
    /// The probability that one byte of a unit is changed.
    pub corrupt: f64,
    /// The seed of the generator of the first direction.
    pub seed: u64,
    /// The least extra time of a delayed unit.
    pub delay_min: Duration,
    /// The greatest extra time of a delayed unit; below `delay_min` it is read as `delay_min`.
    pub delay_max: Duration,
    /// How long a unit held for a reorder waits for a unit that overtakes it; zero is 20 ms.
    pub reorder_hold: Duration,
}

impl Impairment {
    /// The mild profile of the soak of the C runtime: 1 per cent of each fate, a
    /// delay of 1 to 50 ms, a hold of 20 ms.
    pub fn mild(seed: u64) -> Self {
        Self::profile(0.01, seed, 50, 20)
    }

    /// The harsh profile of the soak: 10 per cent of each fate, a delay of 1 to
    /// 300 ms, a hold of 50 ms.
    pub fn harsh(seed: u64) -> Self {
        Self::profile(0.1, seed, 300, 50)
    }

    /// The profile of the soak that only reorders, 30 per cent of the units, with a
    /// hold of 20 ms.
    pub fn reorder_heavy(seed: u64) -> Self {
        Self {
            reorder: 0.3,
            seed,
            delay_min: Duration::from_millis(1),
            delay_max: Duration::from_millis(1),
            reorder_hold: Duration::from_millis(20),
            ..Self::default()
        }
    }

    fn profile(p: f64, seed: u64, delay_max: u64, hold: u64) -> Self {
        Self {
            drop: p,
            repeat: p,
            reorder: p,
            delay: p,
            corrupt: p,
            seed,
            delay_min: Duration::from_millis(1),
            delay_max: Duration::from_millis(delay_max),
            reorder_hold: Duration::from_millis(hold),
        }
    }

    /// Whether any fate can happen.
    pub(super) fn active(&self) -> bool {
        [
            self.drop,
            self.repeat,
            self.reorder,
            self.delay,
            self.corrupt,
        ]
        .iter()
        .any(|p| *p > 0.0)
    }
}

/// splitmix64, the generator of the C bad link, so that a seed and a rate give the
/// same fates there and here.
pub(super) struct Rng(pub u64);

impl Rng {
    /// The next 32 bits.
    pub fn next(&mut self) -> u32 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        (z >> 32) as u32
    }

    /// A number in 0 to n-1.
    pub fn below(&mut self, n: u32) -> u32 {
        ((u64::from(self.next()) * u64::from(n)) >> 32) as u32
    }

    /// True with the probability `p`, at a resolution of 1/1000.
    pub fn permille(&mut self, p: f64) -> bool {
        self.below(1000) < (p * 1000.0 + 0.5) as u32
    }
}

/// The seed of the second direction of a wire: the two directions draw
/// independently, so the order in which the ends send cannot change a fate.
pub(super) fn mix(seed: u64) -> u64 {
    let mut r = Rng(seed ^ 0xD1B5_4A32_D192_ED03);
    let hi = u64::from(r.next());
    (hi << 32) | u64::from(r.next())
}

/// Milliseconds of a duration; a clock never has a negative one.
pub(super) fn ms(d: Duration) -> u64 {
    d.as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix64_gives_the_reference_values() {
        // The first three outputs of splitmix64 from seed 0, high 32 bits.
        let mut r = Rng(0);
        assert_eq!(
            [r.next(), r.next(), r.next()],
            [0xE220_A839, 0x6E78_9E6A, 0x06C4_5D18]
        );
    }

    #[test]
    fn below_and_permille_stay_in_range() {
        let mut r = Rng(42);
        assert!((0..1000).all(|_| r.below(7) < 7));
        assert!(!r.permille(0.0) && r.permille(1.0));
        assert_ne!(mix(1), mix(2));
    }
}
