//! Helpers shared by the tests: a deterministic generator, so no run depends on chance.
//! Not every test crate uses every helper.
#![allow(dead_code)]

/// xorshift64*: small, fixed seeds, the same bytes on every machine.
pub struct Rng(pub u64);

impl Rng {
    /// The next 64 random bits.
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number below `n`.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// `n` bytes; one in `zeros` is a zero byte, so COBS runs are exercised.
    pub fn bytes(&mut self, n: usize, zeros: usize) -> Vec<u8> {
        (0..n)
            .map(|_| {
                if self.below(zeros) == 0 {
                    0
                } else {
                    (self.next() >> 8) as u8 | 1
                }
            })
            .collect()
    }
}

#[cfg(feature = "provider")]
pub mod crypto;
#[cfg(feature = "provider")]
pub mod faulty;
#[cfg(feature = "tokio")]
pub mod node;
pub mod peer;
pub mod prog;
pub mod rig;
#[cfg(feature = "provider")]
pub mod sec;
#[cfg(feature = "provider")]
pub mod units;
pub mod wirescript;
