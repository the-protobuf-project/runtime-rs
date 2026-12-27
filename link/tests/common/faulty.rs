//! A provider that fails on demand: the n-th call, the n-th call of one kind, or an all-zero DH.

use std::sync::{Arc, Mutex};

use link::core::{Crypto, CryptoError, Key, KeyPair, NONCE_SIZE};
use link::provider::Provider;

/// The primitives of the interface, to say which one fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Keypair,
    Dh,
    Sha256,
    Hmac,
    Seal,
    Open,
}

#[derive(Default)]
struct State {
    calls: usize,
    any: Option<usize>,
    one: Option<(Op, usize)>,
    zero_dh: bool,
    reject_dh: bool,
}

/// The faults to inject, shared with the test that arms them.
#[derive(Clone, Default)]
pub struct Plan(Arc<Mutex<State>>);

impl Plan {
    /// Fails the call that comes after `n` more calls of any kind (0 is the next one).
    pub fn fail_nth(&self, n: usize) {
        self.0.lock().unwrap().any = Some(n);
    }

    /// Fails the call of kind `op` that comes after `n` more of that kind.
    pub fn fail_nth_of(&self, op: Op, n: usize) {
        self.0.lock().unwrap().one = Some((op, n));
    }

    /// Makes every DH give 32 zero bytes (a library that does not reject low-order points).
    pub fn zero_dh(&self) {
        self.0.lock().unwrap().zero_dh = true;
    }

    /// Makes every DH fail as a rejected value.
    pub fn reject_dh(&self) {
        self.0.lock().unwrap().reject_dh = true;
    }

    /// How many calls the interface has had.
    pub fn calls(&self) -> usize {
        self.0.lock().unwrap().calls
    }

    fn gate(&self, op: Op) -> Result<(), CryptoError> {
        let mut s = self.0.lock().unwrap();
        s.calls += 1;
        let mut fail = false;
        if let Some(n) = s.any {
            fail |= n == 0;
            s.any = n.checked_sub(1);
        }
        if let Some((o, n)) = s.one.filter(|(o, _)| *o == op) {
            fail |= n == 0;
            s.one = n.checked_sub(1).map(|n| (o, n));
        }
        if fail {
            Err(CryptoError::Failed)
        } else {
            Ok(())
        }
    }
}

/// The real provider with the faults of a plan.
pub struct Faulty {
    inner: Provider,
    plan: Plan,
}

impl Faulty {
    /// A provider that follows `plan`.
    pub fn new(plan: Plan) -> Self {
        Self {
            inner: Provider::new().expect("a random source"),
            plan,
        }
    }
}

impl Crypto for Faulty {
    fn generate_keypair(&mut self) -> Result<KeyPair, CryptoError> {
        self.plan.gate(Op::Keypair)?;
        self.inner.generate_keypair()
    }

    fn dh(&mut self, private: &Key, public: &Key) -> Result<Key, CryptoError> {
        self.plan.gate(Op::Dh)?;
        let (zero, reject) = {
            let s = self.plan.0.lock().unwrap();
            (s.zero_dh, s.reject_dh)
        };
        match (reject, zero) {
            (true, _) => Err(CryptoError::Rejected),
            (_, true) => Ok([0; 32]),
            _ => self.inner.dh(private, public),
        }
    }

    fn sha256(&mut self, a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        self.plan.gate(Op::Sha256)?;
        self.inner.sha256(a, b)
    }

    fn hmac_sha256(&mut self, key: &[u8], a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        self.plan.gate(Op::Hmac)?;
        self.inner.hmac_sha256(key, a, b)
    }

    fn seal(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.plan.gate(Op::Seal)?;
        self.inner.seal(key, nonce, aad, buf)
    }

    fn open(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.plan.gate(Op::Open)?;
        self.inner.open(key, nonce, aad, buf)
    }

    fn equal(&self, a: &[u8], b: &[u8]) -> bool {
        self.inner.equal(a, b)
    }

    fn wipe(&self, buf: &mut [u8]) {
        self.inner.wipe(buf);
    }
}
