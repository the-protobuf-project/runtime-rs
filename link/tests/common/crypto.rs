//! A provider whose key pairs a test chooses, and one that fails on demand.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use link::core::{Crypto, CryptoError, Key, KeyPair, NONCE_SIZE};
use link::provider::Provider;

/// The private X25519 values that the next handshakes will use, shared with the test, and the
/// number of requests that found it empty.
#[derive(Clone, Default)]
pub struct Queue(Arc<Mutex<VecDeque<Key>>>, Arc<AtomicUsize>);

impl Queue {
    /// Adds one more private value.
    pub fn push(&self, k: Key) {
        self.0.lock().unwrap().push_back(k);
    }

    /// How many requests found the queue empty.
    pub fn missed(&self) -> usize {
        self.1.load(Ordering::Relaxed)
    }

    fn pop(&self) -> Option<Key> {
        let k = self.0.lock().unwrap().pop_front();
        if k.is_none() {
            self.1.fetch_add(1, Ordering::Relaxed);
        }
        k
    }
}

/// The real provider, except that `generate_keypair` takes the next value of the queue, as the
/// vector step `ephemeral` says (spec section 10.4). An empty queue is a fault of the interface.
pub struct Fixed {
    inner: Provider,
    queue: Queue,
}

impl Fixed {
    /// A provider with a queue that the test keeps a handle of.
    pub fn new(queue: Queue) -> Self {
        Self {
            inner: Provider::new().expect("a random source"),
            queue,
        }
    }
}

impl Crypto for Fixed {
    fn generate_keypair(&mut self) -> Result<KeyPair, CryptoError> {
        let Some(private) = self.queue.pop() else {
            return Err(CryptoError::Failed);
        };
        Ok(KeyPair {
            private,
            public: Provider::public_key(&private),
        })
    }

    fn dh(&mut self, private: &Key, public: &Key) -> Result<Key, CryptoError> {
        self.inner.dh(private, public)
    }

    fn sha256(&mut self, a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        self.inner.sha256(a, b)
    }

    fn hmac_sha256(&mut self, key: &[u8], a: &[u8], b: &[u8]) -> Result<Key, CryptoError> {
        self.inner.hmac_sha256(key, a, b)
    }

    fn seal(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.inner.seal(key, nonce, aad, buf)
    }

    fn open(
        &mut self,
        key: &Key,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        buf: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        self.inner.open(key, nonce, aad, buf)
    }

    fn equal(&self, a: &[u8], b: &[u8]) -> bool {
        self.inner.equal(a, b)
    }

    fn wipe(&self, buf: &mut [u8]) {
        self.inner.wipe(buf);
    }
}
