//! The symmetric state of Noise (sections 5.1 and 5.2) with the cipher state inside it: the
//! hash h, the chaining key ck, the cipher key k (none until the first MixKey) and the counter n.
//! Written from the Noise specification, revision 34.

use alloc::vec::Vec;

use super::crypto::{Crypto, CryptoError, KEY_SIZE, Key};
use super::hkdf::{hkdf, nonce_of};

/// The symmetric state of one handshake.
pub struct Symmetric {
    h: Key,
    ck: Key,
    k: Option<Key>,
    n: u64,
}

impl Symmetric {
    /// InitializeSymmetric(protocol_name): h is the name padded with zeros when it is at most 32
    /// bytes, else its SHA-256; ck = h; no cipher key.
    pub fn new(c: &mut dyn Crypto, name: &[u8]) -> Result<Self, CryptoError> {
        let h = if name.len() <= KEY_SIZE {
            let mut h = [0; KEY_SIZE];
            h[..name.len()].copy_from_slice(name);
            h
        } else {
            c.sha256(name, &[])?
        };
        Ok(Self {
            h,
            ck: h,
            k: None,
            n: 0,
        })
    }

    /// The handshake hash h.
    pub fn hash(&self) -> &Key {
        &self.h
    }

    /// MixHash: h = SHA-256(h || data).
    pub fn mix_hash(&mut self, c: &mut dyn Crypto, data: &[u8]) -> Result<(), CryptoError> {
        self.h = c.sha256(&self.h, data)?;
        Ok(())
    }

    fn set_key(&mut self, c: &mut dyn Crypto, next: Key) {
        if let Some(old) = self.k.as_mut() {
            c.wipe(old);
        }
        (self.k, self.n) = (Some(next), 0);
    }

    /// MixKey: ck and the new cipher key from HKDF(ck, input, 2); n restarts at 0.
    pub fn mix_key(&mut self, c: &mut dyn Crypto, input: &[u8]) -> Result<(), CryptoError> {
        let [ck, k, mut spare] = hkdf(c, &self.ck, input, 2)?;
        c.wipe(&mut spare);
        c.wipe(&mut self.ck);
        self.ck = ck;
        self.set_key(c, k);
        Ok(())
    }

    /// MixKeyAndHash: ck, a value for h and the new cipher key from HKDF(ck, input, 3).
    pub fn mix_key_and_hash(
        &mut self,
        c: &mut dyn Crypto,
        input: &[u8],
    ) -> Result<(), CryptoError> {
        let [ck, mut temp_h, k] = hkdf(c, &self.ck, input, 3)?;
        c.wipe(&mut self.ck);
        self.ck = ck;
        self.set_key(c, k);
        let r = self.mix_hash(c, &temp_h);
        c.wipe(&mut temp_h);
        r
    }

    /// EncryptAndHash: appends the plain text sealed with h as associated data (unchanged when
    /// there is no key yet) to `out`, then MixHash of what was appended.
    pub fn encrypt_and_hash(
        &mut self,
        c: &mut dyn Crypto,
        plain: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), CryptoError> {
        let mut buf = plain.to_vec();
        if let Some(k) = self.k {
            c.seal(&k, &nonce_of(self.n), &self.h, &mut buf)?;
            self.n += 1;
        }
        self.mix_hash(c, &buf)?;
        out.extend_from_slice(&buf);
        Ok(())
    }

    /// DecryptAndHash: the plain text of `cipher`, then MixHash(cipher). A tag that does not
    /// verify is [`CryptoError::Auth`] and changes nothing.
    pub fn decrypt_and_hash(
        &mut self,
        c: &mut dyn Crypto,
        cipher: &[u8],
    ) -> Result<Vec<u8>, CryptoError> {
        let mut buf = cipher.to_vec();
        if let Some(k) = self.k {
            c.open(&k, &nonce_of(self.n), &self.h, &mut buf)?;
            self.n += 1;
        }
        self.mix_hash(c, cipher)?;
        Ok(buf)
    }

    /// Split: the two transport keys from HKDF(ck, empty, 2), the first for the initiator's packets.
    pub fn split(&mut self, c: &mut dyn Crypto) -> Result<(Key, Key), CryptoError> {
        let [k1, k2, mut spare] = hkdf(c, &self.ck, &[], 2)?;
        c.wipe(&mut spare);
        self.clear(c);
        Ok((k1, k2))
    }

    /// Wipes the chaining key and the cipher key.
    pub fn clear(&mut self, c: &mut dyn Crypto) {
        c.wipe(&mut self.ck);
        if let Some(k) = self.k.as_mut() {
            c.wipe(k);
        }
        self.k = None;
    }
}
