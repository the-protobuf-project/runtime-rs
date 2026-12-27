//! The HKDF of Noise (section 4.3), built from the HMAC of the crypto interface, and the nonce
//! of ChaCha20-Poly1305 in Noise (section 12.3).

use super::crypto::{Crypto, CryptoError, KEY_SIZE, Key, NONCE_SIZE};

/// The 96-bit nonce of Noise (section 12.3): 4 zero bytes, then `counter` as 64 bits, little endian.
/// A SEALED packet's nonce has the packet counter in the low 32 bits (spec section 3.7).
pub const fn nonce_of(counter: u64) -> [u8; NONCE_SIZE] {
    let c = counter.to_le_bytes();
    [0, 0, 0, 0, c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]
}

fn derive(
    c: &mut dyn Crypto,
    ck: &Key,
    input: &[u8],
    temp: &mut Key,
    out: &mut [Key; 3],
    n: usize,
) -> Result<(), CryptoError> {
    *temp = c.hmac_sha256(ck, input, &[])?;
    for i in 0..n {
        let prev = if i == 0 { [0; KEY_SIZE] } else { out[i - 1] };
        let shown = if i == 0 { &prev[..0] } else { &prev[..] };
        out[i] = c.hmac_sha256(temp, shown, &[i as u8 + 1])?;
    }
    Ok(())
}

/// HKDF(chaining_key, input, n) of Noise section 4.3 with `n` of 2 or 3: the first `n` outputs
/// of 32 bytes; the rest are zero. The temporary key is wiped; the outputs are the caller's to wipe.
pub fn hkdf(c: &mut dyn Crypto, ck: &Key, input: &[u8], n: usize) -> Result<[Key; 3], CryptoError> {
    debug_assert!((2..=3).contains(&n), "Noise takes two or three outputs");
    let (mut temp, mut out) = ([0; KEY_SIZE], [[0; KEY_SIZE]; 3]);
    let r = derive(c, ck, input, &mut temp, &mut out, n);
    c.wipe(&mut temp);
    if r.is_err() {
        out.iter_mut().for_each(|o| c.wipe(o));
    }
    r.map(|()| out)
}
