//! The manifest: what a release is and which devices may take it.

use crate::{Error, Version};

/// The size of a manifest in bytes.
pub const MANIFEST_SIZE: usize = 108;
/// The size of a signature in bytes.
pub const SIGNATURE_SIZE: usize = 64;

/// Begins every manifest. It is signed too, so that a signature over another kind of message is never one over a manifest.
const MAGIC: &[u8; 8] = b"TPPUMNF1";
/// The one layout, and the one digest algorithm.
const LAYOUT: u8 = 1;
const SHA256: u8 = 1;

/// The signature algorithm that a manifest names. This crate signs and checks Ed25519 alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Algorithm(pub u8);

impl Algorithm {
    /// Ed25519.
    pub const ED25519: Self = Self(1);
    /// ECDSA with the curve P-256.
    pub const ECDSA_P256: Self = Self(2);
}

impl Default for Algorithm {
    fn default() -> Self {
        Self::ED25519
    }
}

/// What a release is and which devices may take it. 108 bytes of it are signed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    /// The signature algorithm.
    pub algorithm: Algorithm,
    /// The image index: 0.
    pub target: u8,
    /// The size of the image in bytes.
    pub image_size: u32,
    /// SHA-256 of the image.
    pub image_digest: [u8; 32],
    /// The version of the image.
    pub version: Version,
    /// The device must run at least this; zero is no minimum.
    pub min_version: Version,
    /// A counter that only rises: a device refuses a lower one than it has confirmed.
    pub security_version: u32,
    /// Bit n: hardware revision n may take the image.
    pub hardware: u32,
    /// The product id of the device.
    pub product: [u8; 16],
    /// Zero: every device of the product; else the audience id of the device.
    pub audience: [u8; 16],
}

impl Manifest {
    /// The 108 bytes that are signed.
    pub fn encode(&self) -> [u8; MANIFEST_SIZE] {
        let mut b = [0; MANIFEST_SIZE]; // the last four are flags: none in this layout
        b[..8].copy_from_slice(MAGIC);
        b[8..12].copy_from_slice(&[LAYOUT, SHA256, self.algorithm.0, self.target]);
        b[12..16].copy_from_slice(&self.image_size.to_le_bytes());
        b[16..48].copy_from_slice(&self.image_digest);
        b[48..56].copy_from_slice(&self.version.bytes());
        b[56..64].copy_from_slice(&self.min_version.bytes());
        b[64..68].copy_from_slice(&self.security_version.to_le_bytes());
        b[68..72].copy_from_slice(&self.hardware.to_le_bytes());
        b[72..88].copy_from_slice(&self.product);
        b[88..104].copy_from_slice(&self.audience);
        b
    }

    /// Reads the 108 bytes of a manifest; [`Error::BadManifest`] for bytes that no device would take as one.
    pub fn decode(b: &[u8]) -> Result<Self, Error> {
        let b: &[u8; MANIFEST_SIZE] = b
            .try_into()
            .map_err(|_| Error::BadManifest("not 108 bytes"))?;
        let u32_at = |at| u32::from_le_bytes(part(b, at));
        let m = Self {
            algorithm: Algorithm(b[10]),
            target: b[11],
            image_size: u32_at(12),
            image_digest: part(b, 16),
            version: Version::from_bytes(part(b, 48)),
            min_version: Version::from_bytes(part(b, 56)),
            security_version: u32_at(64),
            hardware: u32_at(68),
            product: part(b, 72),
            audience: part(b, 88),
        };
        let bad = if &b[..8] != MAGIC {
            "wrong first bytes"
        } else if b[8] != LAYOUT {
            "an unknown layout"
        } else if b[9] != SHA256 {
            "an unknown digest algorithm"
        } else if u32_at(104) != 0 {
            "unknown flags"
        } else if m.image_size == 0 {
            "an image of 0 bytes"
        } else {
            return Ok(m);
        };
        Err(Error::BadManifest(bad))
    }
}

/// The N bytes of `b` from `at`.
fn part<const N: usize>(b: &[u8; MANIFEST_SIZE], at: usize) -> [u8; N] {
    std::array::from_fn(|i| b[at + i])
}
