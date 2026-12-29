//! A signed manifest, and the image that belongs to it.

use std::fmt;
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex};

use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};

use crate::image::{FileImage, Image, digest_of};
use crate::{Algorithm, Error, MANIFEST_SIZE, Manifest, SIGNATURE_SIZE};

/// An Ed25519 private key. Whoever has it can put any program on the devices that trust it.
pub struct Ed25519Key(Ed25519KeyPair);

impl Ed25519Key {
    /// Reads a key in PKCS #8, in DER.
    pub fn from_pkcs8(der: &[u8]) -> Result<Self, Error> {
        Ed25519KeyPair::from_pkcs8_maybe_unchecked(der)
            .map(Self)
            .map_err(|_| Error::BadKey)
    }

    /// Makes the key of a 32 byte seed.
    pub fn from_seed(seed: &[u8; 32]) -> Result<Self, Error> {
        Ed25519KeyPair::from_seed_unchecked(seed)
            .map(Self)
            .map_err(|_| Error::BadKey)
    }

    /// The public key, for the devices.
    pub fn public(&self) -> [u8; 32] {
        std::array::from_fn(|i| self.0.public_key().as_ref()[i])
    }
}

impl fmt::Debug for Ed25519Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Ed25519Key")
    }
}

/// A manifest as it travels: the signed bytes, never encoded again, the signature, and the id of
/// the key that the device looks up. With a key in a key service, sign [`Manifest::encode`] there and
/// fill the three fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Signed {
    /// The signed bytes.
    pub body: [u8; MANIFEST_SIZE],
    /// The number by which devices know the public key.
    pub key_id: u32,
    /// The signature.
    pub signature: [u8; SIGNATURE_SIZE],
}

impl Signed {
    /// Signs `manifest`. `key_id` is the number by which devices know the public key.
    pub fn sign(manifest: &Manifest, key_id: u32, key: &Ed25519Key) -> Result<Self, Error> {
        let body = manifest.encode();
        if Manifest::decode(&body)?.algorithm != Algorithm::ED25519 {
            return Err(Error::Algorithm);
        }
        let sig = key.0.sign(&body);
        Ok(Self {
            body,
            key_id,
            signature: std::array::from_fn(|i| sig.as_ref()[i]),
        })
    }

    /// Checks the signature as a device does. A program that has the public key finds a wrong
    /// release here, before it reaches a device.
    pub fn verify(&self, public: &[u8; 32]) -> Result<(), Error> {
        if Manifest::decode(&self.body)?.algorithm != Algorithm::ED25519 {
            return Err(Error::Algorithm);
        }
        UnparsedPublicKey::new(&ED25519, public)
            .verify(&self.body, &self.signature)
            .map_err(|_| Error::BadSignature)
    }

    /// The file of a signed manifest, 176 bytes: the key id, little endian, the manifest and the signature.
    pub fn to_bytes(&self) -> Vec<u8> {
        [&self.key_id.to_le_bytes()[..], &self.body, &self.signature].concat()
    }

    /// Reads what [`Signed::to_bytes`] wrote. It does not check the signature.
    pub fn from_bytes(b: &[u8]) -> Result<Self, Error> {
        const BAD: Error = Error::BadManifest("a file of another size than 176 bytes");
        let (id, rest) = b.split_first_chunk().ok_or(BAD)?;
        let (body, sig) = rest.split_first_chunk().ok_or(BAD)?;
        Ok(Self {
            body: *body,
            key_id: u32::from_le_bytes(*id),
            signature: sig.try_into().map_err(|_| BAD)?,
        })
    }
}

/// An image with its signed manifest, checked against each other. A clone shares the image.
#[derive(Clone)]
pub struct Release {
    pub(crate) manifest: Manifest,
    pub(crate) signed: Signed,
    pub(crate) image: Arc<dyn Image>,
}

impl Release {
    /// Reads the image once and compares its size and digest with the manifest:
    /// [`Error::ImageMismatch`] when they differ. It is read again while it is sent.
    pub fn new(signed: Signed, image: impl Image + 'static, size: u64) -> Result<Self, Error> {
        let manifest = Manifest::decode(&signed.body)?;
        if size != u64::from(manifest.image_size) {
            return Err(Error::ImageMismatch("another size"));
        }
        if digest_of(&image, manifest.image_size)? != manifest.image_digest {
            return Err(Error::ImageMismatch("another digest"));
        }
        Ok(Self {
            manifest,
            signed,
            image: Arc::new(image),
        })
    }

    /// The same for an image in a file, which must not change while it is sent.
    pub fn open(signed: Signed, path: impl AsRef<Path>) -> Result<Self, Error> {
        let f = File::open(path)?;
        let size = f.metadata()?.len();
        Self::new(signed, FileImage(Mutex::new(f)), size)
    }

    /// The manifest of the release.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }
}

impl fmt::Debug for Release {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Release")
            .field("manifest", &self.manifest)
            .finish_non_exhaustive()
    }
}

/// Draws a random attempt id, never 0.
///
/// # Panics
///
/// When the system gives no random numbers.
pub fn new_attempt_id() -> u32 {
    let mut b = [0; 4];
    loop {
        SystemRandom::new()
            .fill(&mut b)
            .expect("the system gives random numbers");
        if b != [0; 4] {
            return u32::from_le_bytes(b);
        }
    }
}
