//! What can go wrong apart from the outcome of an update.

use link::program::LinkError;

/// Why a call of this crate failed. How an update ended is an [`Outcome`](crate::Outcome) and not an error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The link refused or ended the call; a status of the device is `LinkError::Status`.
    #[error("updates: {0}")]
    Link(#[from] LinkError),
    /// An argument that no device takes.
    #[error("updates: {0}")]
    InvalidArgument(&'static str),
    /// A second [`Host::run`](crate::Host::run) while the first goes on.
    #[error("updates: a run goes on already")]
    Running,
    /// The device knows this attempt id with another manifest: use a new id.
    #[error("updates: the device knows attempt {0} with another manifest: use a new id")]
    OtherManifest(u32),
    /// Bytes that are not a manifest this version can read.
    #[error("updates: not a manifest: {0}")]
    BadManifest(&'static str),
    /// The signature does not fit the manifest.
    #[error("updates: the signature does not fit the manifest")]
    BadSignature,
    /// Only Ed25519 is supported.
    #[error("updates: only Ed25519 is supported")]
    Algorithm,
    /// Bytes that are not an Ed25519 key.
    #[error("updates: not an Ed25519 key")]
    BadKey,
    /// The image is not the one of the manifest.
    #[error("updates: the image is not the one of the manifest: {0}")]
    ImageMismatch(&'static str),
    /// The image could not be read.
    #[error("updates: read the image: {0}")]
    Image(#[from] std::io::Error),
}
