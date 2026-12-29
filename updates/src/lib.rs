//! Sends firmware to a device over a [`link`], and keeps the record of how it went.
//!
//! A device takes an image only with a signature that it trusts. It restarts into the new image
//! on trial and keeps it when it is confirmed; otherwise the old image runs again.
//!
//! - [`Signed`] and [`Release`]: a [`Manifest`], its signature, and the image that belongs to it.
//! - [`Host`]: the updater's side of one link. [`connect`] takes a transport and owns the link,
//!   [`using`] borrows a link that exists. [`Host::run`] does a whole update, and with the same
//!   attempt id it goes on where an earlier run stopped.
//! - [`Attempt`]: the record, which a recorder gets at each change.
//! - [`rollout`]: which devices are offered a release, and when.
//!
//! **The signing scheme needs an independent review before a product relies on it.**

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod attempt;
mod calls;
mod error;
mod host;
mod image;
mod manifest;
mod notice;
mod number;
mod options;
mod reason;
mod release;
pub mod rollout;
mod run;
mod state;
mod status;
mod steps;
mod table;
pub mod tpp;
mod upload;
mod version;

pub use attempt::{Attempt, CallError};
pub use error::Error;
pub use host::{Host, connect, connect_with, using};
pub use image::{Image, digest};
pub use manifest::{Algorithm, MANIFEST_SIZE, Manifest, SIGNATURE_SIZE};
pub use notice::{Notice, Notices};
pub use options::{RunOptions, Trial};
pub use reason::Reason;
pub use release::{Ed25519Key, Release, Signed, new_attempt_id};
pub use state::{Decision, Outcome, State};
pub use status::{AttemptStatus, Capabilities, Device, Reply, Status};
pub use table::{Table, config};
pub use version::Version;

/// The README's snippets, compiled as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
