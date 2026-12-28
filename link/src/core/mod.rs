//! The core: the state machine of spec sections 3 to 8 and 14.
//!
//! It holds all the state of one link and does nothing else: no clock, no thread,
//! no I/O. The caller drives it with three entry points: [`Core::receive`] for the
//! bytes that arrived, [`Core::tick`] for the time that passed and
//! [`Core::poll_send`] for the units to send, each with the time in milliseconds.
//! What the core finds out reaches the application through its [`Listener`].
//!
//! The calls of the application ([`Core::publish`], [`Core::call`], and so on) and the
//! entry points run the timers that are due first, then their work, then the
//! callbacks, before they return.

#[macro_use]
mod tr;
mod acks;
mod admit;
mod besend;
mod binding;
mod callend;
mod callfinish;
mod callissue;
mod callqueue;
mod calls;
mod callserve;
mod callstream;
mod chan;
mod config;
mod control;
mod counter;
mod counters;
mod cut;
mod engine;
mod entry;
mod events;
mod hello;
mod later;
mod limits;
mod listener;
mod nonce;
mod owners;
mod publish;
mod query;
mod receiver;
mod report;
mod rx;
mod rxack;
mod rxbe;
mod rxstate;
mod security;
mod sender;
mod senderbusy;
mod senderend;
mod session;
mod setup;
mod slots;
mod status;
mod stream;
mod streamrx;
mod times;
#[cfg(feature = "trace")]
pub mod trace;
#[cfg(feature = "trace")]
mod trcall;
#[cfg(feature = "trace")]
mod trfields;
#[cfg(feature = "trace")]
mod trpkt;
mod tx;
mod txmsg;
mod types;

pub use config::{Config, ConfigError, Facts};
pub use counter::{COUNTER_NAMES, Counter, NUM_COUNTERS};
pub use counters::Counters;
pub use engine::Core;
pub use events::{Completion, Event, EventCode, Item, Message, Request};
pub use listener::{Command, Later, Listener};
pub use security::noise;
pub use security::{
    Crypto, CryptoError, KEY_SIZE, Key, KeyLookup, KeyPair, NONCE_SIZE, SECURITY_COUNTER_NAMES,
    Security, SecurityCounter, SecurityError, TAG_SIZE,
};
#[cfg(feature = "trace")]
pub use trace::{TRACE_VERSION, TraceCode, TraceEvent, TraceMask};
pub use types::{LostCause, PeerInfo, Side, State};
