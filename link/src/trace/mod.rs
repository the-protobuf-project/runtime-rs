//! What a program does with the events of a link: the recorder, which folds the stream of one end
//! into one record for each call and each publish (feature `trace`, hosted).
//!
//! The recorder allocates, so it is not part of the core. It is the fold that
//! `docs/tracing-adapters.md` section 4 describes; the join of the two ends' records is by
//! [`CallRecord::key`].

mod record;
mod recorder;
mod ring;

pub use record::{CallKey, CallRecord, Moment, RecordKind};
pub use recorder::Recorder;
pub use ring::{Entry, Ring};
