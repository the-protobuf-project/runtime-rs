//! Where the methods of the service are on a link.

use link::core::Config;
use link::program::{Method, Topic};

use crate::tpp::link_table;
use crate::tpp::updates::v1::updates_link as service;

/// Where the methods of the updates service are on a link: ids, channels and default deadlines.
/// The default is the table of a link that carries this service alone. A product whose own service
/// shares the link has other numbers: fill a table from the constants of its generated code and
/// give it to [`Host::with_table`](crate::Host::with_table).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(missing_docs)] // each is the method of the same name
pub struct Table {
    pub inspect: Method,
    pub offer: Method,
    pub upload: Method,
    pub apply: Method,
    pub confirm: Method,
    pub revert: Method,
    pub cancel: Method,
    pub history: Method,
    pub progress: Topic,
    pub event: Topic,
}

impl Default for Table {
    fn default() -> Self {
        Self {
            inspect: service::INSPECT_UPDATE_STATUS_METHOD,
            offer: service::OFFER_UPDATE_METHOD,
            upload: service::UPLOAD_IMAGE_METHOD,
            apply: service::APPLY_UPDATE_METHOD,
            confirm: service::CONFIRM_UPDATE_METHOD,
            revert: service::REVERT_UPDATE_METHOD,
            cancel: service::CANCEL_UPDATE_METHOD,
            history: service::REPLAY_UPDATE_ATTEMPTS_METHOD,
            progress: service::PUBLISH_UPDATE_PROGRESS_TOPIC,
            event: service::PUBLISH_UPDATE_EVENT_TOPIC,
        }
    }
}

/// `base` with what the updates service needs: its channels, message size, names, streaming and the
/// protobuf codec. Make the link with it, unless the product has a table of its own.
pub fn config(base: Config) -> Config {
    link_table::config(base)
}
