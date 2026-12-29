//! The updater's side of one link.

use std::sync::Arc;

use link::core::Config;
use link::program::{self, Link, LinkError, Options};
use link::transport::Transport;
use tokio::sync::Mutex;

use crate::{Attempt, Table, config};

/// What gets the record of an attempt at each change.
pub(crate) type Recorder = Box<dyn Fn(&Attempt) + Send + Sync>;

/// Updates the device at the other end of one link. Its calls may be made from any task; one
/// [`Host::run`] goes on at a time.
pub struct Host {
    pub(crate) link: Arc<dyn Link>,
    pub(crate) table: Table,
    pub(crate) record: Recorder,
    pub(crate) running: Mutex<()>,
    owned: bool,
}

/// Starts a link on `transport` with the [`config`] of the updates service, and returns a host that
/// owns it: [`Host::close`] closes it. It needs a tokio runtime.
pub fn connect<T: Transport + 'static>(transport: T, base: Config) -> Result<Host, LinkError> {
    connect_with(transport, base, Options::new())
}

/// As [`connect`], with the options of the link, such as its protection.
pub fn connect_with<T: Transport + 'static>(
    transport: T,
    base: Config,
    options: Options,
) -> Result<Host, LinkError> {
    let mut h = using(program::connect_with(transport, config(base), options)?);
    h.owned = true;
    Ok(h)
}

/// Returns a host over `link`, which it borrows: [`Host::close`] leaves it open. Make the link with
/// [`config`], or with the table of the product and [`Host::with_table`].
pub fn using(link: Arc<dyn Link>) -> Host {
    Host {
        link,
        table: Table::default(),
        record: Box::new(|_| {}),
        running: Mutex::new(()),
        owned: false,
    }
}

impl Host {
    /// Gives the table of a product whose own service shares the link.
    #[must_use]
    pub fn with_table(mut self, table: Table) -> Self {
        self.table = table;
        self
    }

    /// Gives the function that gets the record of an attempt at each change: store it, and an
    /// attempt can be followed and taken up again after a restart of this program. [`Host::run`]
    /// waits for it.
    #[must_use]
    pub fn with_recorder(mut self, record: impl Fn(&Attempt) + Send + Sync + 'static) -> Self {
        self.record = Box::new(record);
        self
    }

    /// Closes the link when [`connect`] opened it. An attempt on the device stays as it is.
    pub async fn close(&self) -> Result<(), LinkError> {
        if self.owned {
            self.link.close().await?;
        }
        Ok(())
    }
}
