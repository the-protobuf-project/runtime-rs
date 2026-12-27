//! Connect and Use: the two ways to start a link on a transport.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use tokio::sync::{broadcast, mpsc, watch};
use tokio::time::Instant;

use super::actor::Actor;
use super::hub::Hub;
use super::registry::Registry;
use super::session::Session;
use super::{Link, LinkError, Snapshot};
use crate::core::{Config, Core, State};
use crate::transport::Transport;

/// Starts a link on `transport` and owns it: `close` closes the transport. It returns
/// when the task runs, not when the session is open (see [`Link::wait_open`]). It needs
/// a tokio runtime.
pub fn connect<T: Transport + 'static>(
    transport: T,
    cfg: Config,
) -> Result<Arc<dyn Link>, LinkError> {
    start(transport, cfg, true)
}

/// Starts a link on a transport made over a resource the program keeps, such as
/// `Udp::using` or `Serial::using`: `close` ends the task and does not call the
/// transport's `close`, so the program's socket or tty stays as it was.
pub fn using<T: Transport + 'static>(
    transport: T,
    cfg: Config,
) -> Result<Arc<dyn Link>, LinkError> {
    start(transport, cfg, false)
}

fn start<T: Transport + 'static>(
    transport: T,
    cfg: Config,
    own: bool,
) -> Result<Arc<dyn Link>, LinkError> {
    let reg = Arc::new(Mutex::new(Registry::default()));
    let (events, _) = broadcast::channel(64);
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| d.subsec_nanos() ^ d.as_secs() as u32);
    let hub = Hub {
        reg: reg.clone(),
        ready: Vec::new(),
        pending: Vec::new(),
        events: events.clone(),
        nonce: seed,
    };
    let core = Core::new(cfg, transport.facts(), hub).map_err(LinkError::Config)?;
    let (tx, rx) = mpsc::unbounded_channel();
    let (state_tx, state) = watch::channel(Snapshot {
        state: State::Closed,
        ended: false,
    });
    let buf = vec![0; core.wire_unit_size()];
    let actor = Actor {
        core,
        t: transport,
        rx,
        weak: tx.downgrade(),
        own,
        start: Instant::now(),
        state: state_tx,
        waiters: HashMap::new(),
        acks: Vec::new(),
        parked: VecDeque::new(),
        buf,
        reg: reg.clone(),
    };
    tokio::spawn(actor.run());
    Ok(Arc::new(Session {
        tx,
        reg,
        state,
        events,
    }))
}
