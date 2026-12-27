//! What a handle asks of the task.

use tokio::sync::oneshot;

use super::LinkError;
use crate::core::{Counters, PeerInfo};
use crate::error::{Error, Status};

/// How a call ended: the payload of an OK, or the status.
pub(super) type Done = Result<Vec<u8>, Status>;

/// A command for the task that drives the core.
pub(super) enum Cmd {
    Publish {
        channel: usize,
        id: u32,
        acknowledged: bool,
        payload: Vec<u8>,
        done: oneshot::Sender<Result<(), LinkError>>,
    },
    Call {
        channel: usize,
        id: u32,
        deadline_ms: u32,
        payload: Vec<u8>,
        started: oneshot::Sender<Result<u32, Error>>,
        done: oneshot::Sender<Done>,
    },
    Cancel(u32),
    Reply {
        call_id: u32,
        status: u32,
        payload: Vec<u8>,
    },
    Info(oneshot::Sender<PeerInfo>),
    Counters(oneshot::Sender<Counters>),
    Close(oneshot::Sender<()>),
}
