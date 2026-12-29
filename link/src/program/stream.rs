//! An open streaming call as the caller sees it.

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::{Mutex, mpsc, oneshot, watch};

use super::LinkError;
use super::cmd::{Cmd, Done};
use super::op::{Body, Op};
use crate::core::Side;
use crate::error::{Error, Status};

/// One streaming call (spec 7.7), untyped. Credit is the back-pressure: [`Stream::send`]
/// waits while the peer has no room, and [`Stream::recv`] gives room back to the peer when
/// it takes an item, so a reader that stops reading stops the writer. The deadline of the
/// method covers the whole stream. Dropping the stream cancels the call if it is open.
///
/// The three shapes are one type: a server stream only receives, a client stream sends,
/// closes and waits for [`Stream::result`], a bidi stream does all of them.
#[must_use = "dropping a stream cancels the call: keep it until the call is done"]
pub struct Stream {
    tx: mpsc::UnboundedSender<Cmd>,
    call_id: u32,
    channel: usize,
    items: Mutex<mpsc::Receiver<Vec<u8>>>,
    fin: watch::Receiver<Option<Done>>,
    sealed: AtomicBool,
}

impl Stream {
    pub(super) fn new(
        tx: mpsc::UnboundedSender<Cmd>,
        call_id: u32,
        channel: usize,
        items: mpsc::Receiver<Vec<u8>>,
        fin: watch::Receiver<Option<Done>>,
    ) -> Self {
        Self {
            tx,
            call_id,
            channel,
            items: Mutex::new(items),
            fin,
            sealed: AtomicBool::new(false),
        }
    }

    async fn submit(
        &self,
        payload: &[u8],
        body: impl FnOnce(oneshot::Sender<Result<(), LinkError>>) -> Body,
    ) -> Result<(), LinkError> {
        let (done, rx) = oneshot::channel();
        let op = Op::new(self.channel, self.call_id, payload.to_vec(), body(done));
        self.tx.send(Cmd::Op(op)).map_err(|_| LinkError::Closed)?;
        match rx.await.map_err(|_| LinkError::Closed)? {
            Err(LinkError::Core(Error::NotFound)) => {
                // The call is over: the status it ended with says why.
                let ended = self.fin.borrow().clone();
                match ended {
                    Some(Err(s)) => Err(LinkError::Status(s)),
                    _ => Err(LinkError::Core(Error::NotFound)),
                }
            }
            r => r,
        }
    }

    /// Sends the next request item, waiting for credit and for a free slot. It fails with
    /// UNSUPPORTED when a stream window is 0 and with INVALID_ARGUMENT after
    /// [`Stream::close_send`]; a call that ended returns its status.
    pub async fn send(&self, payload: &[u8]) -> Result<(), LinkError> {
        if self.sealed.load(Ordering::Acquire) {
            return Err(LinkError::Core(Error::InvalidArgument));
        }
        self.submit(payload, |done| Body::Item { done }).await
    }

    /// Sends the END of the request stream, once, behind the last item. A peer that answered OK
    /// before the end needs none: [`Stream::result`] has the answer.
    pub async fn close_send(&self) -> Result<(), LinkError> {
        if self.sealed.swap(true, Ordering::AcqRel) {
            return Err(LinkError::Core(Error::InvalidArgument));
        }
        match self.submit(&[], |done| Body::End { done }).await {
            Err(LinkError::Core(Error::NotFound)) if self.status() == Some(Ok(())) => Ok(()),
            r => r,
        }
    }

    /// The next reply item and consumes it; `None` at the end of a call that succeeded.
    /// A call that failed returns its status after the items that arrived before it.
    pub async fn recv(&self) -> Result<Option<Vec<u8>>, LinkError> {
        if let Some(item) = self.items.lock().await.recv().await {
            let _ = self.tx.send(Cmd::Consume {
                side: Side::Caller,
                call_id: self.call_id,
            });
            return Ok(Some(item));
        }
        self.result().await.map(|_| None)
    }

    /// Waits for the REPLY and returns its payload: the single response of a call with a
    /// request stream, empty at the end of a reply stream. Another status is an error.
    pub async fn result(&self) -> Result<Vec<u8>, LinkError> {
        let mut fin = self.fin.clone();
        let done = fin
            .wait_for(Option::is_some)
            .await
            .map_err(|_| LinkError::Closed)?
            .clone();
        match done {
            Some(Ok(payload)) => Ok(payload),
            Some(Err(s)) => Err(LinkError::Status(s)),
            None => Err(LinkError::Closed),
        }
    }

    /// Cancels the call if it is open (a CANCEL goes when spec 7.4 says one is needed) and
    /// releases it. Calling it twice, or after the call ended, does nothing.
    pub fn close(&self) {
        if self.fin.borrow().is_none() {
            let _ = self.tx.send(Cmd::Cancel(self.call_id));
        }
    }

    /// How the call ended, if it did: `Ok` is status OK.
    pub fn status(&self) -> Option<Result<(), Status>> {
        self.fin
            .borrow()
            .as_ref()
            .map(|d| d.as_ref().map(|_| ()).map_err(|s| *s))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.close();
    }
}
