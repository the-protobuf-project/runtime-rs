//! Publish (spec sections 6.7 and 7.3).

use super::Core;
use super::listener::Listener;
use super::txmsg::Owner;
use crate::error::Error;
use crate::wire::{Header, kind};

impl<L: Listener> Core<L> {
    /// Queues a publish.
    pub(super) fn publish_impl(
        &mut self,
        channel: usize,
        id: u32,
        acked: bool,
        payload: &[u8],
    ) -> Result<(), Error> {
        if channel < 1 || channel >= self.lim.channels {
            return Err(Error::InvalidArgument);
        }
        self.reject(Some(id), payload)?;
        if (acked && self.position_taken(channel)) || !self.has_free_tx() {
            self.blocked();
            return Err(Error::WouldBlock);
        }
        let m = self.take_tx().ok_or(Error::WouldBlock)?;
        let msg = &mut self.msgs[m];
        msg.channel = channel as u8;
        msg.kind = kind::PUBLISH;
        msg.acked = acked;
        msg.has_hdr = true;
        msg.hdr = Header {
            id: id as u16,
            ..Header::default()
        };
        if acked {
            msg.owner = Owner::Publish;
        }
        msg.load(payload);
        self.accept(m);
        Ok(())
    }
}
