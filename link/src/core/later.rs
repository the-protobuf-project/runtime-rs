//! Running what a handler queued, as soon as the handler returns.

use super::engine::Core;
use super::events::{Item, Message, Request};
use super::listener::{Command, Listener};
#[cfg(feature = "trace")]
use super::trace::TraceCode;
#[cfg(feature = "trace")]
use super::trcall::handler_ack;
use crate::error::Error;

impl<L: Listener> Core<L> {
    /// Calls `on_message` and runs the commands it queued.
    pub(super) fn run_message(&mut self, m: &Message<'_>) -> Result<(), Error> {
        trace!(self, HandlerBegin, self.tr.cur);
        let r = self.rep.message(m);
        self.run_later();
        trace!(self, HandlerEnd, self.tr.cur.status(handler_ack(&r)));
        r
    }

    /// Calls `on_request` and runs the commands it queued.
    pub(super) fn run_request(&mut self, r: &Request<'_>) -> Result<(), Error> {
        #[cfg(feature = "trace")]
        self.trace_bracket(TraceCode::HandlerBegin, 0);
        let res = self.rep.request(r);
        self.run_later();
        #[cfg(feature = "trace")]
        self.trace_bracket(TraceCode::HandlerEnd, handler_ack(&res));
        res
    }

    /// Calls `on_item` and runs the commands it queued.
    pub(super) fn run_item(&mut self, i: &Item<'_>) -> Result<(), Error> {
        trace!(self, HandlerBegin, self.tr.cur);
        let r = self.rep.item(i);
        self.run_later();
        trace!(self, HandlerEnd, self.tr.cur.status(handler_ack(&r)));
        r
    }

    /// Runs the queued commands in order and tells the listener each result.
    fn run_later(&mut self) {
        while !self.rep.later.cmds.is_empty() {
            let cmds = core::mem::take(&mut self.rep.later.cmds);
            for c in cmds {
                let r = match &c {
                    Command::Reply {
                        call_id,
                        status,
                        payload,
                    } => self.reply_call(*call_id, *status, payload),
                    Command::Publish {
                        channel,
                        id,
                        acknowledged,
                        payload,
                    } => self.publish_impl(*channel, *id, *acknowledged, payload),
                    Command::Cancel { call_id } => self.cancel_call(*call_id),
                    Command::Ping => self.ping_impl(),
                };
                self.rep.l.on_later(&c, r);
            }
        }
    }
}
