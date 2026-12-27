//! The commands that wait for the link in the real-time profile: per channel in order, the
//! pings apart, and what ends them after a close or a cancel.

use std::collections::VecDeque;

use link::error::Error;

use crate::cmd::Cmd;
use crate::exec::call;
use crate::rt::{Rt, say};

impl Rt {
    /// Ends a command that waits (or arrives) after a close.
    pub(crate) fn end_closed(c: &Cmd) {
        match c {
            Cmd::Publish { ack: true, tag, .. } | Cmd::Ping(_, tag) => {
                say(&format!("done {tag} 14"))
            }
            Cmd::Publish { tag, .. } => say(&format!("refused {tag} -6")),
            Cmd::Call { tag, .. } => say(&format!("result {tag} 14 -")),
            _ => {}
        }
    }

    /// Offers one command to the link; it is given back when the link cannot take it yet.
    fn offer(&mut self, c: Cmd) -> Option<Cmd> {
        if self.closed {
            Self::end_closed(&c);
            return None;
        }
        let now = self.now();
        let (tag, ack, is_publish) = match &c {
            Cmd::Publish { tag, ack, .. } => (*tag, *ack, true),
            Cmd::Call { tag, .. } | Cmd::Ping(_, tag) => (*tag, true, false),
            _ => return None,
        };
        let mut fixed = c.clone();
        if let Cmd::Publish { t, .. } | Cmd::Call { t, .. } | Cmd::Ping(t, _) = &mut fixed {
            *t = now;
        }
        let code = call(&mut self.core, fixed);
        match code {
            0 if is_publish && !ack => say(&format!("sent {tag}")),
            0 => {}
            c2 if c2 == Error::WouldBlock.code() || c2 == Error::NotOpen.code() => return Some(c),
            other => say(&format!("refused {tag} {other}")),
        }
        None
    }

    /// Offers the waiting commands again, in order: per channel, and the pings apart.
    pub(crate) fn retry(&mut self) {
        let chans: Vec<usize> = self.queues.keys().copied().collect();
        for ch in chans {
            while let Some(c) = self.queues.get_mut(&ch).and_then(VecDeque::pop_front) {
                if let Some(c) = self.offer(c) {
                    self.queues.entry(ch).or_default().push_front(c);
                    break;
                }
            }
        }
        while let Some(c) = self.pings.pop_front() {
            if let Some(c) = self.offer(c) {
                self.pings.push_front(c);
                break;
            }
        }
    }

    /// Cancels an open call, or ends one that still waits for the link.
    pub(crate) fn cancel(&mut self, tag: u64) {
        let now = self.now();
        if self.core.listener().by_tag.contains_key(&tag) {
            let _ = call(&mut self.core, Cmd::Cancel(now, tag));
            return;
        }
        for q in self.queues.values_mut() {
            if let Some(i) = q
                .iter()
                .position(|c| matches!(c, Cmd::Call { tag: t, .. } if *t == tag))
            {
                q.remove(i);
                say(&format!("result {tag} 1 -"));
            }
        }
    }
}
