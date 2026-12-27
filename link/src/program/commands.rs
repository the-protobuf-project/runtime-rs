//! What the task does with a command of a handle.

use super::actor::Actor;
use super::cmd::Cmd;
use crate::error::Error;
use crate::transport::Transport;

impl<T: Transport> Actor<T> {
    /// Runs a command; a publish or call goes behind the ones that wait if any wait.
    pub(super) fn on_command(&mut self, c: Cmd, now: u64) {
        if !self.parked.is_empty() && matches!(c, Cmd::Publish { .. } | Cmd::Call { .. }) {
            self.parked.push_back(c);
        } else if let Some(c) = self.try_command(c, now) {
            self.parked.push_back(c);
        }
    }

    /// Tries the parked commands again, in order, until one blocks.
    pub(super) fn retry_parked(&mut self, now: u64) {
        while let Some(c) = self.parked.pop_front() {
            let gone = match &c {
                Cmd::Publish { done, .. } => done.is_closed(),
                Cmd::Call { started, .. } => started.is_closed(),
                _ => false,
            };
            if gone {
                continue;
            }
            if let Some(c) = self.try_command(c, now) {
                self.parked.push_front(c);
                break;
            }
        }
    }

    /// Runs a command at once. A publish or call that would block is given back.
    fn try_command(&mut self, c: Cmd, now: u64) -> Option<Cmd> {
        match c {
            Cmd::Publish {
                channel,
                id,
                acknowledged,
                payload,
                done,
            } => match self.core.publish(channel, id, acknowledged, &payload, now) {
                Err(Error::WouldBlock) => {
                    return Some(Cmd::Publish {
                        channel,
                        id,
                        acknowledged,
                        payload,
                        done,
                    });
                }
                Err(e) => drop(done.send(Err(e.into()))),
                Ok(()) if acknowledged => self.acks.push((channel, done)),
                Ok(()) => drop(done.send(Ok(()))),
            },
            Cmd::Call {
                channel,
                id,
                deadline_ms,
                payload,
                started,
                done,
            } => match self.core.call(channel, id, deadline_ms, &payload, now) {
                Err(Error::WouldBlock) => {
                    return Some(Cmd::Call {
                        channel,
                        id,
                        deadline_ms,
                        payload,
                        started,
                        done,
                    });
                }
                Err(e) => drop(started.send(Err(e))),
                Ok(call_id) => {
                    self.waiters.insert(call_id, done);
                    let _ = started.send(Ok(call_id));
                }
            },
            Cmd::Cancel(id) => drop(self.core.cancel(id, now)),
            Cmd::Reply {
                call_id,
                status,
                payload,
            } => {
                let _ = self.core.reply(call_id, status, &payload, now);
            }
            Cmd::Info(tx) => drop(tx.send(self.core.peer())),
            Cmd::Counters(tx) => drop(tx.send(self.core.counters())),
            Cmd::Close(done) => drop(done.send(())),
        }
        None
    }
}
