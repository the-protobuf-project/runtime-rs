//! What the task does with a command of a handle.

use super::actor::Actor;
use super::cmd::Cmd;
use crate::transport::Transport;

impl<T: Transport> Actor<T> {
    /// Runs a command. A send goes into the queue, behind the ones that wait; the task
    /// tries the queue after every step.
    pub(super) fn on_command(&mut self, c: Cmd, now: u64) {
        match c {
            Cmd::Op(o) => self.lanes.push(o),
            Cmd::Cancel(id) => self.cancel(id, now),
            Cmd::Consume { side, call_id } => {
                let _ = self.core.consume(side, call_id, 1, now);
            }
            Cmd::Info(tx) => drop(tx.send(self.core.peer())),
            Cmd::Counters(tx) => drop(tx.send(self.core.counters())),
            Cmd::Dump(tx) => drop(tx.send(self.dump())),
            Cmd::Close(done) => drop(done.send(())),
            #[cfg(feature = "trace")]
            Cmd::Trace(edge) => self.trace_edge(edge),
        }
    }

    /// What the task holds, in a few lines: for the report of a stall.
    fn dump(&mut self) -> String {
        let nonzero: String = {
            let c = self.core.counters();
            crate::core::COUNTER_NAMES
                .iter()
                .enumerate()
                .filter_map(|(i, n)| {
                    let v = c.0[i];
                    (v != 0).then(|| format!(" {n}={v}"))
                })
                .collect()
        };
        let hub = self.core.listener();
        let streams = (hub.items.len(), hub.served_items.len());
        format!(
            "state={} waiting={} issued={} served={} acks={} items_in={} items_served={}\ncounters:{nonzero}",
            self.core.state().name(),
            self.lanes.len(),
            self.waiters.len(),
            self.served.len(),
            self.acks.len(),
            streams.0,
            streams.1,
        )
    }
}
