//! What each step does to the core.

use crate::names::handler_result;
use crate::run::{Run, expect};
use crate::steps::Op;

impl Run {
    /// Runs one step; the error says what did not hold.
    pub fn exec(&mut self, op: &Op) -> Result<(), String> {
        let now = self.now;
        let c = &mut self.core;
        match op {
            Op::Now(ms) => {
                self.advance(*ms)?;
                expect("now", "OK", self.core.tick(self.now))
            }
            Op::Clock(ms) => self.advance(*ms),
            Op::Up(n) => expect("up", "OK", c.transport_up(*n, now)),
            Op::Down => expect("down", "OK", c.transport_down(now)),
            Op::SetMtu(n) => expect("set_mtu", "OK", c.set_mtu(*n, now)),
            Op::Nonce(n) => {
                self.ctx().nonces.push_back(*n);
                Ok(())
            }
            Op::Rx(b) => expect("rx", "OK", c.receive(b, now)),
            Op::Tx(want) => self.tx(want),
            Op::Ephemeral(k) => {
                self.prot.push(*k);
                Ok(())
            }
            Op::SendCounter(n) => crate::secrun::send_counter(&mut self.core, *n),
            Op::Got { kind, name, want } => self.got(kind, name, want),
            Op::State(s) => match c.state().name() {
                got if got == s => Ok(()),
                got => Err(format!("state: expected {s}, got {got}")),
            },
            Op::Count(ws) => self.count(ws),
            Op::Deadline(d) => self.deadline(*d),
            Op::OnMessage(r) => {
                self.ctx().msg_res = handler_result(r);
                Ok(())
            }
            Op::OnItem(r) => {
                self.ctx().item_res = handler_result(r);
                Ok(())
            }
            Op::OnRequest { reply, want } => {
                let x = self.ctx();
                (x.req_res, x.reply) = (handler_result(want), reply.clone());
                Ok(())
            }
            _ => self.exec_app(op),
        }
    }

    fn exec_app(&mut self, op: &Op) -> Result<(), String> {
        let (c, now) = (&mut self.core, self.now);
        match op {
            Op::Publish {
                ch,
                id,
                ack,
                payload,
                want,
            } => expect("publish", want, c.publish(*ch, *id, *ack, payload, now)),
            Op::Call {
                ch,
                id,
                deadline,
                payload,
                want,
                want_call,
            } => {
                let r = c.call(*ch, *id, *deadline, payload, now);
                expect("call", want, r.map(|_| ()))?;
                match (r, want_call) {
                    (Ok(got), Some(w)) if got != *w => {
                        Err(format!("call: expected call id {w}, got {got}"))
                    }
                    _ => Ok(()),
                }
            }
            Op::Cancel { call, want } => expect("cancel", want, c.cancel(*call, now)),
            Op::Reply {
                call,
                status,
                payload,
                want,
            } => expect("reply", want, c.reply(*call, *status, payload, now)),
            Op::Ping { want } => expect("ping", want, c.ping(now)),
            Op::Close { reason, want } => expect("close", want, c.close(*reason, now)),
            Op::Item {
                call,
                payload,
                want,
            } => expect("item", want, c.item(*call, payload, now)),
            Op::End { call, want } => expect("end", want, c.end(*call, now)),
            Op::RItem {
                call,
                payload,
                want,
            } => expect("ritem", want, c.ritem(*call, payload, now)),
            Op::Consume {
                side,
                call,
                n,
                want,
            } => expect("consume", want, c.consume(*side, *call, *n, now)),
            _ => unreachable!("handled by exec"),
        }
    }
}
