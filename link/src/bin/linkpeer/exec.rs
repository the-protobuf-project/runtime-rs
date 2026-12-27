//! Running a command on a core: the part the two profiles share.

use link::core::{Core, Counter, Side};
use link::error::Error;

use crate::cmd::Cmd;
use crate::peer::Peer;
use crate::words::hex;

/// The C result of a call: 0, or the negative code of an error.
pub fn rc(r: Result<(), Error>) -> i32 {
    r.map_or_else(|e| e.code(), |()| 0)
}

const ORDER: [Counter; 10] = [
    Counter::PacketsIn,
    Counter::PacketsOut,
    Counter::Retransmits,
    Counter::SessionsOpened,
    Counter::SessionsLost,
    Counter::WouldBlock,
    Counter::CallsExpired,
    Counter::HandlerBadResult,
    Counter::RefusedBusy,
    Counter::NoSlot,
];

/// The `counters` line: the ten counters of the protocol, in its order.
pub fn counters_line(c: &Core<Peer>) -> String {
    let c = c.counters();
    let v: Vec<String> = ORDER.iter().map(|k| c.get(*k).to_string()).collect();
    format!("counters {}", v.join(" "))
}

/// Runs a command that calls the core and remembers what its tags need. A tag that names no
/// open call is `NOT_FOUND` (-10). Not for the commands that build, poll or end the process.
pub fn call(core: &mut Core<Peer>, c: Cmd) -> i32 {
    let open = |core: &mut Core<Peer>, tag: u64| core.listener().by_tag.get(&tag).copied();
    let nf = Error::NotFound.code();
    match c {
        Cmd::Rx(t, d) => rc(core.receive(&d, t)),
        Cmd::Tick(t) => rc(core.tick(t)),
        Cmd::SetMtu(t, n) => rc(core.set_mtu(n, t)),
        Cmd::Publish {
            t,
            ch,
            id,
            ack,
            tag,
            data,
        } => {
            let r = core.publish(ch, id, ack, &data, t);
            if r.is_ok() && ack {
                core.listener().pubs.entry(ch).or_default().push_back(tag);
            }
            rc(r)
        }
        Cmd::Call {
            t,
            ch,
            id,
            dl,
            tag,
            data,
        } => match core.call(ch, id, dl, &data, t) {
            Ok(call) => {
                let l = core.listener();
                l.calls.insert(call, tag);
                l.by_tag.insert(tag, call);
                0
            }
            Err(e) => e.code(),
        },
        Cmd::Cancel(t, tag) => open(core, tag).map_or(nf, |id| rc(core.cancel(id, t))),
        Cmd::Reply {
            t,
            call,
            status,
            data,
        } => rc(core.reply(call, status, &data, t)),
        Cmd::Ping(t, tag) => {
            let r = core.ping(t);
            if r.is_ok() {
                core.listener().pings.push_back(tag);
            }
            rc(r)
        }
        Cmd::Item { t, tag, data } => open(core, tag).map_or(nf, |id| rc(core.item(id, &data, t))),
        Cmd::End(t, tag) => open(core, tag).map_or(nf, |id| rc(core.end(id, t))),
        Cmd::RItem { t, call, data } => rc(core.ritem(call, &data, t)),
        Cmd::Consume { t, callee, r, n } => {
            let id = if callee {
                Some(r as u32)
            } else {
                open(core, r)
            };
            let side = if callee { Side::Callee } else { Side::Caller };
            id.map_or(nf, |id| rc(core.consume(side, id, n, t)))
        }
        _ => 0,
    }
}

/// The units of one poll: `unit HEX` or `none`, and the result code of a failed poll.
pub fn poll(core: &mut Core<Peer>, buf: &mut [u8], t: u64) -> (String, i32) {
    match core.poll_send(buf, t) {
        Ok(Some(n)) => (format!("unit {}", hex(&buf[..n])), 0),
        Ok(None) => ("none".into(), 0),
        Err(e) => ("none".into(), e.code()),
    }
}
