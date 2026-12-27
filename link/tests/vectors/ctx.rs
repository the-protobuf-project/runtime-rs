//! What the link under test reports: the listener of a run and its record of callbacks.

use std::collections::{HashSet, VecDeque};

use link::core::{
    Command, Completion, Event, EventCode, Item, Later, Listener, LostCause, Message, Request,
};
use link::error::Error;

use crate::lex::show;
use crate::names::ACK_STATUSES;

/// A callback that the core made, recorded in the order it happened. A field the
/// kind does not have is 0.
#[derive(Clone, Debug, Default)]
pub struct Rec {
    pub kind: &'static str,
    pub ch: i64,
    pub id: i64,
    pub call: i64,
    pub deadline: i64,
    pub status: i64,
    pub ack: bool,
    pub payload: Vec<u8>,
    pub ev: Option<Event>,
}

/// The argument of an event as a vector writes it: the name of a cause or of an
/// ACK status, else a decimal number.
pub fn event_arg(e: &Event) -> String {
    let name = match e.code {
        EventCode::Lost => LostCause::from_number(e.arg).map(|c| c.name()),
        EventCode::NotOpen | EventCode::SecurityRefused => ACK_STATUSES
            .get(e.arg as usize)
            .copied()
            .filter(|_| e.arg >= 0),
        _ => None,
    };
    name.map_or_else(|| e.arg.to_string(), str::to_string)
}

impl Rec {
    /// The record in the syntax of a got line, without the word got.
    pub fn render(&self) -> String {
        let p = show(&self.payload);
        match self.kind {
            "message" => format!(
                "message ch={} id={} ack={} payload={p}",
                self.ch,
                self.id,
                u8::from(self.ack)
            ),
            "request" => format!(
                "request ch={} id={} call={} deadline={} payload={p}",
                self.ch, self.id, self.call, self.deadline
            ),
            "item" | "ritem" => format!("{} call={} payload={p}", self.kind, self.call),
            "result" => format!(
                "result call={} status={} payload={p}",
                self.call, self.status
            ),
            _ => {
                let e = self.ev.expect("an event record has its event");
                let mut s = format!("event {} arg={}", e.code.name(), event_arg(&e));
                if e.code == EventCode::StreamFailed {
                    s += &format!(" status={}", e.arg2);
                }
                s
            }
        }
    }
}

/// The listener of the link under test: it records every callback and answers
/// as the case says.
#[derive(Default)]
pub struct Ctx {
    pub recs: VecDeque<Rec>,
    pub nonces: VecDeque<u32>,
    pub ignored: HashSet<String>,
    /// The first failure raised inside a callback.
    pub cb_err: Option<String>,
    pub msg_res: Option<Error>,
    pub req_res: Option<Error>,
    pub item_res: Option<Error>,
    /// What the request handler does first: a reply with this status and payload.
    pub reply: Option<(u32, Vec<u8>)>,
}

fn res(e: Option<Error>) -> Result<(), Error> {
    e.map_or(Ok(()), Err)
}

impl Listener for Ctx {
    fn on_message(&mut self, m: &Message<'_>, _: &mut Later) -> Result<(), Error> {
        self.recs.push_back(Rec {
            kind: "message",
            ch: m.channel as i64,
            id: i64::from(m.id),
            ack: m.acknowledged,
            payload: m.payload.to_vec(),
            ..Rec::default()
        });
        res(self.msg_res)
    }

    fn on_request(&mut self, r: &Request<'_>, later: &mut Later) -> Result<(), Error> {
        self.recs.push_back(Rec {
            kind: "request",
            ch: r.channel as i64,
            id: i64::from(r.id),
            call: i64::from(r.call_id),
            deadline: i64::from(r.deadline_ms),
            payload: r.payload.to_vec(),
            ..Rec::default()
        });
        if let Some((status, payload)) = &self.reply {
            later.reply(r.call_id, *status, payload);
        }
        res(self.req_res)
    }

    fn on_item(&mut self, i: &Item<'_>, _: &mut Later) -> Result<(), Error> {
        self.recs.push_back(Rec {
            kind: if i.reply { "ritem" } else { "item" },
            ch: i.channel as i64,
            call: i64::from(i.call_id),
            payload: i.payload.to_vec(),
            ..Rec::default()
        });
        res(self.item_res)
    }

    fn on_result(&mut self, c: &Completion<'_>) {
        self.recs.push_back(Rec {
            kind: "result",
            call: i64::from(c.call_id),
            ch: c.channel as i64,
            status: i64::from(c.status.0),
            payload: c.payload.to_vec(),
            ..Rec::default()
        });
    }

    fn on_event(&mut self, e: Event) {
        if !self.ignored.contains(e.code.name()) {
            self.recs.push_back(Rec {
                kind: "event",
                ev: Some(e),
                ..Rec::default()
            });
        }
    }

    fn on_later(&mut self, c: &Command, result: Result<(), Error>) {
        if let (Command::Reply { call_id, .. }, Err(e)) = (c, result) {
            let msg = format!(
                "the handler's reply for call {call_id} returned {}",
                e.name()
            );
            self.cb_err.get_or_insert(msg);
        }
    }

    fn nonce(&mut self) -> u32 {
        self.nonces.pop_front().unwrap_or_else(|| {
            let m = "the core asked for a nonce, the queue is empty".to_string();
            self.cb_err.get_or_insert(m);
            1
        })
    }
}
