//! The demultiplexer of a channel connection (protocol 6.5).
//!
//! It is the one session the connection ([`super::conn`]) runs: it reads every
//! frame, hands each to its channel, and starts a call, in a task of its own, for
//! each `open`. It never waits for a call: a message is queued within the credit
//! and the budget the client was given, and what cannot be queued ends that
//! channel and no other. Its only waits are for the connection's reader, for a
//! call to say it is over, and for room to write a refusal.

use super::channel::{self, Conn, Ticket, refusal};
use super::chframes::{self, Op, Refusal};
use super::conn::{Event, Final, Why, Wire};
use super::credit::{CLIENT_CREDIT, Channel, Delivery};
use super::frames::Frame;
use crate::error::Error;
use crate::gateway::Dispatcher;
use crate::gateway::duplex::Outgoing;
use crate::gateway::upgrade;
use crate::route::MethodInfo;
use bytes::Bytes;
use futures_channel::{mpsc, oneshot};
use futures_util::StreamExt;
use futures_util::future::poll_fn;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::watch;
use tokio::time;

/// How the connection ends, decided by the demultiplexer.
#[derive(Debug)]
enum Verdict {
    /// Every call has its status: write what is queued, then Close.
    Close(u16, &'static str),
    /// The client is gone for this reason; the calls are cancelled.
    Gone(Why),
    /// A framing error, or a binary message: Close with no status.
    Protocol(u16, &'static str),
}

/// An open channel, as the demultiplexer knows it.
struct Entry {
    number: u32,
    flow: Arc<Channel>,
    /// Frames for the call. Bounded by the credit the client holds.
    events: mpsc::Sender<Event>,
    /// Tells the call it must end; `None` once it has been told.
    tell: Option<oneshot::Sender<Why>>,
}

impl Entry {
    fn fail(&mut self, why: Why) {
        if let Some(tell) = self.tell.take() {
            let _ = tell.send(why);
        }
    }
}

/// The demultiplexer of one connection.
pub(super) struct Mux<D: Dispatcher> {
    conn: Arc<Conn<D>>,
    incoming: mpsc::Receiver<Event>,
    gone: oneshot::Receiver<Why>,
    out: mpsc::Sender<Outgoing>,
    done: mpsc::UnboundedReceiver<u32>,
    stop: watch::Receiver<bool>,
    /// Open channels by number, which only grows: sorted as they are pushed.
    table: Vec<Entry>,
    /// The largest number opened, refused or not.
    last: u32,
    /// Refusals waiting for room to be written. Bounded: past the limit the
    /// demultiplexer stops reading, so a client that does not read what it is
    /// refused is stopped through TCP.
    pending: VecDeque<Outgoing>,
    shutting: bool,
    /// The most channels open at once (protocol 6.5.6).
    max: usize,
}

impl<D: Dispatcher> Mux<D> {
    pub(super) fn new(
        conn: Arc<Conn<D>>,
        wire: Wire,
        done: mpsc::UnboundedReceiver<u32>,
        stop: watch::Receiver<bool>,
    ) -> Self {
        let max = conn.inner.ws.options().max_channels;
        Self {
            conn,
            incoming: wire.incoming,
            gone: wire.gone,
            out: wire.outgoing,
            done,
            stop,
            table: Vec::new(),
            last: 0,
            pending: VecDeque::new(),
            shutting: false,
            max,
        }
    }

    /// Serves the connection until it is over, and says how it ends.
    pub(super) async fn run(mut self) -> (Final, ()) {
        let fin = match self.demux().await {
            Verdict::Close(code, reason) => Final::Close(code, reason),
            Verdict::Gone(why) => {
                self.end_all(why).await;
                Final::Cancelled
            }
            Verdict::Protocol(code, reason) => {
                self.end_all(Why::Gone).await;
                Final::Protocol(code, reason)
            }
        };
        (fin, ())
    }

    async fn demux(&mut self) -> Verdict {
        let options = self.conn.inner.ws.options();
        let idle = options.idle_timeout;
        let silent = time::sleep(idle);
        tokio::pin!(silent);
        loop {
            if self.shutting && self.table.is_empty() && self.pending.is_empty() {
                return Verdict::Close(1001, "going away");
            }
            let quiet = self.table.is_empty() && self.pending.is_empty() && !self.shutting;
            tokio::select! {
                biased;
                // A call that is over, first: it freed its slot before the
                // client could see its status, and the client may open again.
                done = self.done.next() => {
                    if let Some(number) = done {
                        self.forget(number);
                        if self.table.is_empty() {
                            silent.as_mut().reset(time::Instant::now() + idle);
                        }
                    }
                }
                why = &mut self.gone => return self.lost(why.unwrap_or(Why::Gone)),
                () = Self::stopped(&mut self.stop), if !self.shutting => self.shut(),
                sent = poll_fn(|cx| self.out.poll_ready(cx)), if !self.pending.is_empty() => {
                    match (sent, self.pending.pop_front()) {
                        (Ok(()), Some(frame)) => {
                            let _ = self.out.start_send(frame);
                        }
                        _ => return Verdict::Gone(Why::Gone),
                    }
                }
                event = self.incoming.next(), if self.pending.len() < self.max => match event {
                    Some(event) => {
                        if let Some(verdict) = self.event(event) {
                            return verdict;
                        }
                    }
                    // The reader is done; the connection says why.
                    None => {
                        let why = (&mut self.gone).await.unwrap_or(Why::Gone);
                        return self.lost(why);
                    }
                },
                () = &mut silent, if quiet => return Verdict::Close(1000, "idle timeout"),
            }
        }
    }

    /// The client is gone. A silent one with no call open is no more than an
    /// idle connection (protocol 6.5.5): the close is `1000` whichever timer
    /// noticed first.
    fn lost(&self, why: Why) -> Verdict {
        if why == Why::Idle && self.table.is_empty() && !self.shutting {
            Verdict::Close(1000, "idle timeout")
        } else {
            Verdict::Gone(why)
        }
    }

    async fn stopped(stop: &mut watch::Receiver<bool>) {
        let _ = stop.wait_for(|stop| *stop).await;
    }

    /// Shutdown: every call gets `UNAVAILABLE`, and a new `open` is refused the
    /// same way (protocol 6.5.5).
    fn shut(&mut self) {
        self.shutting = true;
        for entry in &mut self.table {
            entry.fail(Why::Shutdown);
        }
    }

    /// A call is over: its channel needs no more of the table.
    fn forget(&mut self, number: u32) {
        if let Ok(at) = self
            .table
            .binary_search_by_key(&number, |entry| entry.number)
        {
            self.table.remove(at);
        }
    }

    /// Cancels every call and waits until each has run its completion hooks,
    /// so nothing outlives the connection.
    async fn end_all(&mut self, why: Why) {
        for entry in &mut self.table {
            entry.fail(why);
        }
        while !self.table.is_empty() {
            match self.done.next().await {
                Some(number) => self.forget(number),
                None => break,
            }
        }
    }

    fn event(&mut self, event: Event) -> Option<Verdict> {
        let text = match event {
            Event::Text(text) => text,
            Event::Binary(_) => return Some(Verdict::Protocol(1003, "unsupported data")),
            Event::Frame(_) => return None,
        };
        let framing = Verdict::Protocol(1002, "protocol error");
        let Some((number, op)) = chframes::top(&text) else {
            return Some(framing);
        };
        if let Op::Open(raw) = op {
            // A number is used once and only grows.
            if number <= self.last {
                return Some(framing);
            }
            self.last = number;
            self.open(number, raw);
            return None;
        }
        let at = match self
            .table
            .binary_search_by_key(&number, |entry| entry.number)
        {
            Ok(at) if !self.table[at].flow.is_ended() => at,
            // It has its status: what the client sent before it saw it is ignored.
            Ok(_) => return None,
            Err(_) if number > self.last => return Some(framing),
            Err(_) => return None,
        };
        let entry = &mut self.table[at];
        // A call that was told to end takes nothing more.
        entry.tell.as_ref()?;
        match op {
            Op::Message(raw) => {
                let bytes = Bytes::from(text.clone()).slice_ref(raw.as_bytes());
                match entry.flow.deliver(bytes, &mut entry.events) {
                    Delivery::Queued | Delivery::Ended => {}
                    Delivery::NoCredit => entry.fail(Why::CreditExceeded),
                    Delivery::Full => entry.fail(Why::BufferFull),
                }
            }
            // A second `end` is the call's to refuse; with no room left in its
            // queue the client is flooding it, and that ends it too.
            Op::End => {
                if entry.events.try_send(Event::Frame(Frame::End)).is_err() {
                    entry.fail(Why::Malformed);
                }
            }
            Op::Cancel => entry.fail(Why::Cancel),
            Op::Credit(raw) => match chframes::credit(raw) {
                Some(more) => entry.flow.add_credit(more),
                None => entry.fail(Why::Malformed),
            },
            Op::Open(_) => {}
        }
        None
    }

    /// A refusal that needs no call: the status waits for room to be written.
    fn refuse(&mut self, number: u32, err: Error, method: Option<&MethodInfo>) {
        let (frame, _) = refusal(&self.conn.inner, number, Box::new(err), method, None);
        self.pending.push_back(frame);
    }

    fn open(&mut self, number: u32, raw: &str) {
        // Refused before it has a method to name.
        let (domain, label) = (self.conn.inner.domain, "");
        let frame = match chframes::open(raw) {
            Ok(frame) => frame,
            Err(Refusal::Malformed) => {
                return self.refuse(number, Error::malformed_channel_frame(domain, label), None);
            }
            Err(Refusal::Forbidden(name)) => {
                return self.refuse(
                    number,
                    Error::metadata_not_allowed(&name, domain, label),
                    None,
                );
            }
        };
        if self.shutting {
            return self.refuse(number, Error::shutting_down(domain, label), None);
        }
        // A path that reaches no method takes no slot.
        let routed = match upgrade::route(&self.conn.inner, frame.uri.path()) {
            Ok(routed) => routed,
            Err((err, method)) => return self.refuse(number, err, method),
        };
        if self.conn.slots.load(Ordering::Acquire) >= self.max {
            return self.refuse(number, Error::too_many_channels(domain, label), None);
        }
        let flow = Arc::new(Channel::new(
            number,
            frame.credit,
            Arc::clone(&self.conn.budget),
        ));
        let (events, incoming) = mpsc::channel(CLIENT_CREDIT as usize + 2);
        let (tell, gone) = oneshot::channel();
        let wire = Wire {
            incoming,
            outgoing: self.out.clone(),
            gone,
        };
        let ticket = Ticket::new(&self.conn, number);
        tokio::spawn(channel::run(
            Arc::clone(&self.conn),
            frame,
            routed,
            Instant::now(),
            Arc::clone(&flow),
            wire,
            ticket,
        ));
        self.table.push(Entry {
            number,
            flow,
            events,
            tell: Some(tell),
        });
    }
}
