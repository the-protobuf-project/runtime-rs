//! The flow control of one channel, and the memory budget of the connection
//! (protocol 6.5.4).
//!
//! The channels share one TCP connection, so the gateway cannot stop reading for
//! a slow one. Each side instead sends only while it holds credit, and the
//! gateway bounds what it has received and no handler has taken yet.

use super::conn::Event;
use super::frames::Frame;
use crate::gateway::duplex::Outgoing;
use crate::gateway::gate::{Credit, Flow};
use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::future::BoxFuture;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::{Semaphore, TryAcquireError};

/// What the client may send before the gateway grants more.
pub(super) const CLIENT_CREDIT: u32 = 16;
/// How many messages a handler takes before the client is granted as many more.
pub(super) const GRANT: u32 = 8;
/// What the gateway may send when `open` names no `credit`.
pub(super) const DEFAULT_CREDIT: u32 = 16;
/// The most credit either side holds, and the largest number a channel has.
pub(super) const MAX: u32 = i32::MAX as u32;

/// Credit as permits of a [`Semaphore`], which holds fewer than [`MAX`] on a
/// 32-bit target and panics past its limit.
const fn permits(credit: u32) -> usize {
    let credit = credit as usize;
    if credit > Semaphore::MAX_PERMITS {
        Semaphore::MAX_PERMITS
    } else {
        credit
    }
}

/// The bytes of messages received and not yet taken by a handler, over the
/// whole connection.
#[derive(Debug)]
pub(super) struct Budget {
    used: AtomicUsize,
    limit: usize,
}

impl Budget {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit,
        }
    }

    /// Takes `bytes` of the budget, or says it would pass the limit.
    pub(super) fn reserve(&self, bytes: usize) -> bool {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            let Some(next) = used.checked_add(bytes).filter(|next| *next <= self.limit) else {
                return false;
            };
            match self
                .used
                .compare_exchange_weak(used, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return true,
                Err(now) => used = now,
            }
        }
    }

    fn release(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// The flow control of a channel, shared by the demultiplexer that feeds it and
/// the call that drains it.
#[derive(Debug)]
pub(super) struct Channel {
    number: u32,
    /// What the gateway may still send. Closed when the channel ends, which
    /// wakes a sender that was waiting.
    send: Semaphore,
    /// What the client may still send.
    receive: AtomicU32,
    /// The bytes of messages received and not yet taken, of this channel.
    held: AtomicUsize,
    /// Messages the handler has taken, counted towards the next grant.
    taken: AtomicU32,
    /// Whether the handler takes a stream of requests, and so earns grants.
    grants: AtomicBool,
    budget: Arc<Budget>,
    ended: AtomicBool,
    /// Held while a frame is queued and while the channel ends, so no frame
    /// follows the status.
    gate: Mutex<()>,
}

impl Channel {
    pub(super) fn new(number: u32, credit: u32, budget: Arc<Budget>) -> Self {
        Self {
            number,
            send: Semaphore::new(permits(credit)),
            receive: AtomicU32::new(CLIENT_CREDIT),
            held: AtomicUsize::new(0),
            taken: AtomicU32::new(0),
            grants: AtomicBool::new(false),
            budget,
            ended: AtomicBool::new(false),
            gate: Mutex::new(()),
        }
    }

    /// The handler takes a stream of requests: the client earns credit.
    pub(super) fn grant_credit(&self) {
        self.grants.store(true, Ordering::Release);
    }

    /// Queues a message of the client for the handler: it spends one of the
    /// client's credit, and its bytes count against the connection's budget
    /// until the handler takes it or the channel ends. Done under the gate, so
    /// nothing is held once the channel has ended and released what it held.
    pub(super) fn deliver(&self, message: Bytes, events: &mut mpsc::Sender<Event>) -> Delivery {
        let _gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        if self.is_ended() {
            return Delivery::Ended;
        }
        if !self.spend() {
            return Delivery::NoCredit;
        }
        let bytes = message.len();
        if !self.budget.reserve(bytes) {
            return Delivery::Full;
        }
        self.held.fetch_add(bytes, Ordering::AcqRel);
        if events
            .try_send(Event::Frame(Frame::Message(message)))
            .is_err()
        {
            self.held.fetch_sub(bytes, Ordering::AcqRel);
            self.budget.release(bytes);
            return Delivery::Full;
        }
        Delivery::Queued
    }

    /// The client grants credit, added to what is left and capped (protocol
    /// 6.5.2). Only the demultiplexer adds, so what a sender takes meanwhile
    /// can only leave more room.
    pub(super) fn add_credit(&self, more: u32) {
        let room = permits(MAX).saturating_sub(self.send.available_permits());
        self.send.add_permits(permits(more).min(room));
    }

    /// Takes one of the client's credit, or says it has none.
    fn spend(&self) -> bool {
        let mut left = self.receive.load(Ordering::Acquire);
        while left > 0 {
            match self.receive.compare_exchange_weak(
                left,
                left - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => left = now,
            }
        }
        false
    }

    /// Whether the channel has its status: nothing more is sent or taken.
    pub(super) fn is_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Ends the channel, once its call is over and the handler can take nothing
    /// more: no frame is queued after this returns, the messages never taken
    /// free their share of the budget, and a sender waiting for credit is woken.
    /// Returns whether it had already ended.
    pub(super) fn finish(&self) -> bool {
        let gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        let before = self.ended.swap(true, Ordering::AcqRel);
        self.budget.release(self.held.swap(0, Ordering::AcqRel));
        drop(gate);
        self.send.close();
        before
    }
}

/// What became of a message of the client.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Delivery {
    /// The handler will take it.
    Queued,
    /// The channel has its status: the message is ignored.
    Ended,
    /// The client had no credit (protocol 6.5.4).
    NoCredit,
    /// It would pass the budget of the connection (protocol 6.5.4).
    Full,
}

impl Flow for Channel {
    fn channel(&self) -> u32 {
        self.number
    }

    fn credit(&self) -> Credit {
        match self.send.try_acquire() {
            Ok(permit) => {
                permit.forget();
                Credit::Granted
            }
            Err(TryAcquireError::NoPermits) => Credit::Wait,
            Err(TryAcquireError::Closed) => Credit::Ended,
        }
    }

    fn wait(&self) -> BoxFuture<'_, bool> {
        Box::pin(async {
            match self.send.acquire().await {
                Ok(permit) => {
                    permit.forget();
                    true
                }
                Err(_) => false,
            }
        })
    }

    fn commit(&self, queue: &mut mpsc::Sender<Outgoing>, frame: Outgoing) -> bool {
        let _gate = self.gate.lock().unwrap_or_else(PoisonError::into_inner);
        !self.is_ended() && queue.start_send(frame).is_ok()
    }

    fn taken(&self, bytes: usize) -> Option<Outgoing> {
        self.held.fetch_sub(bytes, Ordering::AcqRel);
        self.budget.release(bytes);
        if !self.grants.load(Ordering::Acquire) {
            return None;
        }
        if !self
            .taken
            .fetch_add(1, Ordering::AcqRel)
            .wrapping_add(1)
            .is_multiple_of(GRANT)
        {
            return None;
        }
        // Counted before the frame is queued, so a message sent the moment the
        // client sees the grant is within its credit.
        self.receive.fetch_add(GRANT, Ordering::AcqRel);
        let text = format!("{{\"channel\":{},\"credit\":{GRANT}}}", self.number);
        Some(Outgoing::Text(Bytes::from(text)))
    }
}
#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    fn channel(credit: u32) -> Channel {
        Channel::new(7, credit, Arc::new(Budget::new(100)))
    }

    #[test]
    fn the_budget_refuses_what_would_pass_it_and_takes_back_what_is_freed() {
        let budget = Budget::new(100);
        assert!(budget.reserve(60));
        assert!(!budget.reserve(41));
        assert!(budget.reserve(40));
        assert!(!budget.reserve(1));
        budget.release(60);
        assert!(budget.reserve(60));
        assert!(!budget.reserve(usize::MAX));
    }

    #[test]
    fn granted_credit_is_added_to_what_is_left_and_capped() {
        let flow = channel(MAX - 5);
        flow.add_credit(3);
        assert_eq!(flow.send.available_permits(), (MAX - 2) as usize);
        flow.add_credit(MAX);
        assert_eq!(flow.send.available_permits(), MAX as usize);
        flow.add_credit(1);
        assert_eq!(flow.send.available_permits(), MAX as usize);
        assert_eq!(flow.credit(), Credit::Granted);
        flow.add_credit(MAX);
        assert_eq!(flow.send.available_permits(), MAX as usize);
    }

    #[tokio::test]
    async fn ending_wakes_a_sender_that_waits_for_credit_and_stops_later_ones() {
        let flow = Arc::new(channel(0));
        assert_eq!(flow.credit(), Credit::Wait);
        let waiting = tokio::spawn({
            let flow = Arc::clone(&flow);
            async move { flow.wait().await }
        });
        tokio::task::yield_now().await;
        assert!(!flow.finish());
        assert!(
            !timeout(Duration::from_secs(1), waiting)
                .await
                .unwrap()
                .unwrap()
        );
        assert_eq!(flow.credit(), Credit::Ended);
        assert!(flow.finish(), "ending twice says so");
    }

    #[tokio::test]
    async fn no_frame_is_queued_after_the_channel_ended() {
        let flow = channel(1);
        let (mut queue, mut out) = mpsc::channel(4);
        assert!(flow.commit(&mut queue, Outgoing::Text(Bytes::from_static(b"{}"))));
        flow.finish();
        assert!(!flow.commit(&mut queue, Outgoing::Text(Bytes::from_static(b"{}"))));
        drop(queue);
        let mut seen = 0;
        while futures_util::StreamExt::next(&mut out).await.is_some() {
            seen += 1;
        }
        assert_eq!(seen, 1);
    }

    #[test]
    fn what_a_channel_still_holds_is_freed_when_it_ends_and_never_twice() {
        let budget = Arc::new(Budget::new(100));
        let flow = Channel::new(1, 16, Arc::clone(&budget));
        let (mut events, _keep) = mpsc::channel(8);
        assert_eq!(
            flow.deliver(Bytes::from(vec![0; 60]), &mut events),
            Delivery::Queued
        );
        assert_eq!(
            flow.deliver(Bytes::from(vec![0; 60]), &mut events),
            Delivery::Full
        );
        assert!(flow.taken(10).is_none());
        flow.finish();
        assert!(budget.reserve(100), "all of it was freed");
        assert_eq!(
            flow.deliver(Bytes::from_static(b"1"), &mut events),
            Delivery::Ended
        );
    }

    #[test]
    fn the_client_spends_16_and_earns_8_for_each_8_taken_by_a_streaming_call() {
        let flow = channel(16);
        flow.grant_credit();
        let (mut events, _keep) = mpsc::channel(64);
        for _ in 0..16 {
            assert_eq!(
                flow.deliver(Bytes::from_static(b"1"), &mut events),
                Delivery::Queued
            );
        }
        assert_eq!(
            flow.deliver(Bytes::from_static(b"1"), &mut events),
            Delivery::NoCredit
        );
        for taken in 1..=16 {
            let grant = flow.taken(1);
            assert_eq!(grant.is_some(), taken % 8 == 0, "{taken}");
        }
        for _ in 0..16 {
            assert_eq!(
                flow.deliver(Bytes::from_static(b"1"), &mut events),
                Delivery::Queued
            );
        }
    }
}
