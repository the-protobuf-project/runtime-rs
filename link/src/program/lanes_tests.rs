//! The rule of spec 7.7 on the queue itself, with sends that need no core.

use super::lanes::{Lanes, Queued, Try, Why};

/// A send for the tests: where it goes and what the core will say about it.
#[derive(Clone, Debug)]
struct T {
    name: &'static str,
    lane: usize,
    key: Option<(bool, u32)>,
    reply: bool,
    call: bool,
    gone: bool,
    parked: bool,
    says: Option<Why>,
}

fn op(name: &'static str, lane: usize, says: Option<Why>) -> T {
    T {
        name,
        lane,
        key: None,
        reply: false,
        call: false,
        gone: false,
        parked: false,
        says,
    }
}

impl Queued for T {
    fn lane(&self) -> usize {
        self.lane
    }
    fn stream(&self) -> Option<(bool, u32)> {
        self.key
    }
    fn is_reply(&self) -> bool {
        self.reply
    }
    fn is_call(&self) -> bool {
        self.call
    }
    fn gone(&self) -> bool {
        self.gone
    }
    fn parked(&self) -> bool {
        self.parked
    }
    fn set_parked(&mut self, on: bool) {
        self.parked = on;
    }
}

/// Runs one pass and lists the names that the core was asked about, then those that left.
fn pass(l: &mut Lanes<T>) -> (Vec<&'static str>, Vec<&'static str>) {
    let mut asked = Vec::new();
    l.retry(|o| {
        asked.push(o.name);
        match o.says {
            None => Try::Taken,
            Some(why) => Try::Back(o.clone(), why),
        }
    });
    let all = l.take_where(|_| true);
    let left = all.iter().map(|o| o.name).collect::<Vec<_>>();
    all.into_iter().for_each(|o| l.push(o));
    (asked, left)
}

fn queue(ops: Vec<T>) -> Lanes<T> {
    let mut l = Lanes::default();
    ops.into_iter().for_each(|o| l.push(o));
    l
}

#[test]
fn a_send_without_credit_holds_only_the_later_sends_of_its_call() {
    let item = |name, id, says| T {
        key: Some((false, id)),
        ..op(name, 2, says)
    };
    let ritem = |name, id| T {
        key: Some((true, id)),
        ..op(name, 2, None)
    };
    let mut l = queue(vec![
        item("item 1 of call 7", 7, Some(Why::NoCredit)),
        item("item 2 of call 7", 7, None),
        ritem("ritem of call 9, same channel", 9),
        op("publish, same channel", 2, None),
    ]);
    let (asked, left) = pass(&mut l);
    assert_eq!(
        asked,
        [
            "item 1 of call 7",
            "ritem of call 9, same channel",
            "publish, same channel"
        ]
    );
    assert_eq!(left, ["item 1 of call 7", "item 2 of call 7"]);
}

#[test]
fn a_send_refused_for_the_channel_holds_its_channel_and_no_other() {
    let mut l = queue(vec![
        op("publish, channel 2", 2, Some(Why::Blocked)),
        op("publish, channel 2 again", 2, None),
        op("publish, channel 3", 3, None),
    ]);
    let (asked, left) = pass(&mut l);
    assert_eq!(asked, ["publish, channel 2", "publish, channel 3"]);
    assert_eq!(left, ["publish, channel 2", "publish, channel 2 again"]);
}

#[test]
fn a_call_that_waits_holds_its_lane_but_a_reply_passes_it() {
    let call = T {
        call: true,
        ..op("call", 2, Some(Why::Blocked))
    };
    let reply = T {
        reply: true,
        key: Some((true, 5)),
        ..op("reply", 2, None)
    };
    let mut l = queue(vec![call, op("publish", 2, None), reply]);
    let (asked, left) = pass(&mut l);
    assert_eq!(asked, ["call", "reply"]);
    assert_eq!(left, ["call", "publish"]);
}

#[test]
fn a_reply_before_open_is_parked_and_holds_its_lane_until_unparked() {
    let reply = T {
        reply: true,
        key: Some((true, 5)),
        ..op("reply", 2, Some(Why::Parked))
    };
    let mut l = queue(vec![reply, op("publish", 2, None)]);
    let (asked, _) = pass(&mut l);
    assert_eq!(asked, ["reply"]);
    let mut again = Vec::new();
    l.retry(|o| {
        again.push(o.name);
        Try::Back(o, Why::Blocked)
    });
    assert!(again.is_empty(), "a parked reply is not offered: {again:?}");
    l.unpark();
    l.retry(|o| {
        again.push(o.name);
        Try::Taken
    });
    assert_eq!(again, ["reply", "publish"]);
}

#[test]
fn a_send_whose_caller_gave_up_leaves_without_being_offered() {
    let gone = T {
        gone: true,
        ..op("gone", 2, None)
    };
    let mut l = queue(vec![gone, op("next", 2, None)]);
    let (asked, left) = pass(&mut l);
    assert_eq!((asked, left), (vec!["next"], vec![]));
}
