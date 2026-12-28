//! The adapter over a real link: the spans of both ends of a call and of a publish, the outcome
//! map, the drop counter and the close of what is open when the sink stops.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use link::core::{Config, TraceMask};
use link::error::Status;
use link::memory::{Wire, WireOptions};
use link::program::{Link, Method, Options, Topic, TraceSink, connect_with, from_fn};
use link_telemetry::LinkTelemetry;
use telemetry::SpanKind;
use telemetry::testing::{Recorder, Span};
use tokio::time::{sleep, timeout};

const METHOD: Method = Method {
    id: 34,
    channel: 2,
    deadline: Duration::from_secs(3),
};
const TOPIC: Topic = Topic {
    id: 33,
    channel: 1,
    acknowledged: true,
};

fn cfg() -> Config {
    Config {
        max_message: 2000,
        names_count: 8,
        ..Config::default()
    }
}

/// Two linked ends, each with its own sink into the one recorder.
async fn pair(rec: &Recorder) -> (Arc<dyn Link>, Arc<dyn Link>, [Arc<LinkTelemetry>; 2]) {
    let wire = Wire::new(WireOptions::default());
    let names = HashMap::from([(34, "pkg.Echo/Say".to_owned())]);
    let sink = || {
        let o = rec.signals().observer("link");
        Arc::new(LinkTelemetry::with_names(o, "memory", 4096, names.clone()))
    };
    let (sa, sb) = (sink(), sink());
    let opt = |s: &Arc<LinkTelemetry>| {
        Options::new().trace(s.clone() as Arc<dyn TraceSink>, TraceMask::DEFAULT)
    };
    let a = connect_with(wire.a(), cfg(), opt(&sa)).unwrap();
    let b = connect_with(wire.b(), cfg(), opt(&sb)).unwrap();
    timeout(Duration::from_secs(5), a.wait_open())
        .await
        .unwrap()
        .unwrap();
    (a, b, [sa, sb])
}

/// Waits until `n` spans of the recorder have ended.
async fn spans(rec: &Recorder, n: usize) -> Vec<Span> {
    for _ in 0..400 {
        if rec.spans().len() >= n {
            break;
        }
        sleep(Duration::from_millis(5)).await;
    }
    rec.spans()
}

fn named<'a>(s: &'a [Span], name: &str) -> &'a Span {
    s.iter()
        .find(|x| x.name == name)
        .unwrap_or_else(|| panic!("no span {name}: {s:?}"))
}

#[tokio::test]
async fn a_call_gives_a_client_span_and_a_server_span_with_one_key() {
    let rec = Recorder::new();
    let (a, b, sinks) = pair(&rec).await;
    let _serve = b.serve(METHOD, from_fn(|r| async move { Ok(r) })).unwrap();
    assert_eq!(a.call(METHOD, b"hello").await.unwrap(), b"hello");
    let s = spans(&rec, 2).await;
    let (c, v) = (named(&s, "link.call"), named(&s, "link.serve"));
    assert_eq!(
        (c.kind.clone(), v.kind.clone()),
        (SpanKind::Client, SpanKind::Server)
    );
    assert_eq!(c.attributes["link.call.key"], v.attributes["link.call.key"]);
    assert_eq!(c.attributes["rpc.method"], "Say");
    assert_eq!(c.attributes["rpc.service"], "pkg.Echo");
    assert_eq!(
        (
            &c.attributes["link.status"][..],
            &v.attributes["link.status"][..]
        ),
        ("OK", "OK")
    );
    assert_eq!(
        (
            c.attributes["link.request.bytes"].as_str(),
            c.attributes["link.reply.bytes"].as_str()
        ),
        ("5", "5")
    );
    assert_eq!(c.events, ["first_out", "acked", "reply_in"]);
    assert_eq!(
        v.events,
        [
            "in",
            "handler_begin",
            "handler_end",
            "reply_queued",
            "reply_first_out",
            "reply_acked"
        ]
    );
    assert!(!c.failed && !v.failed);
    assert!(c.attributes.contains_key("link.t.acked_us"));
    sinks.iter().for_each(|k| assert_eq!(k.dropped(), 0));
}

#[tokio::test]
async fn a_status_becomes_an_outcome_and_a_name() {
    let rec = Recorder::new();
    let (a, b, _sinks) = pair(&rec).await;
    let _serve = b
        .serve(METHOD, from_fn(|_| async move { Err(Status::NOT_FOUND) }))
        .unwrap();
    assert!(a.call(METHOD, b"x").await.is_err());
    let s = spans(&rec, 2).await;
    assert_eq!(
        named(&s, "link.call").attributes["link.status"],
        "NOT_FOUND"
    );
    assert_eq!(rec.outcomes()["call"], "not_found");
    let m = link_telemetry_outcomes();
    assert_eq!(
        m,
        [
            "ok",
            "cancelled",
            "error",
            "invalid",
            "timeout",
            "not_found",
            "conflict",
            "error",
            "unsupported",
            "closed",
            "error"
        ]
    );
}

/// The status-to-outcome map of the table of tracing-adapters.md section 1, as labels.
fn link_telemetry_outcomes() -> Vec<&'static str> {
    [0, 1, 2, 3, 4, 5, 6, 7, 12, 14, 16]
        .iter()
        .map(|s| link_telemetry::outcome(*s).as_str())
        .collect()
}

#[tokio::test]
async fn an_acknowledged_publish_gives_a_producer_and_a_consumer_span() {
    let rec = Recorder::new();
    let (a, b, _sinks) = pair(&rec).await;
    let mut sub = b.subscribe(TOPIC).unwrap();
    a.publish(TOPIC, b"abc").await.unwrap();
    assert!(
        timeout(Duration::from_secs(2), sub.next())
            .await
            .unwrap()
            .is_some()
    );
    let s = spans(&rec, 2).await;
    let (p, c) = (named(&s, "link.publish"), named(&s, "link.receive"));
    assert_eq!(
        (p.kind.clone(), c.kind.clone()),
        (SpanKind::Producer, SpanKind::Consumer)
    );
    assert_eq!(p.events, ["first_out", "acked"]);
    assert_eq!(c.events, ["in", "handler_begin", "handler_end"]);
    assert_eq!(p.attributes["link.topic.id"], "33");
}
