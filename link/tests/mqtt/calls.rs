//! A call, a publish and the topics on the wire: what the broker sees of a link (spec 4.7, "Topics" and "One unit per PUBLISH").

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rumqttc::v5::mqttbytes::QoS;
use rumqttc::v5::mqttbytes::v5::Packet;
use rumqttc::v5::{AsyncClient, Event, MqttOptions};

use crate::broker::broker;
use crate::rig::{method, open, options};
use link::mqtt::Options;
use link::program::{Topic, from_fn};

/// One PUBLISH that an observer saw: topic, QoS, retain and payload length.
type Seen = (String, QoS, bool, usize);

/// A client that subscribes to every topic of a prefix and keeps what it sees; it returns when the SUBACK is in.
async fn observe(port: u16, filter: &str) -> Arc<Mutex<Vec<Seen>>> {
    let mut mo = MqttOptions::new("observer", "127.0.0.1", port);
    mo.set_keep_alive(Duration::from_secs(30));
    let (client, mut el) = AsyncClient::new(mo, 100);
    client.subscribe(filter, QoS::AtLeastOnce).await.unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let keep = seen.clone();
    let (ready, wait) = tokio::sync::oneshot::channel();
    let mut ready = Some(ready);
    tokio::spawn(async move {
        let _client = client;
        // The broker thread may not listen yet: poll again after an error, as a client does.
        loop {
            let Ok(ev) = el.poll().await else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            match ev {
                Event::Incoming(Packet::SubAck(_)) => drop(ready.take().map(|r| r.send(()))),
                Event::Incoming(Packet::Publish(p)) => {
                    let topic = String::from_utf8_lossy(&p.topic).into_owned();
                    keep.lock()
                        .unwrap()
                        .push((topic, p.qos, p.retain, p.payload.len()));
                }
                _ => {}
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("a SUBACK")
        .unwrap();
    seen
}

#[tokio::test]
async fn every_unit_is_one_qos_1_publish_on_the_topic_of_its_direction() {
    let port = broker();
    let seen = observe(port, "tpp/link/#").await;
    let pair = open(&options(port), "dev-001").await;
    let m = method(40, 5);
    let _stop = pair
        .host
        .serve(m, from_fn(|req| async move { Ok(req) }))
        .unwrap();
    for i in 0..20u8 {
        assert_eq!(pair.device.call(m, &[i; 10]).await.unwrap(), [i; 10]);
    }
    let all = seen.lock().unwrap().clone();
    assert!(
        all.len() > 40,
        "{} PUBLISH packets for 20 calls and a handshake",
        all.len()
    );
    for (topic, qos, retain, len) in &all {
        assert!(
            topic == "tpp/link/dev-001/from-device" || topic == "tpp/link/dev-001/to-device",
            "{topic}"
        );
        assert_eq!((*qos, *retain), (QoS::AtLeastOnce, false));
        assert!((1..=1100).contains(len), "a unit of {len} bytes");
    }
    assert!(
        all.iter().any(|(t, ..)| t.ends_with("from-device"))
            && all.iter().any(|(t, ..)| t.ends_with("to-device"))
    );
}

#[tokio::test]
async fn ends_with_another_prefix_share_nothing_and_ends_with_one_prefix_do() {
    let port = broker();
    let seen = observe(port, "acme/site-2/#").await;
    let one = Options {
        prefix: "acme/site-2".into(),
        ..options(port)
    };
    let pair = open(&one, "dev-001").await;
    let m = method(40, 5);
    let _stop = pair
        .host
        .serve(m, from_fn(|req| async move { Ok(req) }))
        .unwrap();
    assert_eq!(pair.device.call(m, b"x").await.unwrap(), b"x");
    assert!(
        seen.lock()
            .unwrap()
            .iter()
            .all(|(t, ..)| t.starts_with("acme/site-2/dev-001/"))
    );
    // A host on another prefix hears nothing of that device, whatever the device sends.
    let other = Options {
        prefix: "other".into(),
        ..options(port)
    };
    let mut stranger = link::mqtt::Host::listen(&other).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(600), stranger.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_message_published_with_an_acknowledgement_arrives_once() {
    let port = broker();
    let pair = open(&options(port), "dev-001").await;
    let topic = Topic {
        id: 41,
        channel: 2,
        acknowledged: true,
    };
    let mut sub = pair.host.subscribe(topic).unwrap();
    for i in 0..10u8 {
        pair.device.publish(topic, &[i]).await.unwrap();
    }
    for i in 0..10u8 {
        let d = tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.payload, [i]);
    }
    let more = tokio::time::timeout(Duration::from_millis(300), sub.next()).await;
    assert!(more.is_err(), "no message twice");
}
