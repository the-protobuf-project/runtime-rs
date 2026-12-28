//! One broker with several devices: a host with many links, the list of devices, the bound of links, and a device_id that
//! two connections want.

use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use link::mqtt::{Host, Mqtt, MqttError, Options};
use link::program::{Link, connect, from_fn};
use tokio::time::timeout;

use crate::broker::{broker, until};
use crate::rig::{T, config, method, options};

#[tokio::test]
async fn two_devices_on_one_broker_each_have_their_own_link_and_hear_only_their_own_host() {
    let port = broker();
    let opts = options(port);
    let mut host = Host::listen(&opts).await.unwrap();
    let m = method(40, 10);
    let mut at_host: Vec<(String, Arc<dyn Link>)> = Vec::new();
    let mut devices = Vec::new();
    for id in ["dev-a", "dev-b"] {
        devices.push(connect(Mqtt::connect(id, &opts).await.unwrap(), config(1100)).unwrap());
        let (heard, t) = timeout(T, host.accept()).await.unwrap().unwrap();
        assert_eq!(heard, id);
        let link = connect(t, config(1100)).unwrap();
        let name = heard.clone().into_bytes();
        std::mem::forget(
            link.serve(
                m,
                from_fn(move |_| {
                    let n = name.clone();
                    async move { Ok(n) }
                }),
            )
            .unwrap(),
        );
        at_host.push((heard, link));
    }
    assert_eq!(host.links(), 2);
    for (d, id) in devices.iter().zip(["dev-a", "dev-b"]) {
        timeout(T, d.wait_open()).await.unwrap().unwrap();
        for _ in 0..5 {
            assert_eq!(
                d.call(m, b"who").await.unwrap(),
                id.as_bytes(),
                "the reply of the other device's host"
            );
        }
    }
    assert_eq!(host.stats().ignored.load(Relaxed), 0);
}

#[tokio::test]
async fn a_host_with_a_list_of_devices_serves_those_and_no_other() {
    let port = broker();
    let opts = Options {
        devices: vec!["dev-a".into()],
        ..options(port)
    };
    let host = Host::listen(&opts).await.unwrap();
    assert!(
        matches!(host.open("dev-b"), Err(MqttError::InvalidArgument(_))),
        "not on the list"
    );
    assert!(matches!(
        host.open("a b"),
        Err(MqttError::InvalidArgument(_))
    ));
    let t = host.open("dev-a").unwrap();
    assert_eq!(t.device_id(), "dev-a");
    assert!(
        matches!(host.open("dev-a"), Err(MqttError::InvalidArgument(_))),
        "it has a link"
    );
    let at_host = connect(t, config(1100)).unwrap();
    let device = connect(Mqtt::connect("dev-a", &opts).await.unwrap(), config(1100)).unwrap();
    timeout(T, device.wait_open()).await.unwrap().unwrap();
    timeout(T, at_host.wait_open()).await.unwrap().unwrap();
    // A device that is not on the list sends to a topic that the host never subscribed to: it stays unheard.
    let _stranger = connect(Mqtt::connect("dev-b", &opts).await.unwrap(), config(1100)).unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(host.links(), 1);
    assert_eq!(host.started(), 0, "no link was started by a received topic");
}

#[tokio::test]
async fn a_host_starts_no_more_links_than_its_bound_and_counts_the_units_it_ignores() {
    let port = broker();
    let opts = Options {
        max_links: 1,
        ..options(port)
    };
    let mut host = Host::listen(&opts).await.unwrap();
    let _a = connect(Mqtt::connect("dev-a", &opts).await.unwrap(), config(1100)).unwrap();
    let (first, _kept) = timeout(T, host.accept()).await.unwrap().unwrap();
    let _b = connect(Mqtt::connect("dev-b", &opts).await.unwrap(), config(1100)).unwrap();
    assert!(
        until(5, || host.stats().ignored.load(Relaxed) > 0).await,
        "the second device is ignored and counted"
    );
    assert!(
        timeout(Duration::from_millis(300), host.accept())
            .await
            .is_err()
    );
    assert_eq!((first.as_str(), host.started()), ("dev-a", 1));
}
