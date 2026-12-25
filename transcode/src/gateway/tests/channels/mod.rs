//! protocol 6.5: many calls on one WebSocket, through real hyper upgrades over
//! in-memory connections, with a raw client that controls every frame.

mod calls;
mod flow;
mod frames;
mod lifecycle;
mod opening;
mod opens;
mod states;

use super::wsfix::CHANNELS;
use super::wsrig::{Req, Rig, connect, upgrade};
use crate::gateway::{Dispatcher, Gateway};
use serde_json::Value;
use std::collections::BTreeMap;

/// The subprotocol of a channel connection.
pub const PROTOCOL: &str = "transcode.v1.channels.json";
/// A bidirectional method that echoes, and does what a message asks.
pub const CHAT: &str = "/v1/artists:chat";
/// A server-streaming method: `?n=` messages, `?hold`, `?fail=`.
pub const WATCH: &str = "/v1/artists:watch";
/// A client-streaming method.
pub const UPLOAD: &str = "/v1/shelves/s1:upload";

/// The upgrade request of a channel connection.
pub fn endpoint() -> Req {
    upgrade(CHANNELS).subprotocol(PROTOCOL)
}

/// Opens a channel connection.
pub async fn start<D: Dispatcher>(gateway: &Gateway<D>) -> Rig {
    let mut rig = connect(gateway);
    rig.open(endpoint()).await;
    rig
}

/// `open` for channel `n`, with `body` as the object.
pub async fn open_with(rig: &mut Rig, n: u32, body: &str) {
    rig.text(&format!(r#"{{"channel":{n},"open":{body}}}"#))
        .await;
}

/// `open` for channel `n` with just a path.
pub async fn open(rig: &mut Rig, n: u32, path: &str) {
    open_with(rig, n, &format!(r#"{{"path":"{path}"}}"#)).await;
}

/// A frame of channel `n` with one key.
pub async fn send(rig: &mut Rig, n: u32, key: &str, value: &str) {
    rig.text(&format!(r#"{{"channel":{n},"{key}":{value}}}"#))
        .await;
}

/// A `message` for channel `n`: an artist whose display name is `display`.
pub async fn say(rig: &mut Rig, n: u32, display: &str) {
    send(rig, n, "message", &super::websocket::artist("a", display)).await;
}

/// Reads frames until every channel in `channels` has its `status`, and
/// returns all frames read, by channel.
pub async fn until_status(rig: &mut Rig, channels: &[u32]) -> BTreeMap<u32, Vec<Value>> {
    let mut seen: BTreeMap<u32, Vec<Value>> = BTreeMap::new();
    loop {
        let frame = rig.json().await;
        let n = u32::try_from(frame["channel"].as_u64().expect("a channel")).unwrap();
        seen.entry(n).or_default().push(frame);
        let ended = |n: &u32| {
            seen.get(n)
                .is_some_and(|frames| frames.last().unwrap().get("status").is_some())
        };
        if channels.iter().all(ended) {
            return seen;
        }
    }
}

/// The status of channel `n`, once it has one.
pub async fn status_of(rig: &mut Rig, n: u32) -> Value {
    until_status(rig, &[n]).await[&n].last().unwrap().clone()
}

/// The reason in the `ErrorInfo` of a status frame.
pub fn reason(status: &Value) -> &str {
    status["error"]["details"][0]["reason"].as_str().unwrap()
}

/// Asserts what a refused channel's status says.
pub fn assert_refused(status: &Value, code: i64, name: &str, http: u16, why: &str) {
    assert_eq!(status["status"]["code"], code, "{status}");
    assert_eq!(status["status"]["name"], name, "{status}");
    assert_eq!(status["error"]["code"], http, "{status}");
    assert_eq!(reason(status), why, "{status}");
}
