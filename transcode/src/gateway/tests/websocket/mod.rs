//! protocol 6.4: the WebSocket call, through real hyper upgrades over in-memory
//! connections, with a raw client that controls every frame.

mod binding;
mod frames;
mod handshake;
mod liveness;
mod protocol;

use super::fixtures::Artist;
use super::wsfix::{Hub, builder};
use super::wsrig::{Req, Rig, connect, upgrade};
use crate::gateway::{Gateway, WebSocketOptions};
use crate::middleware::{CallCx, Interceptor, Outcome, RouteCx};
use std::sync::{Arc, Mutex};

/// `PUT /v1/artists:chat`: bidirectional, and bound to the HTTP method PUT,
/// which an upgrade request does not carry.
pub fn chat() -> Req {
    upgrade("/v1/artists:chat").method("PUT")
}

/// What the interceptor saw.
#[derive(Debug, Default)]
pub struct Seen {
    pub routes: usize,
    pub authorization: Option<String>,
    pub header_names: Vec<String>,
    pub metadata_keys: Vec<String>,
    pub completed: Vec<String>,
}

/// Records what middleware sees of a call.
#[derive(Debug, Clone, Default)]
pub struct Recorder(pub Arc<Mutex<Seen>>);

impl Interceptor for Recorder {
    fn name(&self) -> &'static str {
        "recorder"
    }

    fn on_route(&self, cx: &mut RouteCx<'_>) -> crate::error::Result<()> {
        let mut seen = self.0.lock().unwrap();
        seen.routes += 1;
        seen.authorization = cx
            .headers
            .get("authorization")
            .map(|v| v.to_str().unwrap().to_string());
        seen.header_names = cx.headers.keys().map(|k| k.as_str().to_string()).collect();
        seen.metadata_keys = cx.metadata.keys().map(str::to_string).collect();
        Ok(())
    }

    fn on_complete(&self, _cx: &CallCx<'_>, outcome: &Outcome<'_>) {
        self.0
            .lock()
            .unwrap()
            .completed
            .push(outcome.code().to_string());
    }
}

pub fn recording() -> (Gateway<Hub>, Recorder) {
    let recorder = Recorder::default();
    (builder(Hub).layer(recorder.clone()).build(), recorder)
}

pub fn with_options(options: WebSocketOptions) -> Gateway<Hub> {
    builder(Hub).websocket(options).build()
}

pub async fn open_chat(gateway: &Gateway<Hub>) -> Rig {
    let mut rig = connect(gateway);
    rig.open(chat()).await;
    rig
}

pub fn artist(name: &str, display: &str) -> String {
    serde_json::to_string(&Artist {
        name: name.into(),
        display_name: display.into(),
    })
    .unwrap()
}
