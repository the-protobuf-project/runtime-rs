//! An MQTT 5 broker in this process (rumqttd, as the tests of the streams crate use it) and a TCP proxy in front
//! of it that a test can cut: a connection that is lost, or a broker that is replaced by a new one.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rumqttd::{Broker, Config, ConnectionSettings, RouterConfig, ServerSettings};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener as Listener, TcpStream};
use tokio::task::AbortHandle;

/// Starts a broker on a free port of 127.0.0.1 and returns the port. It runs on threads of its own for as long as the
/// process lives, one for each call, so no state leaks between tests. rumqttd does not say which port it got, so the
/// port is reserved here and released just before the broker takes it; the client retries until the broker answers.
pub fn broker() -> u16 {
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("reserve a port");
    let server = ServerSettings {
        name: format!("v5-{port}"),
        listen: SocketAddr::from(([127, 0, 0, 1], port)),
        tls: None,
        next_connection_delay_ms: 1,
        connections: ConnectionSettings {
            connection_timeout_ms: 60_000,
            max_payload_size: 1 << 20,
            max_inflight_count: 100,
            auth: None,
            external_auth: None,
            dynamic_filters: true,
        },
    };
    let config = Config {
        id: 0,
        router: RouterConfig {
            max_connections: 1_000,
            max_outgoing_packet_count: 200,
            max_segment_size: 1 << 22,
            max_segment_count: 10,
            ..Default::default()
        },
        v5: Some(HashMap::from([("1".to_owned(), server)])),
        ..Default::default()
    };
    std::thread::spawn(move || {
        let _ = Broker::new(config).start();
    });
    port
}

/// A forwarder from one local port to a broker: `cut` ends every connection that goes through it, `refuse` makes the
/// next ones end at once (the broker is down), and `aim` points it at another broker (a broker that restarted).
#[derive(Clone)]
pub struct Proxy {
    pub port: u16,
    state: Arc<Mutex<State>>,
}

struct State {
    target: u16,
    refusing: bool,
    open: Vec<AbortHandle>,
}

impl Proxy {
    /// Starts the proxy in front of the broker on `target`.
    pub async fn start(target: u16) -> Self {
        let listener = Listener::bind("127.0.0.1:0").await.expect("bind the proxy");
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State {
            target,
            refusing: false,
            open: Vec::new(),
        }));
        let st = state.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (target, refusing) = {
                    let s = st.lock().unwrap();
                    (s.target, s.refusing)
                };
                if refusing {
                    continue; // dropped: the client sees a connection that ends
                }
                let task = tokio::spawn(async move {
                    if let Ok(upstream) = TcpStream::connect(("127.0.0.1", target)).await {
                        let (mut c, mut u) = (client, upstream);
                        let _ = copy_bidirectional(&mut c, &mut u).await;
                    }
                });
                st.lock().unwrap().open.push(task.abort_handle());
            }
        });
        Self { port, state }
    }

    /// Ends every connection that goes through the proxy now.
    pub fn cut(&self) {
        for h in self.state.lock().unwrap().open.drain(..) {
            h.abort();
        }
    }

    /// While `on`, a new connection ends at once.
    pub fn refuse(&self, on: bool) {
        self.state.lock().unwrap().refusing = on;
    }

    /// Points the proxy at the broker on `target`; the connections that are open stay as they are.
    pub fn aim(&self, target: u16) {
        self.state.lock().unwrap().target = target;
    }
}

/// Waits until `f` is true, for at most `secs` seconds.
pub async fn until(secs: u64, mut f: impl FnMut() -> bool) -> bool {
    for _ in 0..secs * 100 {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    f()
}
