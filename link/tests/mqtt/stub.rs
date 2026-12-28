//! A broker of a few lines that says what a test tells it to: the CONNACK properties, the SUBACK reason code and what comes
//! next. rumqttd cannot send a Receive Maximum of 0, no wildcard, a small Maximum Packet Size or a DISCONNECT with 0x8E.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the stub says and what it saw.
#[derive(Default)]
pub struct Script {
    /// The properties of the CONNACK, already encoded (`21 00 00` is a Receive Maximum of 0).
    pub props: Vec<u8>,
    /// The reason code of every subscription in the SUBACK.
    pub suback: u8,
    /// A DISCONNECT with this reason code after the SUBACK, and the milliseconds after it.
    pub then_disconnect: Option<(u8, u64)>,
}

/// A running stub.
pub struct Stub {
    pub port: u16,
    /// The first byte of every packet the stub read, in order, over all connections (0x10 CONNECT, 0x82 SUBSCRIBE,
    /// 0xE0 DISCONNECT) and the connections it accepted.
    pub seen: Arc<Mutex<Vec<u8>>>,
    pub connections: Arc<Mutex<usize>>,
}

/// The remaining length of a packet, and the packet.
async fn packet(s: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let first = s.read_u8().await?;
    let (mut len, mut shift) = (0usize, 0);
    loop {
        let b = s.read_u8().await?;
        len |= usize::from(b & 0x7F) << shift;
        shift += 7;
        if b & 0x80 == 0 {
            break;
        }
    }
    let mut body = vec![0; len];
    s.read_exact(&mut body).await?;
    Ok((first, body))
}

/// The number of filters in a SUBSCRIBE: after the identifier and the properties, each is a string and an option byte.
fn filters(body: &[u8]) -> usize {
    let mut i = 2 + 1 + usize::from(body[2]);
    let mut n = 0;
    while i < body.len() {
        i += 2 + (usize::from(body[i]) << 8 | usize::from(body[i + 1])) + 1;
        n += 1;
    }
    n
}

async fn serve(
    mut s: TcpStream,
    script: Arc<Script>,
    seen: Arc<Mutex<Vec<u8>>>,
) -> std::io::Result<()> {
    loop {
        let (first, body) = packet(&mut s).await?;
        seen.lock().unwrap().push(first);
        match first >> 4 {
            1 => {
                let mut ack = vec![
                    0x20,
                    (3 + script.props.len()) as u8,
                    0,
                    0,
                    script.props.len() as u8,
                ];
                ack.extend(&script.props);
                s.write_all(&ack).await?;
            }
            8 => {
                let n = filters(&body);
                let mut ack = vec![0x90, (3 + n) as u8, body[0], body[1], 0];
                ack.extend(std::iter::repeat_n(script.suback, n));
                s.write_all(&ack).await?;
                if let Some((code, ms)) = script.then_disconnect {
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                    s.write_all(&[0xE0, 2, code, 0]).await?;
                }
            }
            12 => s.write_all(&[0xD0, 0]).await?,
            _ => {}
        }
    }
}

impl Stub {
    /// Listens on a free port of 127.0.0.1.
    pub async fn start(script: Script) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (script, seen) = (Arc::new(script), Arc::new(Mutex::new(Vec::new())));
        let connections = Arc::new(Mutex::new(0));
        let (sc, se, co) = (script, seen.clone(), connections.clone());
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                *co.lock().unwrap() += 1;
                tokio::spawn(serve(s, sc.clone(), se.clone()));
            }
        });
        Self {
            port,
            seen,
            connections,
        }
    }

    /// How many connections the stub accepted.
    pub fn connections(&self) -> usize {
        *self.connections.lock().unwrap()
    }
}
