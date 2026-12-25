//! A raw WebSocket client over an in-memory connection, served by hyper with
//! upgrades enabled, so a test controls every byte the gateway sees.

use crate::gateway::{Dispatcher, Gateway};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::convert::Infallible;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

/// A request for the handshake, with the headers a client sends.
pub struct Req {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
}

pub fn upgrade(path: &str) -> Req {
    Req {
        method: "GET".into(),
        path: path.into(),
        headers: [
            ("Host", "example.com"),
            ("Connection", "Upgrade"),
            ("Upgrade", "websocket"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "13"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .to_vec(),
    }
}

impl Req {
    pub fn method(mut self, method: &str) -> Self {
        self.method = method.into();
        self
    }
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
    pub fn replace(self, name: &str, value: &str) -> Self {
        self.without(name).header(name, value)
    }
    pub fn without(mut self, name: &str) -> Self {
        self.headers.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        self
    }
    pub fn subprotocol(self, value: &str) -> Self {
        self.header("Sec-WebSocket-Protocol", value)
    }
}

/// An HTTP response, read to the end of its head and body.
#[derive(Debug)]
pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
    pub fn reason(&self) -> String {
        self.json()["error"]["details"][0]["reason"]
            .as_str()
            .unwrap()
            .to_string()
    }
}

/// One frame as it came off the wire.
#[derive(Debug)]
pub struct Frame {
    pub op: u8,
    pub payload: Vec<u8>,
}

pub const TEXT: u8 = 1;
pub const BINARY: u8 = 2;
pub const CLOSE: u8 = 8;
pub const PING: u8 = 9;
pub const PONG: u8 = 10;

pub struct Rig {
    pub io: DuplexStream,
    buf: Vec<u8>,
    /// Whether the `state` frames of channels are returned: every call has
    /// them, and most tests are about something else.
    pub states: bool,
}

/// Serves `gateway` on one in-memory connection with `capacity` bytes of
/// buffering each way.
pub fn connect_with<D: Dispatcher>(gateway: &Gateway<D>, capacity: usize) -> Rig {
    let (client, server) = tokio::io::duplex(capacity);
    let gateway = gateway.clone();
    tokio::spawn(async move {
        let service = service_fn(move |req| {
            let gateway = gateway.clone();
            async move { Ok::<_, Infallible>(gateway.handle(req).await) }
        });
        let _ = hyper::server::conn::http1::Builder::new()
            .serve_connection(TokioIo::new(server), service)
            .with_upgrades()
            .await;
    });
    Rig {
        io: client,
        buf: Vec::new(),
        states: false,
    }
}

pub fn connect<D: Dispatcher>(gateway: &Gateway<D>) -> Rig {
    connect_with(gateway, 256 * 1024)
}

impl Rig {
    /// Sends a request and reads the response head and body.
    pub async fn http(&mut self, req: Req) -> Resp {
        let mut text = format!("{} {} HTTP/1.1\r\n", req.method, req.path);
        for (k, v) in &req.headers {
            text += &format!("{k}: {v}\r\n");
        }
        text += "\r\n";
        self.io.write_all(text.as_bytes()).await.unwrap();
        self.read_http().await
    }

    pub async fn read_http(&mut self) -> Resp {
        let end = loop {
            if let Some(at) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break at + 4;
            }
            self.fill().await.expect("the response head");
        };
        let head = String::from_utf8(self.buf.drain(..end).collect()).unwrap();
        let mut lines = head.trim_end().split("\r\n");
        let status = lines
            .next()
            .unwrap()
            .split(' ')
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        let headers: Vec<(String, String)> = lines
            .map(|l| {
                let (k, v) = l.split_once(':').unwrap();
                (k.to_string(), v.trim().to_string())
            })
            .collect();
        let length = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .map_or(0, |(_, v)| v.parse().unwrap());
        while self.buf.len() < length {
            self.fill().await.expect("the response body");
        }
        let body = self.buf.drain(..length).collect();
        Resp {
            status,
            headers,
            body,
        }
    }

    /// Completes a handshake, returning the `101`.
    pub async fn open(&mut self, req: Req) -> Resp {
        let resp = self.http(req).await;
        assert_eq!(
            resp.status,
            101,
            "{:?}",
            String::from_utf8_lossy(&resp.body)
        );
        resp
    }

    async fn fill(&mut self) -> Option<usize> {
        let mut chunk = [0u8; 8192];
        match self.io.read(&mut chunk).await {
            Ok(0) | Err(_) => None,
            Ok(n) => {
                self.buf.extend_from_slice(&chunk[..n]);
                Some(n)
            }
        }
    }

    /// Writes a frame; `mask` false is a violation by the client.
    pub async fn frame(&mut self, op: u8, fin: bool, payload: &[u8], mask: bool) {
        self.frame_bits(u8::from(fin) << 7 | op, payload, mask)
            .await;
    }

    pub async fn frame_bits(&mut self, first: u8, payload: &[u8], mask: bool) {
        let mut out = vec![first];
        let flag = if mask { 0x80 } else { 0 };
        match payload.len() {
            n if n < 126 => out.push(flag | n as u8),
            n if n < 65536 => {
                out.push(flag | 126);
                out.extend_from_slice(&(n as u16).to_be_bytes());
            }
            n => {
                out.push(flag | 127);
                out.extend_from_slice(&(n as u64).to_be_bytes());
            }
        }
        if mask {
            let key = [1u8, 2, 3, 4];
            out.extend_from_slice(&key);
            out.extend(payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]));
        } else {
            out.extend_from_slice(payload);
        }
        self.io.write_all(&out).await.unwrap();
    }

    pub async fn text(&mut self, text: &str) {
        self.frame(TEXT, true, text.as_bytes(), true).await;
    }

    pub async fn message(&mut self, json: &str) {
        self.text(&format!(r#"{{"message":{json}}}"#)).await;
    }

    pub async fn end(&mut self) {
        self.text(r#"{"end":{}}"#).await;
    }

    /// Sends Close; the gateway may already have hung up, which is fine.
    pub async fn close(&mut self, code: u16) {
        let _ = self
            .io
            .write_all(&[
                0x88,
                0x82,
                1,
                2,
                3,
                4,
                (code >> 8) as u8 ^ 1,
                code as u8 ^ 2,
            ])
            .await;
    }

    /// The next frame, or `None` once the connection ended.
    pub async fn try_frame(&mut self) -> Option<Frame> {
        loop {
            if self.buf.len() >= 2 {
                let (first, second) = (self.buf[0], self.buf[1] & 0x7f);
                let (head, len) = match second {
                    126 if self.buf.len() >= 4 => (
                        4,
                        usize::from(u16::from_be_bytes([self.buf[2], self.buf[3]])),
                    ),
                    127 if self.buf.len() >= 10 => (
                        10,
                        u64::from_be_bytes(self.buf[2..10].try_into().unwrap()) as usize,
                    ),
                    126 | 127 => (usize::MAX, 0),
                    n => (2, usize::from(n)),
                };
                if head != usize::MAX && self.buf.len() >= head + len {
                    let payload = self.buf[head..head + len].to_vec();
                    self.buf.drain(..head + len);
                    let state = br#","state":""#;
                    if !self.states && payload.windows(state.len()).any(|w| w == state) {
                        continue;
                    }
                    return Some(Frame {
                        op: first & 0x0f,
                        payload,
                    });
                }
            }
            self.fill().await?;
        }
    }

    pub async fn frame_in(&mut self) -> Frame {
        self.try_frame().await.expect("a frame")
    }

    /// The next text frame as JSON, skipping pings.
    pub async fn json(&mut self) -> Value {
        loop {
            let frame = self.frame_in().await;
            match frame.op {
                PING => {}
                TEXT => return serde_json::from_slice(&frame.payload).unwrap(),
                other => panic!("expected text, got opcode {other}: {frame:?}"),
            }
        }
    }

    /// The next text frame as JSON, skipping pings; `None` at a Close.
    pub async fn json_or_close(&mut self) -> Option<Value> {
        loop {
            let frame = self.try_frame().await?;
            match frame.op {
                PING => {}
                TEXT => return Some(serde_json::from_slice(&frame.payload).unwrap()),
                CLOSE => return None,
                other => panic!("expected text or Close, got opcode {other}: {frame:?}"),
            }
        }
    }

    /// The code and reason of the next Close, skipping pings.
    pub async fn closed(&mut self) -> (u16, String) {
        loop {
            let frame = self.frame_in().await;
            match frame.op {
                PING => {}
                CLOSE => {
                    let code = u16::from_be_bytes([frame.payload[0], frame.payload[1]]);
                    return (
                        code,
                        String::from_utf8(frame.payload[2..].to_vec()).unwrap(),
                    );
                }
                other => panic!("expected Close, got opcode {other}: {frame:?}"),
            }
        }
    }

    /// Reads the `status` frame and the Close after it, and answers the Close.
    pub async fn finish(&mut self) -> (Value, u16, String) {
        let status = self.json().await;
        assert!(
            status.get("status").is_some(),
            "not a status frame: {status}"
        );
        let (code, reason) = self.closed().await;
        self.close(code).await;
        assert!(self.try_frame().await.is_none(), "data after Close");
        (status, code, reason)
    }
}
