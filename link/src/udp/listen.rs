//! A listener: one port, one transport for each remote address.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{Options, UdpError, facts};
use crate::transport::{Event, Facts, Transport, TransportError};

/// How many new addresses wait for `accept` before datagrams from further new
/// addresses are dropped (the device sends again).
const BACKLOG: usize = 16;
/// How many datagrams wait for the reader of one peer.
const QUEUE: usize = 64;

type Peers = Arc<Mutex<HashMap<SocketAddr, mpsc::Sender<Vec<u8>>>>>;

/// Binds one UDP port and gives one transport for each remote address. Dropping it stops the
/// reader of the port.
#[must_use = "dropping a listener closes the port: keep it while peers are accepted"]
pub struct Listener {
    sock: Arc<UdpSocket>,
    peers: Peers,
    accept: mpsc::Receiver<Peer>,
    reader: JoinHandle<()>,
}

/// The transport of one remote address of a [`Listener`]. Closing it frees the
/// address, so that the next datagram from it makes a new peer.
#[must_use = "dropping a peer frees its address: hand it to connect or keep it"]
pub struct Peer {
    sock: Arc<UdpSocket>,
    addr: SocketAddr,
    mtu: usize,
    rx: mpsc::Receiver<Vec<u8>>,
    peers: Peers,
    up_sent: bool,
    done: bool,
}

impl Listener {
    /// Binds `address` and starts reading; the `local` option is ignored.
    pub async fn listen(address: &str, opts: &Options) -> Result<Self, UdpError> {
        opts.validate()?;
        let sock = Arc::new(UdpSocket::bind(address).await?);
        let peers = Peers::default();
        let (tx, accept) = mpsc::channel(BACKLOG);
        let reader = tokio::spawn(read(sock.clone(), peers.clone(), tx, opts.mtu));
        Ok(Self {
            sock,
            peers,
            accept,
            reader,
        })
    }

    /// Waits for a datagram from an address that has no peer yet and returns the
    /// peer for it, or none once the listener is closed.
    pub async fn accept(&mut self) -> Option<Peer> {
        self.accept.recv().await
    }

    /// The local address of the port.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.sock.local_addr()
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.reader.abort();
        self.peers.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }
}

async fn read(sock: Arc<UdpSocket>, peers: Peers, new: mpsc::Sender<Peer>, mtu: usize) {
    let mut buf = vec![0; mtu + 1];
    loop {
        let Ok((n, from)) = sock.recv_from(&mut buf).await else {
            continue;
        };
        if n > mtu {
            continue;
        }
        let known = peers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&from)
            .cloned();
        let tx = match known {
            Some(tx) => tx,
            None => {
                let (tx, rx) = mpsc::channel(QUEUE);
                let peer = Peer {
                    sock: sock.clone(),
                    addr: from,
                    mtu,
                    rx,
                    peers: peers.clone(),
                    up_sent: false,
                    done: false,
                };
                if new.try_send(peer).is_err() {
                    continue;
                }
                peers
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(from, tx.clone());
                tx
            }
        };
        let _ = tx.try_send(buf[..n].to_vec());
    }
}

impl Peer {
    /// The remote address of this peer.
    pub fn remote_addr(&self) -> SocketAddr {
        self.addr
    }

    fn forget(&mut self) {
        self.done = true;
        self.peers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.addr);
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.forget();
    }
}

#[async_trait]
impl Transport for Peer {
    fn facts(&self) -> Facts {
        facts(self.mtu)
    }

    async fn recv(&mut self) -> Option<Event> {
        if self.done {
            return None;
        }
        if !self.up_sent {
            self.up_sent = true;
            return Some(Event::Up { size: self.mtu });
        }
        self.rx.recv().await.map(Event::Received)
    }

    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        if self.done {
            return Err(TransportError::Closed);
        }
        if unit.len() > self.mtu {
            return Err(TransportError::UnitTooLarge);
        }
        match self.sock.send_to(unit, self.addr).await {
            Err(e) if e.kind() != std::io::ErrorKind::ConnectionRefused => {
                Err(TransportError::Other(e.to_string()))
            }
            _ => Ok(()),
        }
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.forget();
        Ok(())
    }
}
