//! The transport over a connected datagram socket.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::net::{UdpSocket, lookup_host};

use super::{Options, UdpError, facts};
use crate::transport::{Event, Facts, Transport, TransportError};

/// A transport over a connected UDP socket. It reads the socket in `recv` and
/// writes it in `send`, so it needs no task of its own.
pub struct Udp {
    sock: Arc<UdpSocket>,
    mtu: usize,
    up_sent: bool,
    done: bool,
    buf: Vec<u8>,
}

/// An ICMP refusal from a peer that is not there yet is a lost unit, not a fault. Windows reports
/// it as a reset, and an expired time to live as `WSAENETRESET` (10052).
pub(super) fn refused(e: &std::io::Error) -> bool {
    e.kind() == ErrorKind::ConnectionRefused
        || cfg!(windows)
            && (e.kind() == ErrorKind::ConnectionReset || e.raw_os_error() == Some(10052))
}

/// A datagram above the buffer of the read. Windows cuts it and says so with `WSAEMSGSIZE`
/// (10040); elsewhere it is cut with no error.
fn too_long(e: &std::io::Error) -> bool {
    cfg!(windows) && e.raw_os_error() == Some(10040)
}

impl Udp {
    fn new(sock: Arc<UdpSocket>, mtu: usize) -> Self {
        // one more byte shows a datagram that is too long
        Self {
            sock,
            mtu,
            up_sent: false,
            done: false,
            buf: vec![0; mtu + 1],
        }
    }

    /// Binds a socket, fixes the peer at `address` (`host:port`) and owns the socket.
    /// It returns when the socket is bound, not when the session is open.
    pub async fn connect(address: &str, opts: &Options) -> Result<Self, UdpError> {
        opts.validate()?;
        let peer: SocketAddr = lookup_host(address).await?.next().ok_or_else(|| {
            std::io::Error::new(ErrorKind::NotFound, format!("no address for {address}"))
        })?;
        let local = match &opts.local {
            Some(l) => l.clone(),
            None if peer.is_ipv6() => "[::]:0".into(),
            None => "0.0.0.0:0".into(),
        };
        let sock = UdpSocket::bind(local).await?;
        sock.connect(peer).await?;
        Ok(Self::new(Arc::new(sock), opts.mtu))
    }

    /// Borrows a connected socket: the transport never closes it, and while it lives
    /// it owns the read side of the socket. A socket with no remote address is refused.
    pub fn using(sock: Arc<UdpSocket>, opts: &Options) -> Result<Self, UdpError> {
        opts.validate()?;
        sock.peer_addr().map_err(|_| UdpError::NotConnected)?;
        Ok(Self::new(sock, opts.mtu))
    }

    /// The local address of the socket.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.sock.local_addr()
    }
}

#[async_trait]
impl Transport for Udp {
    fn facts(&self) -> Facts {
        facts(self.mtu)
    }

    /// Up, then Received for each datagram, then Down if the socket failed.
    async fn recv(&mut self) -> Option<Event> {
        if self.done {
            return None;
        }
        if !self.up_sent {
            self.up_sent = true;
            return Some(Event::Up { size: self.mtu });
        }
        loop {
            match self.sock.recv(&mut self.buf).await {
                Ok(n) if n <= self.mtu => return Some(Event::Received(self.buf[..n].to_vec())),
                Ok(_) => {}
                Err(e) if refused(&e) || too_long(&e) => {}
                Err(e) => {
                    self.done = true;
                    return Some(Event::Down(Some(e.to_string())));
                }
            }
        }
    }

    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        if self.done {
            return Err(TransportError::Closed);
        }
        if unit.len() > self.mtu {
            return Err(TransportError::UnitTooLarge);
        }
        match self.sock.send(unit).await {
            Err(e) if !refused(&e) => Err(TransportError::Other(e.to_string())),
            _ => Ok(()),
        }
    }

    /// Ends the transport; the socket is closed when its last owner lets go of it.
    async fn close(&mut self) -> Result<(), TransportError> {
        self.done = true;
        Ok(())
    }
}
