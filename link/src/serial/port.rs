//! The transport over an open tty.

use std::io;
use std::os::fd::{AsFd, OwnedFd};

use async_trait::async_trait;
use rustix::fs::{Mode, OFlags};
use rustix::termios::{ControlModes, OptionalActions, SpecialCodeIndex, tcgetattr, tcsetattr};
use tokio::io::unix::AsyncFd;

use super::{Options, SerialError, facts};
use crate::transport::{Event, Facts, Transport, TransportError};

/// How much one read takes from the line.
const CHUNK: usize = 4096;

/// A transport over a tty.
pub struct Serial {
    fd: Option<AsyncFd<OwnedFd>>,
    mtu: usize,
    up_sent: bool,
    buf: Vec<u8>,
}

impl Serial {
    fn new(fd: OwnedFd, mtu: usize) -> Result<Self, SerialError> {
        // tokio 1.54 deprecates the safe `AsyncFd::new` for `register`, which is `unsafe`.
        // The descriptor here is an `OwnedFd` that only this transport holds, so nobody can
        // close it under the registration; the safe call stays, and `forbid(unsafe_code)` too.
        #[allow(deprecated)]
        let fd = AsyncFd::new(fd).map_err(SerialError::Io)?;
        Ok(Self {
            fd: Some(fd),
            mtu,
            up_sent: false,
            buf: vec![0; CHUNK],
        })
    }

    /// Opens the tty at `path` raw and non-blocking, 8N1, and owns it: `close` (or
    /// dropping the transport) closes it. It returns when the port is open, not when
    /// the session is open.
    pub async fn connect(path: &str, opts: &Options) -> Result<Self, SerialError> {
        opts.validate()?;
        let flags = OFlags::RDWR | OFlags::NOCTTY | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let fd = rustix::fs::open(path, flags, Mode::empty())?;
        let mut t = tcgetattr(&fd)?;
        t.make_raw();
        t.control_modes
            .insert(ControlModes::CLOCAL | ControlModes::CREAD);
        t.control_modes.set(ControlModes::CRTSCTS, opts.rtscts);
        // With VMIN 0 and VTIME 0 a read of a tty with no data returns 0, which looks like a
        // hang-up; with VMIN 1 it fails with EAGAIN on a non-blocking descriptor.
        t.special_codes[SpecialCodeIndex::VMIN] = 1;
        t.special_codes[SpecialCodeIndex::VTIME] = 0;
        t.set_speed(opts.baud)?;
        tcsetattr(&fd, OptionalActions::Now, &t)?;
        Self::new(fd, opts.mtu)
    }

    /// Borrows an open tty: it works on a duplicate of the descriptor, never changes
    /// the flags, speed or modes of the line, and closing the transport leaves the
    /// borrowed descriptor open. The descriptor must be non-blocking, because a
    /// blocking one could make a send wait for the line where `close` cannot end it.
    /// While the transport lives it owns the read side of the tty.
    pub fn using(tty: &impl AsFd, opts: &Options) -> Result<Self, SerialError> {
        opts.validate()?;
        if !rustix::fs::fcntl_getfl(tty)?.contains(OFlags::NONBLOCK) {
            return Err(SerialError::Blocking);
        }
        Self::new(rustix::io::dup(tty)?, opts.mtu)
    }
}

fn down(e: impl std::fmt::Display) -> Option<Event> {
    Some(Event::Down(Some(e.to_string())))
}

#[async_trait]
impl Transport for Serial {
    fn facts(&self) -> Facts {
        facts(self.mtu)
    }

    /// Up, then Received for each chunk of the stream, then Down if the line failed.
    async fn recv(&mut self) -> Option<Event> {
        let fd = self.fd.as_ref()?;
        if !self.up_sent {
            self.up_sent = true;
            return Some(Event::Up { size: self.mtu });
        }
        let ev = loop {
            let mut guard = match fd.readable().await {
                Ok(g) => g,
                Err(e) => break down(e),
            };
            let buf = &mut self.buf;
            match guard
                .try_io(|f| rustix::io::read(f.get_ref(), &mut *buf).map_err(io::Error::from))
            {
                Ok(Ok(0)) => break down("the line hung up"),
                Ok(Ok(n)) => break Some(Event::Received(self.buf[..n].to_vec())),
                Ok(Err(e)) => break down(e),
                Err(_would_block) => {}
            }
        };
        if matches!(ev, Some(Event::Down(_))) {
            self.fd = None;
        }
        ev
    }

    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        let fd = self.fd.as_ref().ok_or(TransportError::Closed)?;
        let mut sent = 0;
        while sent < unit.len() {
            let mut guard = fd
                .writable()
                .await
                .map_err(|e| TransportError::Other(e.to_string()))?;
            let rest = &unit[sent..];
            match guard.try_io(|f| rustix::io::write(f.get_ref(), rest).map_err(io::Error::from)) {
                Ok(Ok(n)) => sent += n,
                Ok(Err(e)) => return Err(TransportError::Other(e.to_string())),
                Err(_would_block) => {}
            }
        }
        Ok(())
    }

    /// Closes the descriptor this transport owns (a duplicate, for a borrowed tty).
    async fn close(&mut self) -> Result<(), TransportError> {
        self.fd = None;
        Ok(())
    }
}
