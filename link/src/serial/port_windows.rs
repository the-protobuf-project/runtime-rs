//! The transport over an open COM port.

use std::fs::OpenOptions;
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsHandle, OwnedHandle};
use std::time::Duration;

use async_trait::async_trait;
use tokio::net::windows::named_pipe::NamedPipeClient;
use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;

use super::comm_windows::{into_async, set_raw, state};
use super::{Options, SerialError, facts};
use crate::transport::{Event, Facts, Transport, TransportError};

/// How much one read takes from the line.
const CHUNK: usize = 4096;
/// The wait after a read that gave nothing, which the timeouts of a borrowed port may make.
const PAUSE: Duration = Duration::from_millis(20);

/// A transport over a COM port.
pub struct Serial {
    port: Option<NamedPipeClient>,
    mtu: usize,
    up_sent: bool,
    buf: Vec<u8>,
}

/// The name that opens every port: `COM10` and above open only as `\\.\COM10`.
fn device_path(name: &str) -> String {
    if name.starts_with(r"\\") {
        name.into()
    } else {
        format!(r"\\.\{name}")
    }
}

impl Serial {
    fn new(port: OwnedHandle, mtu: usize) -> Result<Self, SerialError> {
        Ok(Self {
            port: Some(into_async(port).map_err(SerialError::Io)?),
            mtu,
            up_sent: false,
            buf: vec![0; CHUNK],
        })
    }

    /// Opens the port `path` (`COM3`) raw and for overlapped calls, 8N1, and owns it: `close` (or
    /// dropping the transport) closes it. No other program can open it meanwhile. It returns
    /// when the port is open, not when the session is open.
    pub async fn connect(path: &str, opts: &Options) -> Result<Self, SerialError> {
        opts.validate()?;
        let port = OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .custom_flags(FILE_FLAG_OVERLAPPED)
            .open(device_path(path))
            .map_err(SerialError::Io)?;
        set_raw(&port, opts.baud, opts.rtscts).map_err(SerialError::Io)?;
        Self::new(port.into(), opts.mtu)
    }

    /// Borrows an open port: it works on a duplicate of the handle, never changes the speed or
    /// modes of the line, and closing the transport leaves the borrowed handle open. The handle
    /// must be opened with `FILE_FLAG_OVERLAPPED`, and no runtime may read or write it: another
    /// one is refused. While the transport lives it owns the read side of the port.
    pub fn using(port: &impl AsHandle, opts: &Options) -> Result<Self, SerialError> {
        opts.validate()?;
        let own = port
            .as_handle()
            .try_clone_to_owned()
            .map_err(SerialError::Io)?;
        state(&own).map_err(SerialError::Io)?;
        Self::new(own, opts.mtu)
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
        let port = self.port.as_ref()?;
        if !self.up_sent {
            self.up_sent = true;
            return Some(Event::Up { size: self.mtu });
        }
        let ev = loop {
            if let Err(e) = port.readable().await {
                break down(e);
            }
            match port.try_read(&mut self.buf) {
                Ok(0) => tokio::time::sleep(PAUSE).await,
                Ok(n) => break Some(Event::Received(self.buf[..n].to_vec())),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => break down(e),
            }
        };
        if matches!(ev, Some(Event::Down(_))) {
            self.port = None;
        }
        ev
    }

    /// Hands the unit to the system, in order; it waits while the line does not take the unit before.
    async fn send(&mut self, unit: &[u8]) -> Result<(), TransportError> {
        let port = self.port.as_ref().ok_or(TransportError::Closed)?;
        let mut sent = 0;
        while sent < unit.len() {
            let ready = port.writable().await;
            match ready.and_then(|()| port.try_write(&unit[sent..])) {
                Ok(n) => sent += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(TransportError::Other(e.to_string())),
            }
        }
        Ok(())
    }

    /// Closes the handle this transport owns (a duplicate, for a borrowed port). A write that the
    /// system has taken still goes out.
    async fn close(&mut self) -> Result<(), TransportError> {
        self.port = None;
        Ok(())
    }
}

#[cfg(test)]
#[path = "port_windows_tests.rs"]
mod tests;
