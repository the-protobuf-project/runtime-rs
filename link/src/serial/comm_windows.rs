//! The calls of Windows that have no safe function: the settings of a serial line, and the
//! hand-over of its handle to tokio. The only unsafe code of the crate, on Windows only.
#![allow(unsafe_code)]

use std::io;
use std::os::windows::io::{AsRawHandle, IntoRawHandle, OwnedHandle};

use tokio::net::windows::named_pipe::NamedPipeClient;
use windows_sys::Win32::Devices::Communication::{
    COMMTIMEOUTS, DCB, GetCommState, NOPARITY, ONESTOPBIT, SetCommState, SetCommTimeouts,
};

/// The bits of the DCB, which the header declares as bit fields.
const BINARY: u32 = 1; // Windows has no other mode
const OUT_CTS_FLOW: u32 = 1 << 2;
const DTR_ENABLE: u32 = 1 << 4;
const RTS_ENABLE: u32 = 1 << 12;
const RTS_HANDSHAKE: u32 = 2 << 12;

/// The settings of the line now; an error when the handle is no serial port.
pub(super) fn state(port: &impl AsRawHandle) -> io::Result<DCB> {
    let mut dcb = DCB {
        DCBlength: size_of::<DCB>() as u32,
        ..DCB::default()
    };
    // SAFETY: the handle is open while `port` is borrowed, and `dcb` is a DCB with its length set.
    match unsafe { GetCommState(port.as_raw_handle(), &raw mut dcb) } {
        0 => Err(io::Error::last_os_error()),
        _ => Ok(dcb),
    }
}

/// Sets 8N1 at the given speed, with no translation of bytes and no flow control unless
/// `rtscts`, DTR and RTS on as an opened tty has them, and a read that ends as soon as one
/// byte is there.
pub(super) fn set_raw(port: &impl AsRawHandle, baud: u32, rtscts: bool) -> io::Result<()> {
    let mut dcb = state(port)?;
    dcb.BaudRate = baud;
    dcb.ByteSize = 8;
    dcb.Parity = NOPARITY;
    dcb.StopBits = ONESTOPBIT;
    dcb._bitfield = BINARY
        | DTR_ENABLE
        | if rtscts {
            OUT_CTS_FLOW | RTS_HANDSHAKE
        } else {
            RTS_ENABLE
        };
    // MAXDWORD twice and a constant below it: what is there at once, or else the first byte
    // that comes (the documentation of COMMTIMEOUTS).
    let times = COMMTIMEOUTS {
        ReadIntervalTimeout: u32::MAX,
        ReadTotalTimeoutMultiplier: u32::MAX,
        ReadTotalTimeoutConstant: u32::MAX - 1,
        WriteTotalTimeoutMultiplier: 0,
        WriteTotalTimeoutConstant: 0,
    };
    // SAFETY: the handle is open while `port` is borrowed, and both structures live through the calls.
    let ok = unsafe {
        SetCommState(port.as_raw_handle(), &raw const dcb) != 0
            && SetCommTimeouts(port.as_raw_handle(), &raw const times) != 0
    };
    if ok {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Gives the handle to tokio, whose named pipe is overlapped reads and writes on a completion
/// port and nothing that only a pipe has, as long as no pipe call is made. A handle that was
/// opened without `FILE_FLAG_OVERLAPPED` is an error: a completion port does not take it.
pub(super) fn into_async(port: OwnedHandle) -> io::Result<NamedPipeClient> {
    // SAFETY: the handle is open and nobody else owns it: `into_raw_handle` gave it away here.
    unsafe { NamedPipeClient::from_raw_handle(port.into_raw_handle()) }
}
