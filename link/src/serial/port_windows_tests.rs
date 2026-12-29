//! The port over a named pipe, which stands for the line: Windows has no pseudo-terminal that
//! opens as a COM port. The reads and writes are the same; the settings of the line are not tested.

use std::fs::File;
use std::os::windows::io::OwnedHandle;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use tokio::time::timeout;

use super::*;

const T: Duration = Duration::from_secs(5);

fn pair(name: &str) -> (NamedPipeServer, Serial) {
    let path = format!(r"\\.\pipe\tpp-link-{}-{name}", std::process::id());
    let server = ServerOptions::new()
        .first_pipe_instance(true)
        .create(&path)
        .unwrap();
    let client: File = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_OVERLAPPED)
        .open(&path)
        .unwrap();
    (server, Serial::new(OwnedHandle::from(client), 128).unwrap())
}

async fn next(t: &mut Serial) -> Option<Event> {
    timeout(T, t.recv()).await.expect("no event in time")
}

#[tokio::test]
async fn a_stream_goes_both_ways() {
    let (mut line, mut port) = pair("both");
    assert_eq!(next(&mut port).await, Some(Event::Up { size: 128 }));
    let data: Vec<u8> = (0..=255u8).cycle().take(30_000).collect();
    let mut got = vec![0; data.len()];
    let (sent, read) = tokio::join!(port.send(&data), line.read_exact(&mut got));
    sent.unwrap();
    read.unwrap();
    assert_eq!(got, data);
    line.write_all(&[0x0D, 0x0A, 0x1A, 0x00]).await.unwrap();
    let ev = next(&mut port).await;
    assert_eq!(ev, Some(Event::Received(vec![0x0D, 0x0A, 0x1A, 0x00])));
    port.close().await.unwrap();
    assert_eq!(port.send(&[1]).await, Err(TransportError::Closed));
    assert_eq!(port.recv().await, None);
}

#[tokio::test]
async fn what_is_no_port_is_refused() {
    let o = Options::default();
    assert_eq!(device_path("COM12"), r"\\.\COM12");
    assert_eq!(device_path(r"\\.\COM12"), r"\\.\COM12");
    assert!(Serial::connect("COM_NOT_THERE", &o).await.is_err());
    assert!(Serial::using(&File::open("NUL").unwrap(), &o).is_err());
}
