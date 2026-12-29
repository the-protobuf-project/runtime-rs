//! The bytes of an image, read twice: once to check them and once to send them.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::sync::{Mutex, PoisonError};

use ring::digest::{Context, SHA256};

/// An image that can be read at any offset. Bytes in memory are one (`Vec<u8>`, `&'static [u8]`);
/// [`Release::open`](crate::Release::open) reads a file.
pub trait Image: Send + Sync {
    /// Fills `buf` with the bytes from `at`.
    fn read_at(&self, at: u64, buf: &mut [u8]) -> io::Result<()>;
}

impl<T: AsRef<[u8]> + Send + Sync> Image for T {
    fn read_at(&self, at: u64, buf: &mut [u8]) -> io::Result<()> {
        let from = usize::try_from(at)
            .ok()
            .and_then(|at| self.as_ref().get(at..)?.get(..buf.len()))
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(from);
        Ok(())
    }
}

/// An image in a file.
pub(crate) struct FileImage(pub(crate) Mutex<File>);

impl Image for FileImage {
    fn read_at(&self, at: u64, buf: &mut [u8]) -> io::Result<()> {
        let mut f = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        f.seek(SeekFrom::Start(at))?;
        f.read_exact(buf)
    }
}

/// The SHA-256 of the first `size` bytes of an image.
pub(crate) fn digest_of(image: &dyn Image, size: u32) -> io::Result<[u8; 32]> {
    let (mut h, mut buf, mut at) = (Context::new(&SHA256), vec![0; 64 << 10], 0);
    let size = u64::from(size);
    while at < size {
        let n = (size - at).min(buf.len() as u64) as usize;
        image.read_at(at, &mut buf[..n])?;
        h.update(&buf[..n]);
        at += n as u64;
    }
    Ok(finish(h))
}

/// The size and the SHA-256 of an image, for its [`Manifest`](crate::Manifest).
pub fn digest(mut image: impl Read) -> io::Result<(u32, [u8; 32])> {
    let (mut h, mut buf, mut size) = (Context::new(&SHA256), vec![0; 64 << 10], 0u64);
    loop {
        match image.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                h.update(&buf[..n]);
                size += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    match u32::try_from(size) {
        Ok(size) if size > 0 => Ok((size, finish(h))),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "an image has 1 byte to 4 GiB",
        )),
    }
}

fn finish(h: Context) -> [u8; 32] {
    let d = h.finish();
    std::array::from_fn(|i| d.as_ref()[i])
}
