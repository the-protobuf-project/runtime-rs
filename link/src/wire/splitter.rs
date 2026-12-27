//! The stream splitter (spec section 4.4).

use alloc::vec::Vec;

use super::cobs::{decode_cobs, encoded_size};
use super::crc::TRAILER_SIZE;
use super::drop::DropReason;

/// Cuts a byte stream into frames and decodes them (spec section 4.4).
///
/// It keeps one buffer of at most Fmax bytes and resynchronises at the next zero
/// byte after garbage.
#[derive(Debug)]
pub struct Splitter {
    fmax: usize,
    buf: Vec<u8>,
    out: Vec<u8>,
    overflow: bool,
}

impl Splitter {
    /// A splitter for a binding whose own `max_packet` is `max_packet`; `with_crc`
    /// adds the 4 trailer bytes to the size of a frame.
    pub fn new(max_packet: usize, with_crc: bool) -> Self {
        let n = max_packet + if with_crc { TRAILER_SIZE } else { 0 };
        let fmax = encoded_size(n);
        Self {
            fmax,
            buf: Vec::with_capacity(fmax),
            out: Vec::with_capacity(fmax),
            overflow: false,
        }
    }

    /// Fmax: the largest frame the splitter accepts, counting code bytes and not
    /// the delimiter.
    pub fn max_frame(&self) -> usize {
        self.fmax
    }

    /// Hands over a chunk of the stream. For each delimiter it calls `emit` once:
    /// with the decoded content, or with the reason COBS, FRAME_TOO_LONG or
    /// EMPTY_FRAME. The content is valid until `emit` returns.
    pub fn feed(&mut self, mut chunk: &[u8], mut emit: impl FnMut(Result<&[u8], DropReason>)) {
        while let Some(z) = chunk.iter().position(|&b| b == 0) {
            self.add(&chunk[..z]);
            chunk = &chunk[z + 1..];
            self.end(&mut emit);
        }
        self.add(chunk);
    }

    /// Appends bytes other than 00 to the frame; the bytes past Fmax set the
    /// overflow flag and are discarded until the next delimiter.
    fn add(&mut self, p: &[u8]) {
        let room = self.fmax - self.buf.len();
        if p.len() > room {
            self.buf.extend_from_slice(&p[..room]);
            self.overflow = true;
        } else {
            self.buf.extend_from_slice(p);
        }
    }

    /// Handles a delimiter: classifies the frame and clears the state before
    /// `emit` runs, so that the next frame starts clean whatever `emit` does.
    fn end(&mut self, emit: &mut impl FnMut(Result<&[u8], DropReason>)) {
        let (empty, too_long) = (self.buf.is_empty(), self.overflow);
        self.out.clear();
        let decoded = !empty && !too_long && decode_cobs(&mut self.out, &self.buf).is_ok();
        self.reset();
        emit(if too_long {
            Err(DropReason::FrameTooLong)
        } else if empty {
            Err(DropReason::EmptyFrame)
        } else if !decoded {
            Err(DropReason::Cobs)
        } else if self.out.is_empty() {
            Err(DropReason::EmptyFrame) // the frame 01 decodes to zero bytes
        } else {
            Ok(&self.out)
        });
    }

    /// Clears the partial frame, as after an idle gap or a transport down.
    pub fn reset(&mut self) {
        self.buf.clear();
        self.overflow = false;
    }
}
