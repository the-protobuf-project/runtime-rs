//! One upload: the chunks from where the device is, the end, and the answer.

use std::time::SystemTime;

use link::error::{Error as Core, Status as Code};
use link::program::{LinkError, Method, Stream};
use prost::Message;
use tokio::time::sleep;

use crate::attempt::stamp;
use crate::run::Run;
use crate::status::duration;
use crate::steps::retry_after;
use crate::tpp::updates::v1 as pb;
use crate::{Error, Reason};

/// The chunk size when neither side has a wish.
pub(crate) const DEFAULT_CHUNK: usize = 192;
/// The largest chunk that a message holds.
pub(crate) const MAX_CHUNK: usize = 240;
/// Uploads in a row that bring the device no byte: then the run ends.
const MAX_IDLE: u32 = 3;

impl Run<'_> {
    /// Makes one UploadImage call from `offset`, which is what the device holds. A call that fails
    /// is in the record, and the next status says what it brought. The error is of the image or of
    /// a closed link.
    pub(crate) async fn upload(&mut self, offset: u64) -> Result<(), Error> {
        let (size, chunk) = (
            u64::from(self.release.manifest.image_size),
            self.chunk as u64,
        );
        let mut from = offset;
        if from >= size {
            from = (size - 1) / chunk * chunk; // the device has every byte and saw no end: the last chunk again brings it
        }
        (self.from, self.sent) = (offset, 0);
        self.rec.resent += self.high.saturating_sub(from);
        self.rec.segments += 1;
        self.rec.calls += 1;

        let answer = match self.transfer(from, size).await {
            Ok(a) => a,
            Err(Error::Link(e)) => {
                // A lost session and a device that still writes are pauses: they do not count towards a stall.
                if matches!(
                    e,
                    LinkError::Status(Code::UNAVAILABLE) | LinkError::Core(Core::NotOpen)
                ) {
                    self.sent = 0;
                }
                return self.call_failed("UploadImage", e).await;
            }
            Err(e) => return Err(e),
        };
        self.rec.last_byte = Some(SystemTime::now());
        if Reason::of(answer.reason).not_now() {
            self.sent = 0; // a pause, not an upload that brought nothing
            sleep(retry_after(duration(answer.retry_delay))).await;
        }
        Ok(())
    }

    /// The call: the chunks, the end of the stream, the answer.
    async fn transfer(&mut self, from: u64, size: u64) -> Result<pb::UploadImageResponse, Error> {
        let table = self.host.table.upload;
        let method = Method {
            deadline: self.opt.segment.min(table.deadline),
            ..table
        };
        let s = self.host.link.open_stream(method, &[]).await?;
        match self.chunks(&s, from, size).await {
            // The call is over with OK: the device answered before the end.
            Ok(()) | Err(Error::Link(LinkError::Core(Core::NotFound))) => {}
            Err(e) => return Err(e),
        }
        let b = s.result().await?;
        pb::UploadImageResponse::decode(&b[..]).map_err(|e| LinkError::Codec(e.to_string()).into())
    }

    /// Sends the image from `at` to its end, then the end of the stream.
    async fn chunks(&mut self, s: &Stream, mut at: u64, size: u64) -> Result<(), Error> {
        while at < size {
            let n = (size - at).min(self.chunk as u64);
            let mut data = vec![0; n as usize];
            self.release.image.read_at(at, &mut data)?;
            let q = pb::UploadImageRequest {
                attempt_id: self.rec.id as i32,
                offset: at as i64,
                data,
            };
            s.send(&q.encode_to_vec()).await?;
            stamp(&mut self.rec.first_byte);
            at += n;
            self.rec.bytes_sent += n;
            self.sent += n;
            self.high = self.high.max(at);
        }
        Ok(s.close_send().await?)
    }

    /// Counts the uploads in a row that sent chunks and brought the device no byte.
    pub(crate) fn stalled(&mut self, offset: u64) -> bool {
        if self.sent > 0 {
            self.idle = if offset > self.from { 0 } else { self.idle + 1 };
        }
        self.sent = 0;
        self.idle >= MAX_IDLE
    }
}
