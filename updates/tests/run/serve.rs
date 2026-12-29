//! The service of the device.

use std::sync::Arc;

use link::codec::Prost;
use link::error::Status as Code;
use link::program::typed::{Receiver, serve_client_stream, serve_server_stream, serve_typed};
use link::program::{Link, LinkError, Stop};
use updates::tpp::updates::v1 as pb;
use updates::{AttemptStatus, Decision, Manifest, Reason, Signed, State, Table, Version};

use super::device::{Device, Held};

const CHUNK_SIZE: i32 = 64;
/// The pause that a busy device asks for.
const RETRY: Option<prost_types::Duration> = Some(prost_types::Duration {
    seconds: 0,
    nanos: 20_000_000,
});

pub fn serve(d: &Arc<Device>, l: &dyn Link) -> Result<[Stop; 8], LinkError> {
    let t = Table::default();
    macro_rules! unary {
        ($m:expr, $f:ident) => {{
            let d = d.clone();
            serve_typed(l, $m, Prost, move |q| std::future::ready(d.$f(q)))?
        }};
    }
    let (up, past) = (d.clone(), d.clone());
    Ok([
        unary!(t.inspect, inspect),
        unary!(t.offer, offer),
        serve_client_stream(l, t.upload, Prost, move |rx| up.clone().upload(rx))?,
        unary!(t.apply, apply),
        unary!(t.confirm, confirm),
        unary!(t.revert, revert),
        unary!(t.cancel, cancel),
        serve_server_stream(l, t.history, Prost, move |q, tx| {
            past.clone().history(q, tx)
        })?,
    ])
}

fn version(v: Version) -> Option<pb::Version> {
    Some(pb::Version {
        major: v.major.into(),
        minor: v.minor.into(),
        revision: v.revision.into(),
        build: v.build.into(),
    })
}

pub fn wire(a: &AttemptStatus) -> Option<pb::AttemptStatus> {
    Some(pb::AttemptStatus {
        attempt_id: a.id as i32,
        state: a.state.0.into(),
        reason: a.reason.0.into(),
        offset: a.offset as i64,
        size: a.size as i64,
        previous_version: version(a.from),
        target_version: version(a.to),
        image_digest: a.image_digest.to_vec(),
        ..pb::AttemptStatus::default()
    })
}

/// Counts one "not now", while there are any.
fn busy(left: &mut u32) -> bool {
    left.checked_sub(1).map(|n| *left = n).is_some()
}

impl Device {
    fn inspect(
        &self,
        _: pb::InspectUpdateStatusRequest,
    ) -> Result<pb::InspectUpdateStatusResponse, Code> {
        Ok(pb::InspectUpdateStatusResponse {
            attempt: wire(&self.latest().status),
            device: Some(pb::DeviceInfo {
                product_id: vec![0; 16],
                running_version: version(self.memory().running),
                max_chunk: CHUNK_SIZE,
                ..pb::DeviceInfo::default()
            }),
        })
    }

    fn offer(&self, q: pb::OfferUpdateRequest) -> Result<pb::OfferUpdateResponse, Code> {
        let s = q.manifest.unwrap_or_default();
        let id = q.attempt_id as u32;
        let mut m = self.memory();
        let answer = |d: Decision, a: &AttemptStatus| pb::OfferUpdateResponse {
            decision: d.0.into(),
            state: a.state.0.into(),
            offset: a.offset as i64,
            chunk_size: CHUNK_SIZE,
            ..pb::OfferUpdateResponse::default()
        };
        if let Some(a) = m.log.iter().find(|a| a.status.id == id) {
            if a.body != s.body {
                return Err(Code::ALREADY_EXISTS);
            }
            return Ok(answer(Decision::ALREADY_ACCEPTED, &a.status));
        }
        let signed = Signed {
            body: s
                .body
                .clone()
                .try_into()
                .map_err(|_| Code::INVALID_ARGUMENT)?,
            key_id: 0,
            signature: s.signature.try_into().map_err(|_| Code::INVALID_ARGUMENT)?,
        };
        let manifest = Manifest::decode(&s.body).map_err(|_| Code::INVALID_ARGUMENT)?;
        let why = if busy(&mut m.busy_offers) {
            Reason::BUSY
        } else if signed.verify(&m.key).is_err() {
            Reason::BAD_SIGNATURE
        } else if manifest.version < m.running {
            Reason::DOWNGRADE
        } else {
            let status = AttemptStatus {
                id,
                size: manifest.image_size.into(),
                from: m.running,
                to: manifest.version,
                image_digest: manifest.image_digest,
                ..AttemptStatus::default()
            };
            m.log.push(Held {
                status,
                body: s.body,
                slot: Vec::new(),
            });
            self.set(&mut m, id, State::OFFERED, Reason::NONE);
            return Ok(answer(Decision::ACCEPTED, &m.log.last().unwrap().status));
        };
        Ok(pb::OfferUpdateResponse {
            decision: Decision::REFUSED.0.into(),
            reason: why.0.into(),
            retry_delay: RETRY,
            ..pb::OfferUpdateResponse::default()
        })
    }

    async fn upload(
        self: Arc<Self>,
        rx: Receiver<pb::UploadImageRequest, Prost>,
    ) -> Result<pb::UploadImageResponse, Code> {
        let mut out = pb::UploadImageResponse::default();
        let mut first = true;
        while let Some(q) = rx.recv().await? {
            if first && busy(&mut self.memory().busy_uploads) {
                out.reason = Reason::BUSY.0.into();
                out.retry_delay = RETRY;
                return Ok(out); // before the end of the stream
            }
            first = false;
            self.chunk(q, &mut out)?;
        }
        Ok(out)
    }

    /// Takes one chunk.
    fn chunk(
        &self,
        q: pb::UploadImageRequest,
        out: &mut pb::UploadImageResponse,
    ) -> Result<(), Code> {
        let mut m = self.memory();
        let deaf = m.deaf;
        let a = m.log.last_mut().ok_or(Code::NOT_FOUND)?;
        if a.status.id != q.attempt_id as u32 {
            return Err(Code::NOT_FOUND);
        }
        if a.status.state.0 >= State::VERIFYING.0 {
            return Err(Code::FAILED_PRECONDITION);
        }
        let held = a.slot.len() as i64;
        if q.offset > held {
            return Err(Code::OUT_OF_RANGE);
        }
        if !deaf && q.offset == held {
            a.slot.extend(q.data);
            a.status.state = State::DOWNLOADING;
            a.status.offset = a.slot.len() as u64;
        }
        out.attempt_id = q.attempt_id;
        out.stored_offset = a.slot.len() as i64;
        if a.status.offset == a.status.size {
            self.verify(&mut m);
        }
        Ok(())
    }
}
