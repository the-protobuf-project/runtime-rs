//! The three Noise sequences of the handshake, one for each message that a side builds or reads
//! (spec section 10.3): they return the SECURE payload to send or the ACK status to answer with.

use alloc::vec::Vec;

use super::crypto::CryptoError;
use super::noise::Handshake;
use super::prologue::{Side, prologue};
use super::state::{SUITE, SecState};
use crate::core::status::*;

/// The payload of a SECURE message of suite 1: suite, key_id, one Noise message.
const SECURE_SIZE: usize = 50;

/// The ACK status that a failure of the interface or of the peer's message is answered with.
fn status_of(e: CryptoError) -> u8 {
    match e {
        CryptoError::Auth | CryptoError::Rejected => ACK_AUTH,
        CryptoError::Failed => ACK_UNSUPPORTED,
    }
}

/// Initiator: looks up the own key and writes message 1; the error is the status of a side that
/// does not start.
pub fn build_first(sec: &mut SecState, init: &Side, resp: &Side) -> Result<Vec<u8>, u8> {
    let kid = sec.key_id;
    let Some(mut psk) = sec.keys.key(kid) else {
        return Err(ACK_UNKNOWN_ID);
    };
    let pro = prologue(SUITE, kid, init, resp);
    let c = &mut *sec.crypto;
    let mut out = alloc::vec![SUITE, kid];
    let r = Handshake::new(c, &pro).and_then(|mut hs| {
        let w = hs.write_first(c, &psk, &[], &mut out);
        w.inspect_err(|_| hs.clear(c)).map(|()| hs)
    });
    c.wipe(&mut psk);
    r.map(|hs| sec.hs = Some(hs)).map_err(|_| ACK_UNSUPPORTED)?;
    Ok(out)
}

/// Responder: the checks of step 2 on message 1, then message 2 and the Split.
pub fn respond(sec: &mut SecState, p: &[u8], init: &Side, resp: &Side) -> Result<Vec<u8>, u8> {
    if p.len() < 2 {
        return Err(ACK_MALFORMED);
    }
    if p[0] != SUITE {
        return Err(ACK_UNSUPPORTED);
    }
    let Some(mut psk) = sec.keys.key(p[1]) else {
        return Err(ACK_UNKNOWN_ID);
    };
    if p.len() != SECURE_SIZE {
        sec.crypto.wipe(&mut psk);
        return Err(ACK_MALFORMED);
    }
    let c = &mut *sec.crypto;
    let hs = Handshake::new(c, &prologue(SUITE, p[1], init, resp));
    let mut hs = match hs {
        Ok(hs) => hs,
        Err(e) => {
            c.wipe(&mut psk);
            return Err(status_of(e));
        }
    };
    let read = hs.read_first(c, &psk, &p[2..]);
    c.wipe(&mut psk);
    let mut out = alloc::vec![SUITE, p[1]];
    let keys = read
        .and_then(|_| hs.write_second(c, &[], &mut out))
        .and_then(|()| hs.split(c));
    match keys {
        Ok((k1, k2)) => {
            (sec.tx_key, sec.rx_key) = (Some(k2), Some(k1));
            Ok(out)
        }
        Err(e) => {
            hs.clear(c);
            Err(status_of(e))
        }
    }
}

/// Initiator: the checks of step 3 on message 2 and the Split.
pub fn finish(sec: &mut SecState, p: &[u8]) -> Result<(), u8> {
    if p.len() < 2 {
        return Err(ACK_MALFORMED);
    }
    if p[0] != SUITE {
        return Err(ACK_UNSUPPORTED);
    }
    if p[1] != sec.key_id {
        return Err(ACK_UNKNOWN_ID);
    }
    if p.len() != SECURE_SIZE {
        return Err(ACK_MALFORMED);
    }
    let Some(mut hs) = sec.hs.take() else {
        return Err(ACK_UNSUPPORTED);
    };
    let c = &mut *sec.crypto;
    let keys = hs.read_second(c, &p[2..]).and_then(|_| hs.split(c));
    match keys {
        Ok((k1, k2)) => {
            (sec.tx_key, sec.rx_key) = (Some(k1), Some(k2));
            Ok(())
        }
        Err(e) => {
            hs.clear(c);
            Err(status_of(e))
        }
    }
}
