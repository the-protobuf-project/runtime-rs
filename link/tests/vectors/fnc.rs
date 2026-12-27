//! The function cases of the frame layer: `crc`, `cobs_encode`, `cobs_decode`.

use link::wire::{append_cobs, checksum, decode_cobs};

use crate::lex::{Args, explain, hex_bytes, hex32, show, split_arrow};
use crate::model::{FnCase, Line};

/// The keywords that start a function case.
pub fn is_function(keyword: &str) -> bool {
    matches!(keyword, "crc" | "cobs_encode" | "cobs_decode")
}

/// Turns a function line into the check it states.
pub fn parse(l: &Line) -> Result<FnCase, String> {
    let (front, back) = split_arrow(&l.tokens[1..]).ok_or("expected '-> RESULT'")?;
    let [want] = back else {
        return Err("expected '-> RESULT'".into());
    };
    match l.tokens[0].as_str() {
        "crc" => crc(front, want),
        "cobs_encode" => encode(front, want),
        _ => decode(front, want),
    }
}

fn crc(front: &[String], want: &str) -> Result<FnCase, String> {
    let mut kv = Args::new(front)?;
    let prefix = hex_bytes(&kv.need("prefix"))?;
    let packet = hex_bytes(&kv.need("packet"))?;
    kv.done()?;
    let want = hex32(want)?;
    Ok(Box::new(move || match checksum(&prefix, &packet) {
        got if got == want => Ok(()),
        got => Err(format!("crc: expected {want:08X}, got {got:08X}")),
    }))
}

fn one_input(front: &[String]) -> Result<Vec<u8>, String> {
    match front {
        [s] => hex_bytes(s),
        _ => Err("expected one byte string before '->'".into()),
    }
}

fn encode(front: &[String], want: &str) -> Result<FnCase, String> {
    let (input, want) = (one_input(front)?, hex_bytes(want)?);
    Ok(Box::new(move || {
        let mut got = Vec::new();
        append_cobs(&mut got, &input);
        if got == want {
            Ok(())
        } else {
            Err(format!("cobs_encode: {}", explain(&want, &got)))
        }
    }))
}

fn decode(front: &[String], want: &str) -> Result<FnCase, String> {
    let input = one_input(front)?;
    let want = if want == "ERROR" {
        None
    } else {
        Some(hex_bytes(want)?)
    };
    Ok(Box::new(move || {
        let mut got = Vec::new();
        match (decode_cobs(&mut got, &input), &want) {
            (Err(_), None) => Ok(()),
            (Ok(()), None) => Err(format!("cobs_decode: expected ERROR, got {}", show(&got))),
            (Err(_), Some(w)) => Err(format!("cobs_decode: expected {}, got ERROR", show(w))),
            (Ok(()), Some(w)) if *w == got => Ok(()),
            (Ok(()), Some(w)) => Err(format!("cobs_decode: {}", explain(w, &got))),
        }
    }))
}
