//! The parse of the steps on_request and call.

use crate::lex::Args;
use crate::names::parse_result;
use crate::steps::{Op, arrow};
use crate::steps_app::{int, payload};

pub fn on_request(a: &[String]) -> Result<Op, String> {
    let (front, back) = arrow(a)?;
    let want = parse_result(back, true)?;
    let reply = match front.split_first() {
        None => None,
        Some((r, rest)) if r == "reply" => {
            let mut kv = Args::new(rest)?;
            let status = int(&mut kv, "status") as u32;
            let p = payload(&mut kv);
            kv.done()?;
            Some((status, p))
        }
        Some(_) => {
            return Err("expected 'reply status=N payload=BYTES' or nothing before '->'".into());
        }
    };
    Ok(Op::OnRequest { reply, want })
}

pub fn call(a: &[String]) -> Result<Op, String> {
    let (front, back) = arrow(a)?;
    if back.is_empty() || back.len() > 2 {
        return Err("expected '-> RESULT' or '-> OK call=N'".into());
    }
    let want_call = if back.len() == 2 {
        let mut kv = Args::new(&back[1..])?;
        if back[0] != "OK" {
            return Err("only OK carries call=N".into());
        }
        let n = int(&mut kv, "call") as u32;
        kv.done()?;
        Some(n)
    } else {
        None
    };
    let want = parse_result(&back[..1], false)?;
    let mut kv = Args::new(front)?;
    let (ch, id, deadline) = (
        int(&mut kv, "ch"),
        int(&mut kv, "id"),
        int(&mut kv, "deadline"),
    );
    let payload = payload(&mut kv);
    kv.done()?;
    Ok(Op::Call {
        ch,
        id: id as u32,
        deadline: deadline as u32,
        payload,
        want,
        want_call,
    })
}
