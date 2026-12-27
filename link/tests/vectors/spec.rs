//! The link under test of a case: what the `link` lines say, with the defaults of
//! vectors.md section 2.

use std::collections::BTreeMap;

use link::core::{Config, Facts};

use crate::lex::{flag, hex_bytes, hex32, num};

/// The settings, the facts of the transport and whether the case needs security.
pub struct LinkSpec {
    pub config: Config,
    pub facts: Facts,
    pub security: bool,
    /// The key id of this side's own handshakes and the keys it holds (vectors.md, protected sessions).
    pub key_id: u8,
    pub keys: Vec<(u8, [u8; 32])>,
}

type Keys = BTreeMap<String, String>;

fn take<T>(
    k: &mut Keys,
    name: &str,
    f: fn(&str) -> Result<T, String>,
) -> Result<Option<T>, String> {
    match k.remove(name) {
        None => Ok(None),
        Some(v) => f(&v).map(Some).map_err(|e| format!("{name}: {e}")),
    }
}

fn list<T>(v: &str, name: &str, f: fn(&str) -> Result<T, String>) -> Result<Vec<T>, String> {
    v.split(',')
        .map(|d| f(d).map_err(|e| format!("{name}: {e}")))
        .collect()
}

fn codec(s: &str) -> Result<u8, String> {
    num(s)
        .ok()
        .and_then(|n| u8::try_from(n).ok())
        .ok_or(format!("bad codec id {s:?}"))
}

/// One `ID:KEY` of the keys list: the id in decimal, the key as 64 hex digits.
fn key_entry(s: &str) -> Result<(u8, [u8; 32]), String> {
    let (id, key) = s
        .split_once(':')
        .ok_or(format!("expected ID:KEY in {s:?}"))?;
    let id = num(id).ok().and_then(|n| u8::try_from(n).ok());
    let key = hex_bytes(key)
        .ok()
        .and_then(|b| <[u8; 32]>::try_from(b).ok());
    id.zip(key).ok_or(format!("bad key entry {s:?}"))
}

/// Turns the keys of the link lines into a spec; a key that is not part of
/// "linkvec 1" is an error that names it.
pub fn build(mut k: Keys) -> Result<LinkSpec, String> {
    let mut c = Config {
        max_packet: 244,
        channels: 4,
        max_message: 1024,
        rx_slots: 2,
        tx_slots: 2,
        max_calls: 4,
        frag_window: 8,
        reassembly_timeout_ms: 3000,
        setup_timeout_ms: 10000,
        ..Config::default()
    };
    let mut f = Facts {
        mtu: 20,
        boundaries: true,
        integrity: true,
        ordered: true,
        reliable: true,
    };
    let ints: [(&str, &mut usize); 14] = [
        ("max_packet", &mut c.max_packet),
        ("mtu", &mut f.mtu),
        ("channels", &mut c.channels),
        ("max_message", &mut c.max_message),
        ("rx_slots", &mut c.rx_slots),
        ("tx_slots", &mut c.tx_slots),
        ("max_calls", &mut c.max_calls),
        ("frag_window", &mut c.frag_window),
        ("ack_timeout", &mut c.ack_timeout_ms),
        ("retries", &mut c.retries),
        ("reassembly_timeout", &mut c.reassembly_timeout_ms),
        ("setup_timeout", &mut c.setup_timeout_ms),
        ("names", &mut c.names_count),
        ("stream_window", &mut c.stream_window),
    ];
    for (name, dst) in ints {
        if let Some(v) = take(&mut k, name, num)? {
            *dst = v;
        }
    }
    let flags: [(&str, &mut bool); 4] = [
        ("boundaries", &mut f.boundaries),
        ("integrity", &mut f.integrity),
        ("ordered", &mut f.ordered),
        ("reliable", &mut f.reliable),
    ];
    for (name, dst) in flags {
        if let Some(v) = take(&mut k, name, flag)? {
            *dst = v;
        }
    }
    if let Some(v) = k.remove("digests").filter(|v| v != "-") {
        c.names_digests = list(&v, "digests", hex32)?;
    }
    if let Some(v) = take(&mut k, "schema", hex32)? {
        c.schema_digest = v;
    }
    if let Some(v) = k.remove("codecs") {
        c.codecs = list(&v, "codecs", codec)?;
    }
    let security = match k.remove("security").as_deref() {
        None | Some("off") => false,
        Some("required") => true,
        Some(v) => return Err(format!("security: expected off or required, found {v:?}")),
    };
    let key_id = match k.remove("key_id") {
        None => 0,
        Some(v) => num(&v)
            .ok()
            .and_then(|n| u8::try_from(n).ok())
            .ok_or(format!("key_id: bad key id {v:?}"))?,
    };
    let keys = match k.remove("keys") {
        None => Vec::new(),
        Some(v) => list(&v, "keys", key_entry)?,
    };
    if let Some(key) = k.keys().next() {
        return Err(format!("unknown link key {key:?}"));
    }
    Ok(LinkSpec {
        config: c,
        facts: f,
        security,
        key_id,
        keys,
    })
}
