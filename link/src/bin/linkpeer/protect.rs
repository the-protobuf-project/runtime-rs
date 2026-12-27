//! The protection of a protected peer (docs/interop.md section 10): the key from the command
//! line, and the call that makes each new link a required side. It is a test peer: the key is on
//! its command line and protects nothing. The design needs an independent review (spec section 10).

use std::sync::OnceLock;

use link::core::{Core, Key};
use link::error::Error;

use crate::peer::Peer;

/// The key and the key id of the options `--key` and `--key-id`.
#[derive(Clone, Copy)]
#[cfg_attr(not(feature = "provider"), allow(dead_code))] // only a provider reads them
pub struct Protect {
    pub key: Key,
    pub key_id: u8,
}

static PROTECT: OnceLock<Protect> = OnceLock::new();

/// Whether this build has a crypto provider, so that `--key` can be honoured.
pub const AVAILABLE: bool = cfg!(feature = "provider");

/// Sets the protection of every link of this process; called once, before the banner.
pub fn set(p: Protect) {
    let _ = PROTECT.set(p);
}

/// The 32 bytes of a key of exactly 64 hex digits, byte 0 first.
pub fn parse_key(w: &str) -> Result<Key, String> {
    if w.len() != 64 || !w.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("bad key '{w}': 64 hex digits"));
    }
    let mut k = [0u8; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = u8::from_str_radix(&w[2 * i..2 * i + 2], 16).map_err(|e| e.to_string())?;
    }
    Ok(k)
}

/// Makes `core` a required side with the key of the process, if there is one; `Err` is the C
/// result of the failed call (interop.md section 10.3).
#[cfg(feature = "provider")]
pub fn enable(core: &mut Core<Peer>) -> Result<(), i32> {
    use link::core::Security;
    let Some(p) = PROTECT.get().copied() else {
        return Ok(());
    };
    let crypto = link::provider::Provider::new().map_err(|_| Error::Unsupported.code())?;
    let keys = move |id: u8| (id == p.key_id).then_some(p.key);
    core.enable_security(Security::new(crypto, p.key_id, keys))
        .map_err(|_| Error::BadState.code())
}

/// Without the provider no protection is possible, and `--key` was refused at the start.
#[cfg(not(feature = "provider"))]
pub fn enable(_: &mut Core<Peer>) -> Result<(), i32> {
    let _ = (PROTECT.get(), Error::Unsupported);
    Ok(())
}
