//! The names of the files: results, events, ACK statuses.

use link::core::EventCode;
use link::error::Error;

/// Every local result, to find one by its name.
pub const ERRORS: [Error; 12] = [
    Error::WouldBlock,
    Error::InvalidArgument,
    Error::BufferTooSmall,
    Error::BadState,
    Error::NotOpen,
    Error::UnknownId,
    Error::TooLarge,
    Error::NoCodec,
    Error::NotFound,
    Error::Busy,
    Error::NoHandler,
    Error::Unsupported,
];

/// The ACK statuses by number, as the files write them.
pub const ACK_STATUSES: [&str; 9] = [
    "OK",
    "BUSY",
    "TOO_LARGE",
    "UNKNOWN_ID",
    "UNSUPPORTED",
    "NOT_OPEN",
    "NO_HANDLER",
    "MALFORMED",
    "AUTH",
];

const EVENTS: [EventCode; 14] = [
    EventCode::Open,
    EventCode::Lost,
    EventCode::CanSend,
    EventCode::NamesDiffer,
    EventCode::SchemasDiffer,
    EventCode::Incompatible,
    EventCode::NoCodec,
    EventCode::NotOpen,
    EventCode::CallCancelled,
    EventCode::CallExpired,
    EventCode::RequestEnd,
    EventCode::StreamFailed,
    EventCode::SecurityRefused,
    EventCode::SecurityDiffers,
];

/// Whether the files know an event of this name.
pub fn known_event(name: &str) -> bool {
    EVENTS.iter().any(|e| e.name() == name)
}

/// The name of a RESULT token that a call returned.
pub fn result_name(r: &Result<(), Error>) -> &'static str {
    r.as_ref().err().map_or("OK", |e| e.name())
}

/// Reads a RESULT token. For a handler the name MALFORMED is accepted and means
/// INVALID_ARGUMENT (vectors.md section 2).
pub fn parse_result(tokens: &[String], handler: bool) -> Result<String, String> {
    let [name] = tokens else {
        return Err(format!(
            "expected one RESULT, found {} tokens",
            tokens.len()
        ));
    };
    if handler && name == "MALFORMED" {
        return Ok("INVALID_ARGUMENT".into());
    }
    let usable = |e: &&Error| !matches!(e, Error::BufferTooSmall | Error::BadState);
    if name == "OK" || ERRORS.iter().filter(usable).any(|e| e.name() == name) {
        return Ok(name.clone());
    }
    Err(format!("not a RESULT of linkvec 1: {name:?}"))
}

/// The handler result a RESULT name stands for: none for OK.
pub fn handler_result(name: &str) -> Option<Error> {
    ERRORS.iter().copied().find(|e| e.name() == name)
}
