//! Resolving the status of a call (protocol 5.2).
//!
//! The runtime reads the numbers a generated status table carries and never
//! `http.yaml`, so the Go and Rust runtimes agree by construction.

use crate::error::{Code, Error};
use crate::route::{CodeTable, MethodInfo, RouteTable};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};

/// How a call ended, in every form a transport needs.
#[derive(Debug, Clone)]
pub struct CallStatus {
    /// The gRPC code, `Ok` for a call that succeeded.
    pub code: Code,
    /// The HTTP status the call has or would have had: the success status for
    /// `Ok`, the resolved status of the failure otherwise.
    pub http: StatusCode,
    /// The WebSocket close code (protocol 6.4.8) of the method's table, `1000` for
    /// `Ok`.
    pub close: u16,
    /// The protocol 5.1 error object with its status resolved, so its envelope
    /// `code` is [`CallStatus::http`]; `None` for `Ok`.
    pub error: Option<Error>,
}

/// For a method and a result, the gRPC code, the HTTP status, the close code and
/// the error object.
///
/// A status a handler named explicitly on a successful reply is not known here:
/// the success status is the method's override, else the table's default.
pub fn call_status(
    table: &RouteTable,
    method: &MethodInfo,
    result: Result<(), &Error>,
) -> CallStatus {
    match result {
        Ok(()) => CallStatus {
            code: Code::Ok,
            http: success_status(table, method, None),
            close: close_code(table, method, 0),
            error: None,
        },
        Err(err) => {
            let mut err = err.clone();
            resolve_http(&mut err, table, Some(method));
            CallStatus {
                code: err.code,
                http: err.http,
                close: close_code(table, method, code_index(err.code)),
                error: Some(err),
            }
        }
    }
}

/// Sets the final HTTP status of a failure: the one named in code, then the
/// method's table, then the default. `method` is `None` for a failure that
/// arose before a method was chosen, to which no override applies.
pub(crate) fn resolve_http(err: &mut Error, table: &RouteTable, method: Option<&MethodInfo>) {
    let index = code_index(err.code);
    if err.names_http() {
        if (400..=599).contains(&err.http.as_u16()) {
            return;
        }
        tracing::warn!(
            status = err.http.as_u16(),
            code = err.code.as_str(),
            "ignoring a status set on a failed call outside 400-599"
        );
    }
    let default = err.code.http_status();
    let wanted = method
        .and_then(|m| table_of(table.statuses(), m))
        .map_or(default, |t| t[index]);
    let wanted = if (400..=599).contains(&wanted) {
        wanted
    } else {
        default
    };
    err.http = StatusCode::from_u16(wanted).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
}

/// The success status: the handler's when it named one, else the method's
/// override, else the table's default.
pub(crate) fn success_status(
    table: &RouteTable,
    method: &MethodInfo,
    explicit: Option<StatusCode>,
) -> StatusCode {
    if let Some(status) = explicit {
        return status;
    }
    let wanted = if method.success != 0 {
        method.success
    } else {
        table_of(table.statuses(), method).map_or(200, |t| t[0])
    };
    StatusCode::from_u16(wanted)
        .ok()
        .filter(|s| s.as_u16() >= 200)
        .unwrap_or(StatusCode::OK)
}

/// Adds `Grpc-Status` and `Grpc-Status-Name` unless the table turns them off.
pub(crate) fn stamp(table: &RouteTable, headers: &mut HeaderMap, code: Code) {
    if !table.status_headers() {
        return;
    }
    headers.insert(
        HeaderName::from_static("grpc-status"),
        HeaderValue::from((code as i32).unsigned_abs()),
    );
    headers.insert(
        HeaderName::from_static("grpc-status-name"),
        HeaderValue::from_static(code.as_str()),
    );
}

fn close_code(table: &RouteTable, method: &MethodInfo, index: usize) -> u16 {
    match table_of(table.close_codes(), method).map_or(0, |t| t[index]) {
        0 if index == 0 => 1000,
        0 => 4000 + index as u16,
        wanted => wanted,
    }
}

/// The table index of a code; one outside `1..=16` is `UNKNOWN`, so a failure
/// never indexes the success entry.
fn code_index(code: Code) -> usize {
    match code as i32 {
        n @ 1..=16 => n as usize,
        _ => Code::Unknown as usize,
    }
}

/// The method's table, or `None` when there are none (the defaults).
fn table_of(tables: &'static [CodeTable], method: &MethodInfo) -> Option<&'static CodeTable> {
    tables.get(usize::from(method.status)).or(tables.first())
}
