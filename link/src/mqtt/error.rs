//! The errors of the MQTT 5 transport.

use core::fmt;

use crate::transport::MissingError;

/// Why an MQTT transport could not be made.
#[derive(Debug)]
pub enum MqttError {
    /// A setting breaks a rule of spec section 4.7 (a unit size below 20, a bad device_id or
    /// prefix, an in-flight limit outside 1 to 64): no connection is made.
    InvalidArgument(String),
    /// Something this build does not do, such as a `tls://` or `ws://` broker address.
    Unsupported(String),
    /// A required fact that this binding lacks (it is not reliable).
    Missing(MissingError),
    /// The transport, or the host it belongs to, is closed.
    Closed,
}

impl fmt::Display for MqttError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(s) => write!(f, "link/mqtt: invalid argument: {s}"),
            Self::Unsupported(s) => write!(f, "link/mqtt: unsupported: {s}"),
            Self::Missing(e) => e.fmt(f),
            Self::Closed => f.write_str("link/mqtt: closed"),
        }
    }
}

impl core::error::Error for MqttError {}

impl From<MissingError> for MqttError {
    fn from(e: MissingError) -> Self {
        Self::Missing(e)
    }
}

/// Shorthand for the error of a rule that a setting or a name breaks.
pub(crate) fn invalid<T>(what: impl Into<String>) -> Result<T, MqttError> {
    Err(MqttError::InvalidArgument(what.into()))
}
