//! The version of an image.

use std::fmt;
use std::str::FromStr;

use crate::Error;

/// The version of an image: four numbers, compared from left to right, the build last.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// The major number.
    pub major: u8,
    /// The minor number.
    pub minor: u8,
    /// The revision.
    pub revision: u16,
    /// The build.
    pub build: u32,
}

impl Version {
    /// A version of four numbers.
    pub const fn new(major: u8, minor: u8, revision: u16, build: u32) -> Self {
        Self {
            major,
            minor,
            revision,
            build,
        }
    }

    pub(crate) fn bytes(self) -> [u8; 8] {
        let (r, b) = (self.revision.to_le_bytes(), self.build.to_le_bytes());
        [self.major, self.minor, r[0], r[1], b[0], b[1], b[2], b[3]]
    }

    pub(crate) fn from_bytes(b: [u8; 8]) -> Self {
        Self::new(
            b[0],
            b[1],
            u16::from_le_bytes([b[2], b[3]]),
            u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
        )
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}.{}.{}",
            self.major, self.minor, self.revision, self.build
        )
    }
}

impl FromStr for Version {
    type Err = Error;

    /// Reads `major.minor.revision.build`. Numbers left out at the end are 0.
    fn from_str(s: &str) -> Result<Self, Error> {
        const BAD: Error = Error::InvalidArgument("a version is up to four numbers with dots");
        fn number<T: FromStr>(p: Option<&str>) -> Result<T, Error> {
            let p = p.unwrap_or("0");
            if !p.bytes().all(|b| b.is_ascii_digit()) {
                return Err(BAD);
            }
            p.parse().map_err(|_| BAD)
        }
        let mut parts = s.split('.');
        let v = Self::new(
            number(parts.next())?,
            number(parts.next())?,
            number(parts.next())?,
            number(parts.next())?,
        );
        if parts.next().is_some() {
            return Err(BAD);
        }
        Ok(v)
    }
}
