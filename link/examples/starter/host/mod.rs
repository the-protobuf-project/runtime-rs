//! The host of the starter: eight phases against any device that serves the starter
//! Thermometer (the C and the C++ device of runtime-cpp, the Go device, the device of this
//! folder), over any link made with [`config`].
//!
//! Every line of a run begins with `host: `; they are the lines of the Go host and the C host,
//! which the scripts of the C starter check.

mod ends;
mod phases;
mod readings;
mod replay;

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use link::codec::Prost;
use link::core::Config;
use link::program::{Link, LinkError};

use super::generated::host::acme::thermo::v1::thermometer_link::Thermometer;
use super::generated::host::link_table as table;
use readings::Readings;

/// The number of phases of [`run`].
pub const PHASES: usize = 8;

/// How long one phase waits for the device.
const TIMEOUT: Duration = Duration::from_secs(10);

/// What a phase returns: the failure, as the line of the transcript says it.
type Outcome = Result<(), String>;

/// The first line of a run: the program and the two ends.
pub fn banner(local: &str, remote: &str) -> String {
    format!("starter_host (Rust, runtime-rs), UDP {local} to {remote}")
}

/// What the generated table of the host holds; a device prints the same numbers.
pub fn table_line() -> String {
    format!(
        "table: {} names, names digest 0x{:08x}, schema digest 0x{:08x}",
        table::NAMES_COUNT,
        table::NAMES_DIGESTS[table::NAMES_DIGESTS.len() - 1],
        table::SCHEMA_DIGEST
    )
}

/// The settings of a host link: the table of the starter on the defaults of the runtime.
/// Make the link with them, so that the ids are the table's.
pub fn config() -> Config {
    table::config(Config::default())
}

/// One run of the phases over one link.
struct Host<'a> {
    link: Arc<dyn Link>,
    svc: Thermometer<Prost>,
    out: &'a mut dyn Write,
    rd: Arc<Readings>,
}

/// The code of a status that the device answered; any other error is a failure of the run.
fn code(e: &LinkError) -> Result<u8, String> {
    match e {
        LinkError::Status(s) => Ok(s.0),
        other => Err(other.to_string()),
    }
}

/// A failed check: what was seen, and the error of the link when there was one.
fn problem(seen: String, err: Option<String>) -> String {
    err.map_or(seen.clone(), |e| format!("{seen}: {e}"))
}

impl Host<'_> {
    /// Writes one line of the transcript.
    fn say(&mut self, line: impl AsRef<str>) {
        let _ = writeln!(self.out, "host: {}", line.as_ref());
    }
}

/// Runs the phases over `link`, which must have been made with [`config`]. It writes the
/// lines of the run to `out` and returns `Ok` when every check held, else the failure, which
/// names the phase. It does not close the link.
pub async fn run(link: &Arc<dyn Link>, out: &mut dyn Write) -> Outcome {
    let svc = Thermometer::using(link, Prost);
    let mut sub = svc.publish_reading.subscribe().map_err(|e| e.to_string())?;
    let rd = Arc::new(Readings::new());
    let collector = {
        let rd = rd.clone();
        tokio::spawn(async move {
            while let Some(m) = sub.next().await {
                rd.add(m.value);
            }
        })
    };
    let mut h = Host {
        link: link.clone(),
        svc,
        out,
        rd,
    };
    h.say(table_line());
    let result = h.phases().await;
    collector.abort();
    result
}

impl Host<'_> {
    async fn phases(&mut self) -> Outcome {
        for i in 0..PHASES {
            let r = match i {
                0 => self.open().await,
                1 => self.readings().await,
                2 => self.configure().await,
                3 => self.edges().await,
                4 => self.replay().await,
                5 => self.refused().await,
                6 => self.cancel().await,
                _ => self.deadline().await,
            };
            if let Err(e) = r {
                self.say(format!("FAILED in phase {i}: {e}"));
                return Err(format!("phase {i}: {e}"));
            }
        }
        self.say(format!("all {PHASES} phases passed"));
        Ok(())
    }
}
