//! A host link and a device on the generated code, over the memory transport, with the lines
//! the device said.

use std::sync::{Arc, Mutex};

use link::memory::{Wire, WireOptions};
use link::program::{Link, connect};

use crate::starter::device::{self, Device, Running};
use crate::starter::host;

/// The two ends, the lines of the device so far, and the device (running while this is kept).
pub struct Rig {
    pub host: Arc<dyn Link>,
    pub said: Arc<Mutex<Vec<String>>>,
    _wire: Wire,
    _running: Running,
}

/// A device that serves and publishes, and a host link to it, both open or opening.
pub fn rig() -> Rig {
    let wire = Wire::new(WireOptions::default());
    let host = connect(wire.a(), host::config()).unwrap();
    let dl = connect(wire.b(), device::config()).unwrap();
    let said = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = said.clone();
    let dev = Device::new(&dl, move |l| sink.lock().unwrap().push(l));
    let running = dev.start().unwrap();
    // The device's link must outlive the test, as the device does.
    std::mem::forget(dl);
    Rig {
        host,
        said,
        _wire: wire,
        _running: running,
    }
}

impl Rig {
    /// The lines the device said so far.
    pub fn device_lines(&self) -> Vec<String> {
        self.said.lock().unwrap().clone()
    }
}

/// How many lines of `lines` contain `s`.
pub fn has(lines: &[String], s: &str) -> usize {
    lines.iter().filter(|l| l.contains(s)).count()
}
