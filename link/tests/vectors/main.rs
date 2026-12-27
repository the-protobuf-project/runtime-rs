//! The runner of the shared vectors: it reads the .linkvec files of
//! `testdata/vectors` (format "linkvec 1" of vectors.md), runs each case and
//! compares what the file states. One test for each file, and one that adds the
//! files up and prints the table.

mod blocks;
mod ctx;
mod dir;
mod exec;
mod fnc;
mod got;
mod lex;
mod links;
mod model;
mod names;
mod report;
mod run;
mod secrun;
mod sha256;
mod spec;
mod steps;
mod steps_app;
mod steps_call;
mod steps_check;

use std::path::PathBuf;

use model::Summary;

/// The folder of the vector files: `LINK_VECTORS` or `testdata/vectors`.
fn vector_dir() -> PathBuf {
    match std::env::var_os("LINK_VECTORS") {
        Some(d) => PathBuf::from(d),
        None => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testdata/vectors"),
    }
}

fn run_file(name: &str) -> Summary {
    dir::run_file(&vector_dir().join(name)).unwrap_or_else(|e| panic!("{e}"))
}

macro_rules! file_tests {
    ($($test:ident => $file:literal),* $(,)?) => {$(
        #[test]
        fn $test() {
            let s = run_file($file);
            assert_eq!(s.failed, 0, "{}:\n{}", $file, s.failures.join("\n"));
            assert_eq!(s.cases, s.passed + s.skipped);
        }
    )*};
}

file_tests! {
    bad_input => "bad_input.linkvec",
    calls => "calls.linkvec",
    crc_binding => "crc_binding.linkvec",
    examples => "examples.linkvec",
    fragments => "fragments.linkvec",
    frame => "frame.linkvec",
    handshake => "handshake.linkvec",
    reliability => "reliability.linkvec",
    scheduler => "scheduler.linkvec",
    security => "security.linkvec",
    security_streaming => "security_streaming.linkvec",
    sequence => "sequence.linkvec",
    session => "session.linkvec",
    setup => "setup.linkvec",
    stream => "stream.linkvec",
    streaming => "streaming.linkvec",
}

#[test]
fn the_files_are_the_ones_that_were_copied() {
    dir::verify_sums(&vector_dir()).unwrap_or_else(|e| panic!("{e}"));
}

#[test]
fn the_table() {
    let sums = dir::run_dir(&vector_dir()).unwrap_or_else(|e| panic!("{e}"));
    let table = dir::table(&sums);
    println!("{table}");
    let total = sums.iter().map(|s| s.cases).sum::<usize>();
    assert_eq!(total, 1665, "{table}");
    assert!(sums.iter().all(|s| s.failed == 0), "{table}");
    let passed = sums.iter().map(|s| s.passed).sum::<usize>();
    let skipped = sums.iter().map(|s| s.skipped_security).sum::<usize>();
    let want = if secrun::RUNS { (1665, 0) } else { (1476, 189) };
    assert_eq!((passed, skipped), want, "{table}");
    if let Some(path) = std::env::var_os("LINK_VEC_REPORT") {
        std::fs::write(path, report::markdown(&sums)).expect("write the report");
    }
}
