//! Files, checksums and tables: what runs every vector file of a folder.

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use crate::blocks;
use crate::model::{Case, Kind, LinkCase, Outcome, SKIP_NOT_IMPLEMENTED, SKIP_SECURITY, Summary};
use crate::run;
use crate::sha256;

/// The checksum list that sits next to the vector files.
const SUMS: &str = "SHA256SUMS";

/// The .linkvec files of `dir`, sorted by name.
pub fn files(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let rd = fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let mut v: Vec<PathBuf> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "linkvec"))
        .collect();
    v.sort();
    Ok(v)
}

/// Checks the files of `dir` against its SHA256SUMS: every listed file must
/// exist with that hash, and no .linkvec file may be missing from the list.
pub fn verify_sums(dir: &Path) -> Result<(), String> {
    let list = fs::read_to_string(dir.join(SUMS)).map_err(|e| format!("{SUMS}: {e}"))?;
    let (mut bad, mut listed) = (Vec::new(), Vec::new());
    for l in list.lines().filter(|l| !l.trim().is_empty()) {
        let Some((hash, name)) = l.trim().split_once("  ") else {
            bad.push(format!("bad line: {l}"));
            continue;
        };
        listed.push(name.to_string());
        match fs::read(dir.join(name)) {
            Err(_) => bad.push(format!("{name}: missing")),
            Ok(data) if sha256::hex(&data) != hash => bad.push(format!("{name}: changed")),
            Ok(_) => {}
        }
    }
    for p in files(dir)? {
        let name = p.file_name().unwrap().to_string_lossy().into_owned();
        if !listed.contains(&name) {
            bad.push(format!("{name}: not in {SUMS}"));
        }
    }
    if bad.is_empty() {
        return Ok(());
    }
    Err(format!(
        "vector files differ from {SUMS} (run tools/sync-vectors.sh): {}",
        bad.join("; ")
    ))
}

/// Runs one case.
pub fn run_case(c: &Case) -> Outcome {
    match &c.kind {
        Kind::Func { run, text } => match run() {
            Ok(()) => Outcome::Pass,
            Err(e) => Outcome::Fail(format!(
                "{}:{}: case {}: {e} | '{text}'",
                c.file, c.line, c.name
            )),
        },
        Kind::Link(lc) if lc.spec.security => Outcome::Skip(SKIP_SECURITY),
        Kind::Link(lc) => {
            let key = format!("{}/{}", c.file, c.name);
            match run::run_case(lc, &key) {
                Ok(()) => Outcome::Pass,
                Err((at, msg)) => Outcome::Fail(failure(c, lc, at, &msg)),
            }
        }
    }
}

/// The failure message of a link case: file, line, case, what failed, the step.
fn failure(c: &Case, lc: &LinkCase, at: Option<usize>, msg: &str) -> String {
    let Some(s) = at.map(|i| &lc.steps[i]) else {
        return format!("{}:{}: case {}: {msg}", c.file, c.line, c.name);
    };
    let line = s.from.as_ref().map_or(s.line, |f| f.1);
    format!(
        "{}:{line}: case {}: {msg} | step '{}' ({})",
        c.file,
        c.name,
        s.text,
        s.place()
    )
}

/// Runs every case of one file.
pub fn run_file(path: &Path) -> Result<Summary, String> {
    let text = fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let name = path.file_name().unwrap().to_string_lossy().into_owned();
    let cases = blocks::parse(&name, &text).map_err(|e| e.to_string())?;
    let mut s = Summary {
        file: name,
        ..Summary::default()
    };
    for c in &cases {
        s.add(run_case(c));
    }
    Ok(s)
}

/// Runs every .linkvec file of `dir`.
pub fn run_dir(dir: &Path) -> Result<Vec<Summary>, String> {
    files(dir)?.iter().map(|p| run_file(p)).collect()
}

fn why(s: &Summary) -> String {
    let mut w = Vec::new();
    if s.skipped_security > 0 {
        w.push(format!("{} needs security", s.skipped_security));
    }
    if s.skipped > s.skipped_security {
        w.push(format!(
            "{} {SKIP_NOT_IMPLEMENTED}",
            s.skipped - s.skipped_security
        ));
    }
    w.join(", ")
}

/// One line per file (cases, passed, failed, skipped, why) and a total line.
pub fn table(sums: &[Summary]) -> String {
    let mut out = String::new();
    let mut t = Summary {
        file: "total".into(),
        ..Summary::default()
    };
    let _ = writeln!(
        out,
        "{:<28} {:>6} {:>6} {:>6} {:>7}  skipped because",
        "file", "cases", "passed", "failed", "skipped"
    );
    for s in sums {
        let _ = writeln!(
            out,
            "{:<28} {:>6} {:>6} {:>6} {:>7}  {}",
            s.file,
            s.cases,
            s.passed,
            s.failed,
            s.skipped,
            why(s)
        );
        t.cases += s.cases;
        t.passed += s.passed;
        t.failed += s.failed;
        t.skipped += s.skipped;
        t.skipped_security += s.skipped_security;
    }
    let _ = writeln!(
        out,
        "{:<28} {:>6} {:>6} {:>6} {:>7}  {}",
        t.file,
        t.cases,
        t.passed,
        t.failed,
        t.skipped,
        why(&t)
    );
    out
}
