//! What the runner reads and reports: lines, blocks, cases, outcomes, summaries.

use std::fmt;

use crate::spec::LinkSpec;
use crate::steps::Step;

/// One line of a file that is not blank or a comment.
#[derive(Clone, Debug)]
pub struct Line {
    pub no: usize,
    pub raw: String,
    pub tokens: Vec<String>,
}

/// A `case` or `macro` block: its head line and the lines up to `end`.
#[derive(Debug)]
pub struct Block {
    pub head: Line,
    pub name: String,
    pub body: Vec<Line>,
}

/// A function case runs one function of package `wire`; the closure returns
/// the failure text.
pub type FnCase = Box<dyn Fn() -> Result<(), String>>;

/// A case that drives a link: its spec, the events it does not record, its steps.
pub struct LinkCase {
    pub spec: LinkSpec,
    pub ignored: Vec<String>,
    pub steps: Vec<Step>,
}

/// What a case does.
pub enum Kind {
    /// A case with no link: the CRC and COBS functions.
    Func { run: FnCase, text: String },
    /// A case that drives a link.
    Link(Box<LinkCase>),
}

/// One case of a vector file.
pub struct Case {
    pub file: String,
    pub name: String,
    pub line: usize,
    pub kind: Kind,
}

/// A syntax error in a vector file; it names the file and the line.
#[derive(Debug)]
pub struct ParseError {
    pub file: String,
    pub line: usize,
    pub msg: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.file, self.line, self.msg)
    }
}

/// The reason of a case that needs the security layer.
pub const SKIP_SECURITY: &str = "needs security";
/// The reason of a case that reached the core before it was built.
pub const SKIP_NOT_IMPLEMENTED: &str = "core: not implemented";

/// The result of one case.
#[derive(Debug)]
pub enum Outcome {
    Pass,
    Skip(&'static str),
    Fail(String),
}

/// The cases of one file, counted.
#[derive(Debug, Default, Clone)]
pub struct Summary {
    pub file: String,
    pub cases: usize,
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub skipped_security: usize,
    pub failures: Vec<String>,
}

impl Summary {
    /// Counts the outcome of one case.
    pub fn add(&mut self, o: Outcome) {
        self.cases += 1;
        match o {
            Outcome::Pass => self.passed += 1,
            Outcome::Skip(why) => {
                self.skipped += 1;
                self.skipped_security += usize::from(why == SKIP_SECURITY);
            }
            Outcome::Fail(msg) => {
                self.failed += 1;
                self.failures.push(msg);
            }
        }
    }
}
