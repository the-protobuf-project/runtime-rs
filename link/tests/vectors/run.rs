//! Running a link case: a core under a listener, and the steps one after the other.

use std::panic::{AssertUnwindSafe, catch_unwind};

use link::core::{Core, Counter, SecurityCounter};
use link::error::Error;

use crate::ctx::{Ctx, Rec};
use crate::lex::explain;
use crate::model::LinkCase;
use crate::names::result_name;
use crate::secrun::Prot;
use crate::steps::Step;

/// The size of the buffer given to `poll_send`: the core needs only
/// `wire_unit_size`, and the result does not depend on a larger one.
const TX_BUFFER: usize = 1 << 17;

/// The core under test, the clock and the buffer of the `tx` steps.
pub struct Run {
    pub core: Core<Ctx>,
    pub now: u64,
    pub buf: Vec<u8>,
    pub prot: Prot,
}

pub fn expect(label: &str, want: &str, got: Result<(), Error>) -> Result<(), String> {
    match result_name(&got) {
        g if g == want => Ok(()),
        g => Err(format!("{label}: expected result {want}, got {g}")),
    }
}

impl Run {
    pub fn ctx(&mut self) -> &mut Ctx {
        self.core.listener()
    }

    fn require_empty(&mut self) -> Result<(), String> {
        let recs: Vec<String> = self.ctx().recs.iter().map(Rec::render).collect();
        match recs.is_empty() {
            true => Ok(()),
            false => Err(format!(
                "callbacks not matched by a got line: {}",
                recs.join("; ")
            )),
        }
    }

    pub fn advance(&mut self, ms: u64) -> Result<(), String> {
        if ms < self.now {
            return Err(format!("the clock goes back: {ms} after {}", self.now));
        }
        self.now = ms;
        Ok(())
    }

    fn step(&mut self, s: &Step) -> Result<(), String> {
        if s.enter {
            self.require_empty()?;
        }
        self.exec(&s.op)?;
        if self.prot.missed() > 0 {
            return Err(
                "the core asked for a key pair, the queue of ephemeral keys is empty".into(),
            );
        }
        self.ctx().cb_err.take().map_or(Ok(()), Err)
    }

    pub fn tx(&mut self, want: &[u8]) -> Result<(), String> {
        let got = match self.core.poll_send(&mut self.buf, self.now) {
            Ok(n) => &self.buf[..n.unwrap_or(0)],
            Err(e) => return expect("tx", "OK", Err(e)),
        };
        match got == want {
            true => Ok(()),
            false => {
                let what = if want.is_empty() { "nothing" } else { "a unit" };
                Err(format!("tx: expected {what}; {}", explain(want, got)))
            }
        }
    }

    pub fn count(&mut self, ws: &[(String, u64)]) -> Result<(), String> {
        let bad: Vec<String> = ws
            .iter()
            .filter_map(|(name, n)| {
                let got = Counter::from_name(name)
                    .map(|c| self.core.counter(c))
                    .or_else(|| {
                        SecurityCounter::from_name(name).map(|c| self.core.security_counter(c))
                    })
                    .map_or(0, u64::from);
                (got != *n).then(|| format!("{name}: expected {n}, got {got}"))
            })
            .collect();
        match bad.is_empty() {
            true => Ok(()),
            false => Err(format!("count: {}", bad.join("; "))),
        }
    }

    pub fn deadline(&self, want: Option<u64>) -> Result<(), String> {
        let got = self.core.next_deadline();
        let s = |d: Option<u64>| d.map_or("none".to_string(), |v| v.to_string());
        match got == want {
            true => Ok(()),
            false => Err(format!("deadline: expected {}, got {}", s(want), s(got))),
        }
    }
}

/// Runs the steps of a case; the error names the first check that failed.
pub fn run_steps(case: &LinkCase) -> Result<(), (Option<usize>, String)> {
    let ctx = Ctx {
        ignored: case.ignored.iter().cloned().collect(),
        ..Ctx::default()
    };
    let mut core = Core::new(case.spec.config.clone(), case.spec.facts, ctx)
        .map_err(|e| (None, format!("core.new: {e}")))?;
    let prot = Prot::default();
    if case.spec.security {
        prot.enable(&mut core, &case.spec).map_err(|e| (None, e))?;
    }
    let mut run = Run {
        core,
        now: 0,
        buf: vec![0; TX_BUFFER],
        prot,
    };
    for (i, s) in case.steps.iter().enumerate() {
        run.step(s).map_err(|e| (Some(i), e))?;
    }
    run.require_empty()
        .map_err(|e| (None, format!("at the end of the case: {e}")))
}

/// Runs a link case and catches a panic of the core as a failed case.
pub fn run_case(case: &LinkCase) -> Result<(), (Option<usize>, String)> {
    catch_unwind(AssertUnwindSafe(|| run_steps(case))).unwrap_or_else(|p| {
        let m = p
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()));
        Err((
            None,
            format!("the core panicked: {}", m.unwrap_or_default()),
        ))
    })
}
