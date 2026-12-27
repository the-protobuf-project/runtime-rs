//! The status report: the table, the cases the runner helps, the failures.

use crate::dir;
use crate::model::Summary;
use crate::run::DEFECTS;

const NOTE: &str = "the case ends in a SETUP_TIMEOUT restart, which asks the nonce source, but has no nonce line \
(vectors.md: asking an empty queue fails the case); the runner queues 5566AA01, the value of the other setup_timeout cases";

/// How many failed cases of one file the report writes in full.
const SHOWN: usize = 8;

/// The markdown of `docs/vector-status.md`.
pub fn markdown(sums: &[Summary]) -> String {
    let mut s = String::from(
        "# Vector status\n\nWritten by `cargo test -p tpp-link --test vectors` when LINK_VEC_REPORT is set; \
overwritten at each run.\n\n",
    );
    s += &format!("```\n{}```\n", dir::table(sums));
    s += "\nCases of the shared files that the runner helps (tests/vectors/run.rs; to fix in the link repository):\n\n";
    for (key, _) in DEFECTS {
        s += &format!("- `{key}`: {NOTE}\n");
    }
    for f in sums.iter().filter(|f| f.failed > 0) {
        s += &format!(
            "\n## {}: {} failed\n\nFirst failing step of the first cases:\n\n",
            f.file, f.failed
        );
        for m in f.failures.iter().take(SHOWN) {
            s += &format!("- {}\n", m.replace('\n', " "));
        }
    }
    s
}
