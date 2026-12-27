//! The status report: the table and the failures.

use crate::dir;
use crate::model::Summary;

/// How many failed cases of one file the report writes in full.
const SHOWN: usize = 8;

/// The markdown of `docs/vector-status.md`.
pub fn markdown(sums: &[Summary]) -> String {
    let mut s = String::from(
        "# Vector status\n\nWritten by `cargo test -p tpp-link --test vectors` when LINK_VEC_REPORT is set; \
overwritten at each run.\n\n",
    );
    s += &format!("```\n{}```\n", dir::table(sums));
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
