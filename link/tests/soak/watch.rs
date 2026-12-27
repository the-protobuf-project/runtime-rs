//! The watchdog: when nothing moves for 20 seconds it reports the state of both links.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use link::program::Link;
use tokio::time::{Instant, sleep};

/// How long a run may go without any message moving before the watchdog reports it.
pub const STALL: Duration = Duration::from_secs(20);

/// Returns the report when `moved` stands still for `stall`; it never returns otherwise,
/// so it is raced against the end of the run.
pub async fn watch(links: [Arc<dyn Link>; 2], moved: Arc<AtomicU64>, stall: Duration) -> String {
    let (mut last, mut since) = (moved.load(Ordering::Relaxed), Instant::now());
    loop {
        sleep(Duration::from_secs(1)).await;
        let n = moved.load(Ordering::Relaxed);
        if n != last {
            (last, since) = (n, Instant::now());
        } else if since.elapsed() >= stall {
            let mut msg = format!(
                "the soak made no progress for {stall:?} ({last} steps done); state of both links:"
            );
            for (name, l) in ['a', 'b'].iter().zip(links.iter()) {
                msg += &format!("\nlink {name}: {}", l.dump().await);
            }
            return msg;
        }
    }
}
