//! The last two phases: a replay cancelled, and a replay that passes its deadline. Each is
//! followed by a replay that works, which shows that the device freed its state.

use std::time::Duration;

use tokio::time::{Instant, timeout};

use super::{Host, Outcome, TIMEOUT, code};

/// So slow that the replay cannot end before its deadline.
const STUCK: Duration = Duration::from_millis(500);
/// The deadline that the host gives the call of the last phase (the method has 10 s).
const SHORT: Duration = Duration::from_millis(1500);

impl Host<'_> {
    /// Cancels a replay after the device offered an item, then replays again.
    pub(super) async fn cancel(&mut self) -> Outcome {
        let st = self
            .open_replay(60, None)
            .await
            .map_err(|e| e.to_string())?;
        match timeout(TIMEOUT, st.recv()).await {
            Ok(Ok(Some(_))) => {}
            _ => return Err("the replay was not offered an item".into()),
        }
        st.close();
        let end = loop {
            match timeout(TIMEOUT, st.recv()).await {
                Err(_) => return Err("the cancelled replay did not end".into()),
                Ok(Ok(Some(_))) => {} // the items that arrived before the cancel
                Ok(Ok(None)) => break Ok(0),
                Ok(Err(e)) => break code(&e),
            }
        };
        match end {
            Ok(1) => {}
            Ok(status) => return Err(format!("cancelled replay: status {status}")),
            Err(e) => return Err(e),
        }
        self.say(
            "ReplayReadings: cancelled after the device offered an item, status 1 (CANCELLED)",
        );
        self.after(5, "cancel").await
    }

    /// Replays with a consumer too slow to end in the deadline that the host gives the call
    /// (not the 10 s of the method), then replays again.
    pub(super) async fn deadline(&mut self) -> Outcome {
        let start = Instant::now();
        let r = self
            .replay_with(60, Some(SHORT), STUCK, start + SHORT)
            .await?;
        let took = start.elapsed();
        if r.status != 4
            || took < SHORT - Duration::from_millis(100)
            || took > SHORT + Duration::from_secs(1)
        {
            return Err(format!(
                "deadline replay: status {} after {took:?}",
                r.status
            ));
        }
        self.say(format!(
            "ReplayReadings: deadline passed after {} ms, status {} (DEADLINE_EXCEEDED), {} items taken",
            took.as_millis(),
            r.status,
            r.items
        ));
        self.after(3, "deadline").await
    }
}
