//! When a committed write reaches the store's file. The plugin saves the whole file each
//! time, so saving every write costs as much as everything stored; [`Save::Coalesced`] lets
//! a burst of writes share one save.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tauri::Runtime;

use super::driver::Inner;
use crate::Result;

/// When a committed write is saved to the store's file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Save {
    /// Before the write returns.
    EachWrite,
    /// Once, this long after the first write since the last save, for every write until then.
    Coalesced(Duration),
    /// Not by the driver: the plugin's autosave, an explicit save, or `DB::close`.
    Manual,
}

impl<R: Runtime> Inner<R> {
    /// What follows a committed write, under the store's lock: a save now, a save scheduled
    /// for later that every write until then shares, or nothing.
    pub(super) fn committed(self: &Arc<Self>) -> Result<()> {
        match self.save {
            Save::EachWrite => self.save(),
            Save::Coalesced(delay) => {
                self.schedule(delay);
                Ok(())
            }
            Save::Manual => Ok(()),
        }
    }

    /// Saves `delay` from now unless a save is already scheduled, which will carry this write
    /// too: it takes the lock this write holds, so it saves after it. A failed save is not
    /// reported here; the next write schedules another, and `DB::close` saves at once.
    fn schedule(self: &Arc<Self>, delay: Duration) {
        if self.scheduled.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = self.clone();
        tauri::async_runtime::spawn(async move {
            tokio::time::sleep(delay).await;
            let _held = inner.lock.lock().await;
            inner.scheduled.store(false, Ordering::Release);
            let _ = inner.save();
        });
    }
}
