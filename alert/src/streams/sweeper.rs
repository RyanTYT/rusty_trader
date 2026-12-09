//! The sweeper: a slow, dumb loop that closes commands nobody finished.

use anyhow::Result;
use tokio::time::{Duration, sleep};

use crate::alert::Alert;
use crate::db;
use crate::state::Shared;

const MAX_AGE_SECS: i64 = 300;

pub async fn run(state: Shared) -> Result<()> {
    loop {
        sleep(Duration::from_secs(60)).await;

        let cutoff = db::now() - MAX_AGE_SECS;
        let ids = db::commands::stale(&state.db, cutoff).await?;
        if ids.is_empty() {
            continue;
        }

        let cancelled = db::commands::cancel(&state.db, &ids, db::now()).await?;
        if cancelled > 0 {
            let _ = state.alerts.try_send(Alert::system(
                "sys:commands:timeout",
                "Commands timed out",
                format!("{cancelled} command(s) were still open after {MAX_AGE_SECS}s: {ids:?}"),
            ));
        }
    }
}
