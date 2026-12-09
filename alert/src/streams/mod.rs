//! Streams: everything in this module runs forever.
//!
//! `updates` long-polls Telegram, `alerts` drains the alert registry, `sweeper`
//! tidies the command journal. A stream that returns or panics is reported on
//! the System channel and then parked: restarting a broken loop would only
//! repeat the failure.

pub mod alerts;
pub mod logs;
pub mod sweeper;
pub mod updates;

use std::future::Future;
use std::time::Duration;

use crate::alert::Alert;
use crate::state::Shared;

/// Spawn `make(state)` under a supervisor that reports termination.
pub fn supervise<F, Fut>(name: &'static str, state: Shared, make: F)
where
    F: FnOnce(Shared) -> Fut + Send + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    tokio::spawn(async move {
        let joined = tokio::spawn(make(state.clone())).await;
        let reason = match joined {
            Ok(Ok(())) => "returned unexpectedly".to_string(),
            Ok(Err(err)) => format!("failed: {err:#}"),
            Err(err) if err.is_panic() => "panicked".to_string(),
            Err(err) => format!("aborted: {err}"),
        };
        tracing::error!(stream = name, %reason, "alert stream stopped");
        let _ = state.alerts.try_send(Alert::system(
            format!("sys:stream:{name}"),
            format!("Stream `{name}` stopped"),
            reason,
        ));
        loop {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
    });
}
