//! Identity of the trading container, used to forget identical log alerts
//! after a recreate.
//!
//! Both a recreate (new `Id`) and a plain restart (new `State.StartedAt`) wipe
//! the app's in-process state, so a repeating ERROR from before the restart is
//! a different incident from the same line after it. The identity is read over
//! the Docker socket that `/restart` already uses; when the socket or the
//! container is unavailable the check is silently skipped and only the
//! time-gap rule in [`crate::db::messages::retire_if_stale`] applies.

use std::sync::atomic::{AtomicI64, Ordering};

use anyhow::Result;

use crate::db;
use crate::state::Shared;

const EPOCH_KEY: &str = "trading_epoch";

static LAST_CHECKED: AtomicI64 = AtomicI64::new(0);

/// `Id:StartedAt` of the trading container, or `None` when it cannot be read.
async fn identity(state: &Shared) -> Option<String> {
    let url = format!(
        "http://localhost/containers/{}/json",
        state.cfg.trading_container
    );
    let output = tokio::process::Command::new("curl")
        .args([
            "--silent",
            "--fail",
            "--max-time",
            "5",
            "--unix-socket",
            &state.cfg.docker_socket,
            &url,
        ])
        .output()
        .await
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).ok()?;
    let id = body.get("Id")?.as_str()?;
    let started = body
        .pointer("/State/StartedAt")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("");
    Some(format!("{id}:{started}"))
}

/// If the trading container changed identity, drop every log fingerprint (and
/// unpin their messages) so the next occurrence posts a fresh alert. The first
/// sighting only records the epoch. Throttled to `ALERT_EPOCH_CHECK_SECS`.
pub async fn ensure_epoch(state: &Shared) -> Result<()> {
    let now = db::now();
    let last = LAST_CHECKED.load(Ordering::Relaxed);
    if last != 0 && now - last < state.cfg.epoch_check_secs {
        return Ok(());
    }
    LAST_CHECKED.store(now, Ordering::Relaxed);

    let Some(current) = identity(state).await else {
        return Ok(());
    };
    let stored = db::meta::get(&state.db, EPOCH_KEY).await?;
    if stored.as_deref() == Some(current.as_str()) {
        return Ok(());
    }
    if stored.is_some() {
        let ids = db::messages::forget_logs(&state.db).await?;
        for id in ids {
            let _ = state.tg.unpin(state.cfg.tg_chat_id, id).await;
        }
        tracing::info!("logs: trading container changed, forgetting identical alerts");
    }
    db::meta::set(&state.db, EPOCH_KEY, &current).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Parsing is the only branch that can be wrong without a Docker daemon.
    fn parse(body: &serde_json::Value) -> Option<String> {
        let id = body.get("Id")?.as_str()?;
        let started = body
            .pointer("/State/StartedAt")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        Some(format!("{id}:{started}"))
    }

    #[test]
    fn identity_follows_the_container_and_its_start() {
        let a = json!({"Id": "abc", "State": {"StartedAt": "2026-12-09T10:00:00Z"}});
        let b = json!({"Id": "abc", "State": {"StartedAt": "2026-12-09T11:00:00Z"}});
        assert_eq!(parse(&a), parse(&a));
        assert_ne!(parse(&a), parse(&b));
        assert_eq!(parse(&json!({"Id": "x"})), Some("x:".to_string()));
        assert_eq!(parse(&json!({})), None);
    }
}
