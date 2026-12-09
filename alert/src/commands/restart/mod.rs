//! `/restart [force]` — recycle the trading container through the Docker socket.
//!
//! Two-step by design: the command only *arms* a restart, a button confirms,
//! and a second button executes. The nonce lives in sqlite with a 120 s expiry
//! and is single-use, so a stale or forwarded button cannot fire.
//!
//! Guards, in order: a 10-minute cooldown (double-tap protection), a refusal
//! while any order is working at the broker (the exchange does not cancel
//! because we restart), and a strict container-name whitelist. The socket is
//! mounted read-write by compose because restart is a write call; that grants
//! this container root-equivalent power over the host's Docker daemon, which is
//! why nothing else here takes a container name from input.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;

use crate::db;
use crate::format::humanise::ago;
use crate::state::Shared;

const COOLDOWN_SECS: i64 = 600;
const SUPPRESS_SECS: i64 = 120;
const NONCE_SECS: i64 = 120;
const NONCE_KEY: &str = "restart_nonce";

pub type Keyboard = Vec<Vec<(&'static str, String)>>;

pub struct Prompt {
    pub text: String,
    pub keyboard: Keyboard,
}

impl Prompt {
    fn text(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            keyboard: Vec::new(),
        }
    }
}

/// `/restart [force]`: guards now, then arm a nonce and show the first button.
pub async fn run(state: &Shared, args: &[&str]) -> Result<Prompt> {
    let force = args.iter().any(|arg| *arg == "force");
    let now = db::now();

    if let Some(refusal) = guard(state, now, force).await? {
        return Ok(Prompt::text(refusal));
    }

    let nonce = nonce();
    db::meta::set(&state.db, NONCE_KEY, &format!("{nonce}:{now}")).await?;
    Ok(Prompt {
        text: format!(
            "<b>♻️ Restart {}</b>\n\
             <i>Confirmed means: the container stops, the IB connection drops for ~30 s, \
             threads re-form and metric alerts stay quiet for {SUPPRESS_SECS} s.</i>\n\
             <i>{}</i>",
            crate::tg::render::escape(&state.cfg.trading_container),
            if force { "force: open orders ignored" } else { "no override" },
        ),
        keyboard: vec![vec![("Yes, restart", format!("restart:{nonce}:0"))]],
    })
}

/// A `restart:<nonce>:<step>` button press.
pub async fn confirm(state: &Shared, nonce: &str, step: &str) -> Result<Prompt> {
    let now = db::now();
    if !nonce_ok(state, nonce, now).await? {
        return Ok(Prompt::text(
            "<b>confirmation expired</b> — run /restart again",
        ));
    }

    match step {
        "0" => Ok(Prompt {
            text: "<b>Absolutely sure?</b>\n<i>This restarts the trading container and drops the IB connection.</i>"
                .to_string(),
            keyboard: vec![vec![("Restart now", format!("restart:{nonce}:1"))]],
        }),
        "1" => {
            db::meta::set(&state.db, NONCE_KEY, "").await?;
            execute(state, now).await
        }
        _ => Ok(Prompt::text("unknown restart step")),
    }
}

/// Guards that apply before arming a restart.
async fn guard(state: &Shared, now: i64, force: bool) -> Result<Option<String>> {
    let last = db::meta::get_i64(&state.db, "restart_at")
        .await?
        .unwrap_or(0);
    if now - last < COOLDOWN_SECS {
        return Ok(Some(format!(
            "<b>restart refused</b> — last restart {} (cooldown {}m)",
            ago(now, last),
            COOLDOWN_SECS / 60
        )));
    }

    if let Some(pg) = &state.pg {
        let open: i64 = sqlx::query_scalar("SELECT count(*) FROM trading.open_stock_orders")
            .fetch_one(pg)
            .await
            .unwrap_or(-1);
        if open > 0 && !force {
            return Ok(Some(format!(
                "<b>restart refused</b> — {open} order(s) working at the broker.\n\
                 <i>restarting does not cancel them; /restart force overrides</i>"
            )));
        }
    }

    if !container_ok(&state.cfg.trading_container) {
        return Ok(Some(
            "<b>restart refused</b> — invalid TRADING_CONTAINER".to_string(),
        ));
    }
    Ok(None)
}

async fn execute(state: &Shared, now: i64) -> Result<Prompt> {
    let container = state.cfg.trading_container.clone();
    let url = format!("http://localhost/containers/{container}/restart?t=30");
    let output = tokio::process::Command::new("curl")
        .args([
            "--silent",
            "--show-error",
            "--fail",
            "--max-time",
            "30",
            "--unix-socket",
            &state.cfg.docker_socket,
            "-X",
            "POST",
            &url,
        ])
        .output()
        .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Ok(Prompt::text(format!(
            "<b>restart failed</b> (socket {})\n<pre>{}</pre>",
            crate::tg::render::escape(&state.cfg.docker_socket),
            crate::tg::render::escape(stderr.trim())
        )));
    }

    db::meta::set_i64(&state.db, "restart_at", now).await?;
    Ok(Prompt::text(format!(
        "<b>♻️ restarting {}</b>\n<i>metric alerts suppressed for {SUPPRESS_SECS}s · threads will re-form</i>",
        crate::tg::render::escape(&container)
    )))
}

async fn nonce_ok(state: &Shared, nonce: &str, now: i64) -> Result<bool> {
    let Some(stored) = db::meta::get(&state.db, NONCE_KEY).await? else {
        return Ok(false);
    };
    let Some((stored_nonce, issued)) = stored.split_once(':') else {
        return Ok(false);
    };
    let Ok(issued) = issued.parse::<i64>() else {
        return Ok(false);
    };
    Ok(stored_nonce == nonce && now - issued <= NONCE_SECS)
}

fn nonce() -> String {
    let mut hasher = DefaultHasher::new();
    now_nanos().hash(&mut hasher);
    std::process::id().hash(&mut hasher);
    format!("{:08x}", hasher.finish() as u32)
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

fn container_ok(container: &str) -> bool {
    !container.is_empty()
        && container
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn container_whitelist_rejects_injection() {
        assert!(container_ok("autotrader-trading-trading-bot-1"));
        assert!(!container_ok(""));
        assert!(!container_ok("x; rm -rf /"));
        assert!(!container_ok("../etc"));
    }

    #[test]
    fn nonce_is_eight_hex_digits() {
        let value = nonce();
        assert_eq!(value.len(), 8);
        assert!(value.chars().all(|c| c.is_ascii_hexdigit()));
    }
}
