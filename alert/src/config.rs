//! Environment configuration. Everything has a development default that works
//! on the compose network; only the Telegram credentials are mandatory.

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct Config {
    /// Bot token from @BotFather.
    pub tg_token: String,
    /// The one chat this bot talks to (DM only, by decision).
    pub tg_chat_id: i64,
    /// Shared secret Alertmanager sends as `?token=`. `None` disables the check
    /// and logs a warning; compose sets a default so dev works out of the box.
    pub alert_token: Option<String>,
    /// `ALERT_BIND`, default `0.0.0.0:8080`.
    pub bind: String,
    /// sqlite file (`ALERT_DB`, default `data/alert.db`).
    pub db_path: String,
    /// Prometheus base URL, default `http://prometheus:9090`.
    pub prom_url: String,
    /// Postgres for `logs.logs` (and later account snapshots).
    pub pg_url: Option<String>,
    /// Bot API root (`TG_API_BASE`), default the real Telegram.
    pub tg_api_base: String,
    /// Container `/restart` recycles; never from user input.
    pub trading_container: String,
    /// Trading app base URL for `/account`.
    pub trading_api_url: String,
    /// Docker socket, used only by `/restart` and the container-epoch check.
    pub docker_socket: String,
    /// An identical ERROR log older than this is re-posted as a new message
    /// instead of editing the old one (`ALERT_LOG_REPEAT_SECS`, default 1 h).
    pub log_repeat_secs: i64,
    /// How often the trading container identity is polled (`ALERT_EPOCH_CHECK_SECS`).
    pub epoch_check_secs: i64,
}

/// A positive integer env var, falling back to `default` when unset or invalid.
fn secs(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let tg_token = std::env::var("TG_BOT_TOKEN")
            .context("TG_BOT_TOKEN is required (BotFather token)")?;
        let tg_chat_id = std::env::var("TG_CHAT_ID")
            .context("TG_CHAT_ID is required (numeric chat id)")?
            .trim()
            .parse::<i64>()
            .context("TG_CHAT_ID must be a numeric chat id")?;

        let pg_url = std::env::var("DATABASE_URL")
            .ok()
            .filter(|u| !u.trim().is_empty())
            // PgListener cannot negotiate TLS without the sqlx TLS feature;
            // the compose network is not TLS anyway.
            .map(|u| {
                if u.contains("sslmode") {
                    u
                } else if u.contains('?') {
                    format!("{u}&sslmode=disable")
                } else {
                    format!("{u}?sslmode=disable")
                }
            });

        Ok(Self {
            tg_token,
            tg_chat_id,
            alert_token: std::env::var("ALERT_TOKEN").ok().filter(|s| !s.is_empty()),
            bind: std::env::var("ALERT_BIND").unwrap_or_else(|_| "0.0.0.0:8080".to_string()),
            db_path: std::env::var("ALERT_DB").unwrap_or_else(|_| "data/alert.db".to_string()),
            prom_url: std::env::var("PROM_URL")
                .unwrap_or_else(|_| "http://prometheus:9090".to_string()),
            pg_url,
            tg_api_base: std::env::var("TG_API_BASE")
                .unwrap_or_else(|_| "https://api.telegram.org".to_string()),
            trading_container: std::env::var("TRADING_CONTAINER")
                .unwrap_or_else(|_| "autotrader-trading-trading-bot-1".to_string()),
            trading_api_url: std::env::var("TRADING_API_URL")
                .unwrap_or_else(|_| "http://trading-bot:8000".to_string()),
            docker_socket: std::env::var("DOCKER_SOCKET")
                .unwrap_or_else(|_| "/var/run/docker.sock".to_string()),
            log_repeat_secs: secs("ALERT_LOG_REPEAT_SECS", 3_600),
            epoch_check_secs: secs("ALERT_EPOCH_CHECK_SECS", 30),
        })
    }
}
