//! Telegram alert bot: Alertmanager's webhook, the app's own System alerts, and
//! a handful of commands, in one process.

mod alert;
mod commands;
mod config;
mod db;
mod format;
#[cfg(feature = "preview")]
mod preview;
mod prom;
mod roster;
mod state;
mod streams;
mod tg;
mod thread_name;
mod trading;
mod trading_container;
mod web;

use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::mpsc;

use crate::state::Shared;
use crate::trading::TradingApi;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,alert=debug".into()),
        )
        .init();

    let cfg = config::Config::from_env()?;

    if cfg.alert_token.is_none() {
        tracing::warn!(
            "ALERT_TOKEN is not set: the Alertmanager webhook accepts any caller. \
             Set it here and use the same value in alertmanager.yml"
        );
    }

    if let Some(dir) = std::path::Path::new(&cfg.db_path).parent() {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("creating {}", dir.display()))?;
    }
    let db = db::open(&cfg.db_path).await?;

    let tg = tg::Tg::new(cfg.tg_token.clone(), cfg.tg_api_base.clone());
    let prom = prom::Prom::new(cfg.prom_url.clone());
    let pg = match &cfg.pg_url {
        Some(url) => match sqlx::PgPool::connect(url).await {
            Ok(pool) => Some(pool),
            Err(err) => {
                tracing::warn!("postgres unavailable, /logs and log alerts disabled: {err:#}");
                None
            }
        },
        None => None,
    };
    let (alert_tx, alert_rx) = mpsc::channel(256);

    let bind = cfg.bind.clone();
    let trading = TradingApi::new(cfg.trading_api_url.clone());
    let state: Shared = Arc::new(state::State {
        cfg,
        db,
        pg,
        tg,
        prom,
        trading,
        alerts: alert_tx,
    });

    match state.tg.me().await {
        Ok(username) => tracing::info!("telegram bot @{username}"),
        Err(err) => tracing::warn!("telegram getMe: {err:#}"),
    }
    if let Err(err) = state.tg.set_my_commands(commands::MENU).await {
        tracing::warn!("setMyCommands: {err:#}");
    }

    let router = web::router(state.clone());
    let listener = tokio::net::TcpListener::bind(&bind).await.with_context(|| format!("binding {bind}"))?;
    tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, router).await {
            tracing::error!("web server: {err:#}");
        }
    });
    tracing::info!(bind = %state.cfg.bind, "web listening");

    streams::supervise("alerts", state.clone(), move |s| alerts_loop(s, alert_rx));
    streams::supervise("updates", state.clone(), streams::updates::run);
    streams::supervise("sweeper", state.clone(), streams::sweeper::run);
    if state.pg.is_some() {
        streams::supervise("logs", state.clone(), streams::logs::run);
    }

    tokio::signal::ctrl_c().await?;
    tracing::info!("shutting down");
    Ok(())
}

fn alerts_loop(
    state: Shared,
    rx: mpsc::Receiver<alert::Alert>,
) -> impl std::future::Future<Output = Result<()>> {
    async move { streams::alerts::run(state, rx).await }
}
