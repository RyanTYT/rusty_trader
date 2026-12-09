//! Command dispatch. `/help` and `/cancel` are cheap enough not to journal;
//! everything else gets an id before it runs so a hung command can be named.

pub mod account;
pub mod cancel;
pub mod health;
pub mod help;
pub mod logs;
pub mod restart;
pub mod status;
pub mod strategies;

/// The menu behind Telegram's "/" button.
pub const MENU: &[(&str, &str)] = &[
    ("status", "threads, CPU, memory, wire p99, bar lag"),
    ("health", "Telegram, Prometheus and sqlite checks"),
    ("logs", "recent WARN/ERROR log lines"),
    ("account", "cash, equity and working orders"),
    ("strategies", "strategy threads: live or dead"),
    ("restart", "recycle the trading container (guarded)"),
    ("help", "command list"),
];

use anyhow::Result;

use crate::db;
use crate::state::Shared;
use crate::tg::render::{chunk, escape};

pub async fn dispatch(state: Shared, text: &str) -> Result<()> {
    let text = text.trim();
    let Some(rest) = text.strip_prefix('/') else {
        return Ok(());
    };

    let (name, args) = match rest.split_once(char::is_whitespace) {
        Some((name, args)) => (name, args.split_whitespace().collect::<Vec<_>>()),
        None => (rest, Vec::new()),
    };
    // `/status@MyBot` is how Telegram addresses commands in groups.
    let name = name.split('@').next().unwrap_or(name);

    if name == "cancel" {
        let reply = cancel::run(&state, &args).await?;
        state
            .tg
            .send_rich(state.cfg.tg_chat_id, &reply, &[], false)
            .await?;
        return Ok(());
    }

    let id = db::commands::open(&state.db, text, db::now()).await?;
    let ack = format!(
        "<i>received</i> <code>{}</code> (id {id})",
        escape(text)
    );
    let _ = state.tg.send(state.cfg.tg_chat_id, &ack, true).await;

    if name == "account" {
        let all = args.iter().any(|arg| *arg == "all");
        let result = account::run(&state, all).await;
        let status = if result.is_ok() { "done" } else { "failed" };
        db::commands::finish(&state.db, id, status, db::now()).await?;
        let (text, positions) = result?;
        state
            .tg
            .send_rich(
                state.cfg.tg_chat_id,
                &text,
                &account::keyboard(all, positions),
                false,
            )
            .await?;
        return Ok(());
    }

    if name == "restart" {
        let result = restart::run(&state, &args).await;
        let status = if result.is_ok() { "done" } else { "failed" };
        db::commands::finish(&state.db, id, status, db::now()).await?;
        let prompt = result?;
        let rows = prompt
            .keyboard
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(text, data)| (*text, data.as_str()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        state
            .tg
            .send_rich(state.cfg.tg_chat_id, &prompt.text, &rows, false)
            .await?;
        return Ok(());
    }

    // `/status` is pinned and carries the bar_sub_errors toggle, so it does not
    // go through the generic send below.
    if name == "status" {
        let (text, series) = status::run(&state, false).await?;
        db::commands::finish(&state.db, id, "done", db::now()).await?;
        let message = state
            .tg
            .send_rich(
                state.cfg.tg_chat_id,
                &text,
                &status::keyboard(false, series),
                true,
            )
            .await?;
        let _ = state.tg.pin(state.cfg.tg_chat_id, message).await;
        return Ok(());
    }

    let result = match name {
        "health" => health::run(&state, &args).await,
        "logs" => logs::run(&state, &args).await,
        "strategies" => strategies::run(&state, &args).await,
        "help" | "start" => help::run(&state, &args).await,
        other => Ok(format!(
            "Unknown <code>/{}</code>. Try /help.",
            escape(other)
        )),
    };

    let status = if result.is_ok() { "done" } else { "failed" };
    db::commands::finish(&state.db, id, status, db::now()).await?;

    let reply = result?;
    if !reply.is_empty() {
        if name == "help" || name == "start" {
            let mut message_id = None;
            let keyboard = help::keyboard();
            for part in chunk(&reply, 3900) {
                let id = state
                    .tg
                    .send_keyboard(state.cfg.tg_chat_id, &part, &keyboard, false)
                    .await?;
                if message_id.is_none() {
                    message_id = Some(id);
                }
            }
            debug_assert!(message_id.is_some());
        } else {
            state
                .tg
                .send_rich(state.cfg.tg_chat_id, &reply, &[], false)
                .await?;
        }
    }
    Ok(())
}

