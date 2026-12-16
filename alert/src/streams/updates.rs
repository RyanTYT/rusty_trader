//! Telegram → command dispatch. One long poll; the offset is persisted so a
//! restart replays nothing but also acknowledges nothing twice.
//!
//! DM only: the bot ignores group/channel traffic even if it is added to one,
//! and only the configured chat id is served. Menu buttons arrive as callback
//! queries and are dispatched exactly like typed commands.

use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use tokio::time::{sleep, Duration};

use crate::state::Shared;
use crate::tg::render::escape;
use crate::{commands, db};

static GROUP_WARNED: AtomicBool = AtomicBool::new(false);

pub async fn run(state: Shared) -> Result<()> {
    let mut offset = db::meta::get_i64(&state.db, "update_offset")
        .await?
        .unwrap_or(0);

    loop {
        let updates = match state.tg.get_updates(offset, 25).await {
            Ok(updates) => updates,
            Err(err) => {
                tracing::warn!("getUpdates: {err:#}");
                sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        if updates.is_empty() {
            continue;
        }

        for update in updates {
            offset = offset.max(update.update_id + 1);

            if let Some(press) = update.callback_query {
                let _ = state.tg.answer_callback(&press.id).await;
                if let Some(data) = press.data {
                    tracing::debug!(
                        "callback {data:?} on message {:?}",
                        press.message.as_ref().map(|m| m.message_id)
                    );
                    let message = press.message.as_ref();
                    if data.starts_with("pv:") || data.starts_with("sv:") {
                        // The component-preview message: expand/collapse in
                        // place, or restore the checklist itself.
                        #[cfg(feature = "preview")]
                        if let Some(message) = message {
                            if message.chat.id == state.cfg.tg_chat_id {
                                if let Err(error) = crate::preview::handle(
                                    &state,
                                    message.chat.id,
                                    message.message_id,
                                    &data,
                                )
                                .await
                                {
                                    tracing::warn!("preview callback: {error:#}");
                                }
                            }
                        }
                        continue;
                    }

                    if let Some(action) = data.strip_prefix("acct:") {
                        // `/account`'s top-5 / full toggle: edit the message the
                        // button lives on instead of posting a new one.
                        if let Some(message) = message {
                            if message.chat.id == state.cfg.tg_chat_id {
                                let all = action == "all";
                                if let Err(error) = commands::account::expand(
                                    &state,
                                    message.chat.id,
                                    message.message_id,
                                    all,
                                )
                                .await
                                {
                                    tracing::warn!("account toggle: {error:#}");
                                }
                            }
                        }
                    } else if let Some(action) = data.strip_prefix("status:") {
                        // `/status`'s bar_sub_errors expand/collapse toggle.
                        if let Some(message) = message {
                            if message.chat.id == state.cfg.tg_chat_id {
                                let all = action == "all";
                                if let Err(error) = commands::status::expand(
                                    &state,
                                    message.chat.id,
                                    message.message_id,
                                    all,
                                )
                                .await
                                {
                                    tracing::warn!("status toggle: {error:#}");
                                }
                            }
                        }
                    } else if let Some(action) = data.strip_prefix("log:") {
                        // System log alert: expand or collapse the stored body.
                        if let Some(message) = message {
                            if message.chat.id == state.cfg.tg_chat_id {
                                let expanded = action == "more";
                                if let Err(error) = crate::streams::alerts::expand_log(
                                    &state,
                                    message.chat.id,
                                    message.message_id,
                                    expanded,
                                )
                                .await
                                {
                                    tracing::warn!("log alert toggle: {error:#}");
                                }
                            }
                        }
                    } else if let Some(rest) = data.strip_prefix("restart:") {
                        if let Some(message) = message {
                            if message.chat.id == state.cfg.tg_chat_id
                                && message.chat.kind == "private"
                            {
                                let (nonce, step) = rest.split_once(':').unwrap_or((rest, ""));
                                match commands::restart::confirm(&state, nonce, step).await {
                                    Ok(prompt) => {
                                        let rows = pairs(&prompt.keyboard);
                                        if let Err(error) = state
                                            .tg
                                            .edit_rich(
                                                message.chat.id,
                                                message.message_id,
                                                &prompt.text,
                                                &rows,
                                            )
                                            .await
                                        {
                                            tracing::warn!("restart step: {error:#}");
                                        }
                                    }
                                    Err(error) => tracing::warn!("restart step: {error:#}"),
                                }
                            }
                        }
                    } else if data.starts_with('/') {
                        dispatch(&state, &data).await;
                    }
                }
                continue;
            }

            let Some(message) = update.message else {
                continue;
            };

            if message.chat.kind != "private" {
                if !GROUP_WARNED.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        chat_id = message.chat.id,
                        "ignoring non-DM traffic; this bot is DM-only"
                    );
                }
                continue;
            }
            if message.chat.id != state.cfg.tg_chat_id {
                tracing::warn!(chat_id = message.chat.id, "ignoring unknown chat");
                continue;
            }

            let Some(text) = message.text else {
                continue;
            };
            dispatch(&state, &text).await;
        }

        db::meta::set_i64(&state.db, "update_offset", offset).await?;
    }
}

/// Inline-keyboard rows with borrowed data, for the `Tg` methods.
fn pairs(rows: &commands::restart::Keyboard) -> Vec<Vec<(&str, &str)>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(|(text, data)| (*text, data.as_str()))
                .collect()
        })
        .collect()
}

async fn dispatch(state: &Shared, text: &str) {
    if let Err(err) = commands::dispatch(state.clone(), text).await {
        tracing::error!("command {text:?}: {err:#}");
        let body = format!(
            "<b>command failed</b>\n<pre>{}</pre>",
            escape(&format!("{err:#}"))
        );
        let _ = state.tg.send(state.cfg.tg_chat_id, &body, true).await;
    }
}
