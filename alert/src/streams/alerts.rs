//! The alert registry loop: one Telegram message per fingerprint, edited in
//! place, counting occurrences. System alerts are pinned while firing; metric
//! alerts are silent on repeat.

use anyhow::Result;
use tokio::sync::mpsc;

use crate::alert::{Alert, Source};
use crate::db;
use crate::db::messages::{Bump, Row};
use crate::format::humanise::ago;
use crate::state::Shared;
use crate::tg::render::truncate;
use crate::tg::render::escape;

const LIMIT: usize = 3900;

pub async fn run(state: Shared, mut rx: mpsc::Receiver<Alert>) -> Result<()> {
    while let Some(alert) = rx.recv().await {
        if let Err(err) = handle(&state, alert).await {
            tracing::error!("alert handling: {err:#}");
        }
    }
    Ok(())
}

async fn handle(state: &Shared, alert: Alert) -> Result<()> {
    let now = db::now();
    let chat = state.cfg.tg_chat_id;

    if alert.firing
        && matches!(alert.source, Source::Metric)
        && in_restart_window(state, now).await
    {
        tracing::info!(key = %alert.key, "suppressing metric alert during restart window");
        return Ok(());
    }

    if !alert.firing {
        if let Some(row) = db::messages::resolve(&state.db, &alert.key, now).await? {
            if row.message_id != 0 {
                let text = render_resolved(&alert, &row, now);
                let _ = state.tg.edit(chat, row.message_id, &text).await;
            }
        }
        return Ok(());
    }

    // An identical ERROR log posts a new message when the previous one is old
    // enough; the container-epoch wipe handles the recreate case.
    if alert.firing && matches!(alert.source, Source::System) && alert.key.starts_with("sys:log:")
    {
        let stale = db::messages::retire_if_stale(
            &state.db,
            &alert.key,
            now,
            state.cfg.log_repeat_secs,
        )
        .await?;
        if let Some(old) = stale {
            if old != 0 {
                let _ = state.tg.unpin(chat, old).await;
            }
        }
    }

    match db::messages::bump(
        &state.db,
        &alert.key,
        alert.source,
        &alert.title,
        &alert.body,
        now,
    )
    .await?
    {
        Bump::New(row) => send_new(state, &alert, &row, now).await?,
        Bump::Existing(row) => {
            if row.message_id == 0 {
                send_new(state, &alert, &row, now).await?;
            } else {
                let text = render(&alert, &row, now);
                let _ = state.tg.edit(chat, row.message_id, &text).await;
            }
        }
    }
    Ok(())
}

async fn send_new(state: &Shared, alert: &Alert, row: &Row, now: i64) -> Result<()> {
    let chat = state.cfg.tg_chat_id;
    let text = render(alert, row, now);
    let silent = matches!(alert.source, Source::Metric) && row.count <= 1;
    let message_id = state.tg.send(chat, &text, silent).await?;
    db::messages::attach_message_id(&state.db, &alert.key, message_id).await?;

    if matches!(alert.source, Source::System) {
        let _ = state.tg.pin(chat, message_id).await;
    }
    Ok(())
}

/// After `/restart`, Alertmanager re-fires thread-death alerts as the process
/// comes back; 120 s of quiet stops a restart from producing a wall of noise.
async fn in_restart_window(state: &Shared, now: i64) -> bool {
    match db::meta::get_i64(&state.db, "restart_at").await {
        Ok(Some(at)) => now - at < 120,
        _ => false,
    }
}

fn render(alert: &Alert, row: &Row, now: i64) -> String {
    let mut text = format!(
        "<b>{} · {}</b>\n<code>{}</code>",
        alert.source.badge(),
        escape(&alert.title),
        escape(&alert.key),
    );
    if !alert.body.is_empty() {
        text.push_str(&format!("\n\n{}", escape(&alert.body)));
    }
    let mut footer = format!("first seen {}", ago(now, row.first_seen));
    if row.count > 1 {
        footer.push_str(&format!(" · {} occurrences", row.count));
    }
    if let Some(link) = &alert.link {
        footer.push_str(&format!(" · {link}"));
    }
    text.push_str(&format!("\n\n<i>{footer}</i>"));
    truncate(&text, LIMIT)
}

fn render_resolved(alert: &Alert, row: &Row, now: i64) -> String {
    let mut text = format!(
        "<b>✅ RESOLVED · {}</b>\n<code>{}</code>",
        escape(&alert.title),
        escape(&alert.key),
    );
    let mut footer = format!("resolved just now");
    if row.count > 1 {
        footer.push_str(&format!(" · {} occurrences", row.count));
    }
    footer.push_str(&format!(" · since {}", ago(now, row.first_seen)));
    text.push_str(&format!("\n\n<i>{footer}</i>"));
    truncate(&text, LIMIT)
}
