//! The alert registry loop: one Telegram message per fingerprint, edited in
//! place, counting occurrences. System alerts are pinned while firing; metric
//! alerts are silent on repeat.

use anyhow::Result;
use tokio::sync::mpsc;

use crate::alert::{Alert, Source};
use crate::db;
use crate::db::messages::{Bump, Row};
use crate::format::humanise::{ago, truncate_line};
use crate::state::Shared;
use crate::tg::render::{escape, truncate};

const LIMIT: usize = 3900;
/// Log alerts collapse their body to this many characters and expose the full
/// text behind a Show more button.
const LOG_BODY_CHARS: usize = 700;

fn is_log(alert: &Alert) -> bool {
    matches!(alert.source, Source::System) && alert.key.starts_with("sys:log:")
}

fn body_is_truncated(alert: &Alert) -> bool {
    is_log(alert) && alert.body.chars().count() > LOG_BODY_CHARS
}

fn display_body(alert: &Alert, expanded: bool) -> String {
    if is_log(alert) && !expanded {
        truncate_line(&alert.body, LOG_BODY_CHARS)
    } else {
        alert.body.clone()
    }
}

fn log_keyboard(alert: &Alert, expanded: bool) -> Vec<Vec<(&'static str, &'static str)>> {
    if !body_is_truncated(alert) {
        return Vec::new();
    }
    if expanded {
        vec![vec![("Show less", "log:less")]]
    } else {
        vec![vec![("Show more", "log:more")]]
    }
}

async fn send_text(
    state: &Shared,
    chat: i64,
    text: &str,
    rows: &[Vec<(&'static str, &'static str)>],
    silent: bool,
) -> Result<i64> {
    if rows.is_empty() {
        state.tg.send(chat, text, silent).await
    } else {
        state.tg.send_keyboard(chat, text, rows, silent).await
    }
}

async fn edit_text(
    state: &Shared,
    chat: i64,
    message_id: i64,
    text: &str,
    rows: &[Vec<(&'static str, &'static str)>],
) -> Result<()> {
    if rows.is_empty() {
        state.tg.edit(chat, message_id, text).await
    } else {
        state.tg.edit_keyboard(chat, message_id, text, rows).await
    }
}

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
                let _ = state
                    .tg
                    .edit_keyboard(chat, row.message_id, &text, &[])
                    .await;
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
                let text = render(&alert, &row, now, false);
                let rows = log_keyboard(&alert, false);
                let _ = edit_text(state, chat, row.message_id, &text, &rows).await;
            }
        }
    }
    Ok(())
}

async fn send_new(state: &Shared, alert: &Alert, row: &Row, now: i64) -> Result<()> {
    let chat = state.cfg.tg_chat_id;
    let text = render(alert, row, now, false);
    let rows = log_keyboard(alert, false);
    let silent = matches!(alert.source, Source::Metric) && row.count <= 1;
    let message_id = send_text(state, chat, &text, &rows, silent).await?;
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

fn render(alert: &Alert, row: &Row, now: i64, expanded: bool) -> String {
    let mut text = format!(
        "<b>{} · {}</b>\n<code>{}</code>",
        alert.source.badge(),
        escape(&alert.title),
        escape(&alert.key),
    );
    let body = display_body(alert, expanded);
    if !body.is_empty() {
        text.push_str(&format!("\n\n{}", escape(&body)));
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

/// Expand or collapse the full body of a System log alert in place.
pub async fn expand_log(
    state: &Shared,
    chat_id: i64,
    message_id: i64,
    expanded: bool,
) -> Result<()> {
    let Some(stored) = db::messages::by_message_id(&state.db, message_id).await? else {
        return Ok(());
    };
    if !stored.fingerprint.starts_with("sys:log:") {
        return Ok(());
    }
    let message_id = stored.message_id;
    tracing::info!(message_id, expanded, "log alert toggle");
    let alert = Alert {
        source: Source::System,
        key: stored.fingerprint,
        title: stored.title,
        body: stored.body,
        firing: true,
        link: None,
    };
    let row = Row {
        message_id,
        count: stored.count,
        first_seen: stored.first_seen,
    };
    let text = render(&alert, &row, db::now(), expanded);
    let rows = log_keyboard(&alert, expanded);
    edit_text(state, chat_id, message_id, &text, &rows).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row() -> Row {
        Row {
            message_id: 7,
            count: 1,
            first_seen: 100,
        }
    }

    #[test]
    fn long_log_alert_shows_more_and_expands_full_body() {
        let body = format!("svc: {}", "x".repeat(900));
        let alert = Alert::system("log:svc:1", "ERROR in svc", body.clone());
        let row = row();
        let collapsed = render(&alert, &row, 200, false);
        assert!(collapsed.contains('…'));
        assert!(!collapsed.contains(&"x".repeat(800)));
        assert_eq!(
            log_keyboard(&alert, false),
            vec![vec![("Show more", "log:more")]]
        );
        let expanded = render(&alert, &row, 200, true);
        assert!(expanded.contains(&"x".repeat(900)));
        assert_eq!(
            log_keyboard(&alert, true),
            vec![vec![("Show less", "log:less")]]
        );
    }

    #[test]
    fn short_or_non_log_alert_has_no_show_more() {
        let short = Alert::system("log:svc:1", "ERROR in svc", "svc: short");
        assert!(log_keyboard(&short, false).is_empty());
        let metric = Alert {
            source: Source::Metric,
            key: "metric:x:1".into(),
            title: "t".into(),
            body: "y".repeat(900),
            firing: true,
            link: None,
        };
        assert!(log_keyboard(&metric, false).is_empty());
        let _ = render(&metric, &row(), 200, false);
    }
}
