//! `/logs [level] [n]` — the most recent rows of `logs.logs`, queried newest
//! first and printed oldest-first so the block reads like a terminal tail.

use anyhow::Result;

use crate::format::humanise::truncate_line;
use crate::state::Shared;
use crate::tg::render::escape;

const MESSAGE_CHARS: usize = 300;

pub async fn run(state: &Shared, args: &[&str]) -> Result<String> {
    let Some(pool) = &state.pg else {
        return Ok(
            "<b>/logs unavailable</b>\n<i>Postgres was not reachable when the bot started</i>"
                .to_string(),
        );
    };

    let mut limit: i64 = 20;
    let mut level: Option<String> = None;
    for arg in args {
        match arg.parse::<i64>() {
            Ok(n) => limit = n.clamp(1, 50),
            Err(_) => level = Some(arg.to_uppercase()),
        }
    }

    let rows: Vec<(String, String, String, String)> = match &level {
        Some(level) => {
            sqlx::query_as(
                "SELECT to_char(time, 'HH24:MI:SS'), level, name, message
                   FROM logs.logs WHERE level = $1 ORDER BY time DESC LIMIT $2",
            )
            .bind(level)
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
        None => {
            sqlx::query_as(
                "SELECT to_char(time, 'HH24:MI:SS'), level, name, message
                   FROM logs.logs ORDER BY time DESC LIMIT $1",
            )
            .bind(limit)
            .fetch_all(pool)
            .await?
        }
    };

    if rows.is_empty() {
        return Ok("<b>📜 LOGS</b>\n<i>nothing matches</i>".to_string());
    }

    let mut out = String::from("<b>📜 LOGS</b>\n<pre>");
    for (time, level, name, message) in rows.iter().rev() {
        out.push_str(&format!(
            "{time} {level:<5} {name}: {}\n",
            escape(&truncate_line(message, MESSAGE_CHARS))
        ));
    }
    out.pop();
    out.push_str("</pre>");
    Ok(out)
}
