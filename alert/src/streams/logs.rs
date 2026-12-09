//! `logs.logs` → System alerts on ERROR lines.
//!
//! The app's migration installs an `AFTER INSERT ... WHEN (level IN ('WARN',
//! 'ERROR'))` trigger that pg_notifies the new row id. Notifications carry only
//! the id, so the loop drains `id > cursor` and persists the cursor in sqlite:
//! a restart neither replays history nor skips rows that were committed while
//! the bot was down. A 30 s poll covers the (rare) missed notification.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use anyhow::Result;
use sqlx::postgres::PgListener;
use tokio::time::{sleep, Duration};

use crate::alert::Alert;
use crate::db;
use crate::state::Shared;

const BATCH: i64 = 200;
const MESSAGE_CHARS: usize = 700;

pub async fn run(state: Shared) -> Result<()> {
    let url = state
        .cfg
        .pg_url
        .clone()
        .expect("logs stream requires DATABASE_URL");
    let pool = state.pg.clone().expect("logs stream requires a pg pool");

    let mut cursor = db::meta::get_i64(&state.db, "log_cursor")
        .await?
        .unwrap_or(0);
    if cursor == 0 {
        let max: Option<i64> = sqlx::query_scalar("SELECT max(id) FROM logs.logs")
            .fetch_one(&pool)
            .await?;
        cursor = max.unwrap_or(0);
        db::meta::set_i64(&state.db, "log_cursor", cursor).await?;
        tracing::info!(cursor, "logs: starting at the current max id");
    }

    let mut listener = PgListener::connect(&url).await?;
    listener.listen("logs").await?;
    tracing::info!("logs: listening for WARN/ERROR inserts");

    loop {
        tokio::select! {
            notification = listener.recv() => {
                notification?;
            }
            _ = sleep(Duration::from_secs(30)) => {}
        }
        if let Err(e) = crate::trading_container::ensure_epoch(&state).await {
            tracing::warn!("logs: container epoch check failed: {e:#}");
        }
        cursor = drain(&state, &pool, cursor).await?;
    }
}

async fn drain(state: &Shared, pool: &sqlx::PgPool, mut cursor: i64) -> Result<i64> {
    loop {
        let rows: Vec<(i64, String, String, String)> = sqlx::query_as(
            "SELECT id, level, name, message
               FROM logs.logs WHERE id > $1 ORDER BY id LIMIT $2",
        )
        .bind(cursor)
        .bind(BATCH)
        .fetch_all(pool)
        .await?;

        if rows.is_empty() {
            return Ok(cursor);
        }
        let fetched = rows.len() as i64;

        for (id, level, name, message) in rows {
            cursor = id;
            if level != "ERROR" {
                continue;
            }

            let mut hasher = DefaultHasher::new();
            name.hash(&mut hasher);
            message.hash(&mut hasher);
            let key = format!("sys:log:{name}:{:016x}", hasher.finish());
            let body = format!(
                "{}: {}",
                name,
                crate::format::humanise::truncate_line(&message, MESSAGE_CHARS)
            );
            let _ = state
                .alerts
                .try_send(Alert::system(key, format!("ERROR in {name}"), body));
        }

        db::meta::set_i64(&state.db, "log_cursor", cursor).await?;
        if fetched < BATCH {
            return Ok(cursor);
        }
    }
}
