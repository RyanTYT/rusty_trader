//! The alert-message registry. The fingerprint is the identity: one Telegram
//! message per fingerprint, edited in place, counting occurrences.

use anyhow::Result;
use sqlx::SqlitePool;

use crate::alert::Source;

pub struct Row {
    /// 0 until the first message has been sent and its id recorded.
    pub message_id: i64,
    pub count: i64,
    pub first_seen: i64,
}

pub enum Bump {
    Existing(Row),
    New(Row),
}

/// Record an occurrence. Returns whether the caller must send a new message or
/// edit the existing one.
pub async fn bump(
    pool: &SqlitePool,
    fingerprint: &str,
    source: Source,
    title: &str,
    body: &str,
    now: i64,
) -> Result<Bump> {
    let existing: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT message_id, count, first_seen FROM messages WHERE fingerprint = ?",
    )
    .bind(fingerprint)
    .fetch_optional(pool)
    .await?;

    if let Some((message_id, count, first_seen)) = existing {
        sqlx::query(
            "UPDATE messages
                SET count = count + 1, last_seen = ?, state = 'firing',
                    source = ?, title = ?, body = ?
              WHERE fingerprint = ?",
        )
        .bind(now)
        .bind(source.label())
        .bind(title)
        .bind(body)
        .bind(fingerprint)
        .execute(pool)
        .await?;
        return Ok(Bump::Existing(Row {
            message_id,
            count: count + 1,
            first_seen,
        }));
    }

    sqlx::query(
        "INSERT INTO messages
            (fingerprint, source, message_id, count, first_seen, last_seen, state, title, body)
         VALUES (?, ?, 0, 1, ?, ?, 'firing', ?, ?)",
    )
    .bind(fingerprint)
    .bind(source.label())
    .bind(now)
    .bind(now)
    .bind(title)
    .bind(body)
    .execute(pool)
    .await?;

    Ok(Bump::New(Row {
        message_id: 0,
        count: 1,
        first_seen: now,
    }))
}

pub async fn attach_message_id(
    pool: &SqlitePool,
    fingerprint: &str,
    message_id: i64,
) -> Result<()> {
    sqlx::query("UPDATE messages SET message_id = ? WHERE fingerprint = ?")
        .bind(message_id)
        .bind(fingerprint)
        .execute(pool)
        .await?;
    Ok(())
}

/// Mark resolved; returns the row that was open, if any.
pub async fn resolve(pool: &SqlitePool, fingerprint: &str, now: i64) -> Result<Option<Row>> {
    let existing: Option<(i64, i64, i64)> = sqlx::query_as(
        "SELECT message_id, count, first_seen FROM messages
          WHERE fingerprint = ? AND state = 'firing'",
    )
    .bind(fingerprint)
    .fetch_optional(pool)
    .await?;

    let Some((message_id, count, first_seen)) = existing else {
        return Ok(None);
    };

    sqlx::query("UPDATE messages SET state = 'resolved', last_seen = ? WHERE fingerprint = ?")
        .bind(now)
        .bind(fingerprint)
        .execute(pool)
        .await?;

    Ok(Some(Row {
        message_id,
        count,
        first_seen,
    }))
}

/// `(system, metric)` counts of currently firing alerts.
pub async fn firing_counts(pool: &SqlitePool) -> Result<(i64, i64)> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT source, COUNT(*) FROM messages WHERE state = 'firing' GROUP BY source",
    )
    .fetch_all(pool)
    .await?;

    let mut system = 0;
    let mut metric = 0;
    for (source, n) in rows {
        match source.as_str() {
            "system" => system = n,
            "metric" => metric = n,
            _ => {}
        }
    }
    Ok((system, metric))
}
