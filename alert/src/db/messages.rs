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

/// A stored alert row looked up by the Telegram message a button lives on.
pub struct StoredMessage {
    pub fingerprint: String,
    pub message_id: i64,
    pub count: i64,
    pub first_seen: i64,
    pub title: String,
    pub body: String,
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

/// Look up the alert past a message's inline button.
pub async fn by_message_id(pool: &SqlitePool, message_id: i64) -> Result<Option<StoredMessage>> {
    let row: Option<(String, i64, i64, i64, String, String)> = sqlx::query_as(
        "SELECT fingerprint, message_id, count, first_seen, title, body
           FROM messages WHERE message_id = ? ORDER BY last_seen DESC LIMIT 1",
    )
    .bind(message_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(fingerprint, message_id, count, first_seen, title, body)| StoredMessage {
            fingerprint,
            message_id,
            count,
            first_seen,
            title,
            body,
        },
    ))
}

/// Forget a fingerprint whose last occurrence is older than `max_gap` seconds,
/// so the next occurrence posts a new message instead of editing a stale one.
///
/// Returns the old message id (0 if none was attached), for the caller to
/// unpin; the old message itself is left in the chat as history.
pub async fn retire_if_stale(
    pool: &SqlitePool,
    fingerprint: &str,
    now: i64,
    max_gap: i64,
) -> Result<Option<i64>> {
    let existing: Option<(i64, i64)> = sqlx::query_as(
        "SELECT message_id, last_seen FROM messages
          WHERE fingerprint = ? AND state = 'firing'",
    )
    .bind(fingerprint)
    .fetch_optional(pool)
    .await?;

    let Some((message_id, last_seen)) = existing else {
        return Ok(None);
    };
    if now - last_seen < max_gap {
        return Ok(None);
    }

    sqlx::query("DELETE FROM messages WHERE fingerprint = ?")
        .bind(fingerprint)
        .execute(pool)
        .await?;
    Ok(Some(message_id))
}

/// Drop every log-alert fingerprint, returning the attached message ids so the
/// caller can unpin them. Used when the trading container is recreated: what it
/// logged before the recreate is no longer the same incident.
pub async fn forget_logs(pool: &SqlitePool) -> Result<Vec<i64>> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT message_id FROM messages
          WHERE fingerprint LIKE 'sys:log:%' AND message_id <> 0",
    )
    .fetch_all(pool)
    .await?;
    sqlx::query("DELETE FROM messages WHERE fingerprint LIKE 'sys:log:%'")
        .execute(pool)
        .await?;
    Ok(ids)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_long_gap_retires_the_fingerprint() {
        let pool = crate::db::memory().await;
        let key = "sys:log:svc:0123456789abcdef";
        assert!(matches!(
            bump(&pool, key, Source::System, "t", "b", 1_000).await.unwrap(),
            Bump::New(_)
        ));
        attach_message_id(&pool, key, 7).await.unwrap();

        assert!(retire_if_stale(&pool, key, 1_010, 3_600).await.unwrap().is_none());
        assert_eq!(
            retire_if_stale(&pool, key, 5_000, 3_600).await.unwrap(),
            Some(7)
        );
        assert!(matches!(
            bump(&pool, key, Source::System, "t", "b", 5_001).await.unwrap(),
            Bump::New(row) if row.count == 1 && row.message_id == 0
        ));
    }

    #[tokio::test]
    async fn stored_message_lookup_returns_the_full_body() {
        let pool = crate::db::memory().await;
        let body = format!("svc: {}", "x".repeat(800));
        bump(&pool, "sys:log:svc:1", Source::System, "ERROR in svc", &body, 1)
            .await
            .unwrap();
        attach_message_id(&pool, "sys:log:svc:1", 42).await.unwrap();
        let stored = by_message_id(&pool, 42).await.unwrap().unwrap();
        assert_eq!(stored.fingerprint, "sys:log:svc:1");
        assert_eq!(stored.message_id, 42);
        assert_eq!(stored.body, body);
        assert!(by_message_id(&pool, 99).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn forgetting_logs_spares_metric_alerts() {
        let pool = crate::db::memory().await;
        bump(&pool, "sys:log:a:1", Source::System, "t", "b", 1).await.unwrap();
        bump(&pool, "sys:log:b:2", Source::System, "t", "b", 1).await.unwrap();
        bump(&pool, "metric:x:3", Source::Metric, "t", "b", 1).await.unwrap();
        attach_message_id(&pool, "sys:log:a:1", 11).await.unwrap();

        assert_eq!(forget_logs(&pool).await.unwrap(), vec![11]);

        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM messages")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 1);
    }
}
