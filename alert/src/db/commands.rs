//! Command journal. Every `/command` gets an id before it runs, so a slow or
//! long-running command has a handle the user can `/cancel`.

use anyhow::Result;
use sqlx::SqlitePool;

pub async fn open(pool: &SqlitePool, text: &str, now: i64) -> Result<i64> {
    let (id,): (i64,) =
        sqlx::query_as("INSERT INTO commands (text, status, requested_at) VALUES (?, 'open', ?) RETURNING id")
            .bind(text)
            .bind(now)
            .fetch_one(pool)
            .await?;
    Ok(id)
}

pub async fn finish(pool: &SqlitePool, id: i64, status: &str, now: i64) -> Result<()> {
    sqlx::query("UPDATE commands SET status = ?, finished_at = ? WHERE id = ?")
        .bind(status)
        .bind(now)
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Cancel every still-open command in `ids`; returns how many were cancelled.
pub async fn cancel(pool: &SqlitePool, ids: &[i64], now: i64) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }
    let mut n = 0;
    for id in ids {
        let res = sqlx::query(
            "UPDATE commands SET status = 'cancelled', finished_at = ?
              WHERE id = ? AND status = 'open'",
        )
        .bind(now)
        .bind(id)
        .execute(pool)
        .await?;
        n += res.rows_affected();
    }
    Ok(n)
}

/// Open commands older than `max_age_secs`, marked timed out by the sweeper.
pub async fn stale(pool: &SqlitePool, older_than: i64) -> Result<Vec<i64>> {
    let rows: Vec<(i64,)> =
        sqlx::query_as("SELECT id FROM commands WHERE status = 'open' AND requested_at < ?")
            .bind(older_than)
            .fetch_all(pool)
            .await?;
    Ok(rows.into_iter().map(|(id,)| id).collect())
}

