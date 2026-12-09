//! Key/value state that must survive a restart: the Telegram update offset
//! today, the `logs.logs` cursor in phase 2.

use anyhow::Result;
use sqlx::SqlitePool;

pub async fn get(pool: &SqlitePool, key: &str) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as("SELECT value FROM meta WHERE key = ?")
        .bind(key)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|(v,)| v))
}

pub async fn set(pool: &SqlitePool, key: &str, value: &str) -> Result<()> {
    sqlx::query(
        "INSERT INTO meta (key, value) VALUES (?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(key)
    .bind(value)
    .execute(pool)
    .await?;
    Ok(())
}

/// Same as [`set`], for integers (offset, cursors, ids).
pub async fn set_i64(pool: &SqlitePool, key: &str, value: i64) -> Result<()> {
    set(pool, key, &value.to_string()).await
}

pub async fn get_i64(pool: &SqlitePool, key: &str) -> Result<Option<i64>> {
    Ok(get(pool, key).await?.and_then(|v| v.parse().ok()))
}
