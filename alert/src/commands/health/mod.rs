//! `/health` — are the bot's dependencies reachable, and is the roster up.

use std::time::Instant;

use anyhow::Result;

use crate::db;
use crate::roster;
use crate::state::Shared;
use crate::tg::rich::{table, Align};

pub async fn run(state: &Shared, _args: &[&str]) -> Result<String> {
    let mut rows: Vec<(&str, bool, String)> = Vec::new();

    let started = Instant::now();
    match state.tg.me().await {
        Ok(username) => rows.push((
            "telegram",
            true,
            format!("@{username} · {} ms", started.elapsed().as_millis()),
        )),
        Err(err) => rows.push(("telegram", false, format!("{err:#}"))),
    }

    let started = Instant::now();
    let prom_ok = state.prom.healthy().await;
    rows.push((
        "prometheus",
        prom_ok,
        if prom_ok {
            format!("up · {} ms", started.elapsed().as_millis())
        } else {
            "down".to_string()
        },
    ));

    let counts: sqlx::Result<(i64, i64, i64)> = sqlx::query_as(
        "SELECT (SELECT count(*) FROM messages),
                (SELECT count(*) FROM messages WHERE state = 'firing'),
                (SELECT count(*) FROM commands WHERE status = 'open')",
    )
    .fetch_one(&state.db)
    .await;
    rows.push(match counts {
        Ok((total, firing, open)) => (
            "sqlite",
            true,
            format!("{total} messages · {firing} firing · {open} open commands"),
        ),
        Err(err) => ("sqlite", false, format!("{err:#}")),
    });

    let roster = roster::load(state).await;
    rows.push(roster_row(&roster));

    let table_rows = rows
        .into_iter()
        .map(|(name, ok, detail)| {
            vec![
                name.to_string(),
                if ok { "✅".into() } else { "❌".into() },
                crate::tg::render::truncate(&detail, 90),
            ]
        })
        .collect::<Vec<_>>();

    let mut out = String::from("<h3>🩺 Health</h3>");
    out.push_str(&table(
        &["Check", "State", "Detail"],
        &table_rows,
        &[Align::Left, Align::Center, Align::Left],
        None,
        true,
    ));
    out.push_str(&format!(
        "<footer>checked {} UTC · {} alert stream</footer>",
        crate::format::humanise::clock(db::now()),
        if state.alerts.is_closed() { "DOWN" } else { "ok" }
    ));
    Ok(out)
}

fn roster_row(roster: &roster::Roster) -> (&'static str, bool, String) {
    if !roster.connected {
        return ("roster", false, "Postgres not connected at boot".into());
    }
    if let Some(err) = &roster.error {
        return ("roster", false, format!("query failed: {err}"));
    }
    let missing = roster.missing();
    if missing.is_empty() {
        (
            "roster",
            true,
            format!("{}/{} active live", roster.live_count(), roster.expected_count()),
        )
    } else {
        let names = missing
            .iter()
            .map(|entry| entry.strategy.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        (
            "roster",
            false,
            format!(
                "{}/{} live · missing: {names}",
                roster.live_count(),
                roster.expected_count()
            ),
        )
    }
}
