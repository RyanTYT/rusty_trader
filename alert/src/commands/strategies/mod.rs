//! `/strategies` — expected roster vs the threads hotpath can see.

use anyhow::Result;

use crate::roster::{self, Roster};
use crate::state::Shared;
use crate::tg::rich::{table, Align};

pub async fn run(state: &Shared, _args: &[&str]) -> Result<String> {
    let roster = roster::load(state).await;
    Ok(render(state, &roster).await)
}

async fn render(state: &Shared, roster: &Roster) -> String {
    let mut out = String::from("<h3>🧵 Strategies</h3>");

    if !roster.connected {
        out.push_str("<p><i>no roster: Postgres was not reachable at boot</i></p>");
    } else if let Some(err) = &roster.error {
        out.push_str(&format!("<p><i>roster query failed: {}</i></p>", rich_escape(err)));
    } else {
        let missing = roster.missing();
        out.push_str(&format!(
            "<p>{}/{} live{} · {} row(s)</p>",
            roster.live_count(),
            roster.expected_count(),
            if missing.is_empty() {
                String::new()
            } else {
                format!(" · <b>{}</b> missing", missing.len())
            },
            roster.entries.len()
        ));
    }

    if roster.entries.is_empty() {
        out.push_str("<p><i>no strategy threads visible: roster empty and no `*_strat` CPU series</i></p>");
        return out;
    }

    let rows = roster
        .entries
        .iter()
        .map(|entry| {
            vec![
                entry.strategy.clone(),
                entry.status.clone().unwrap_or_else(|| "—".to_string()),
                if entry.live() { "✅".into() } else { "❌".into() },
                entry
                    .cpu
                    .map(|cpu| format!("{cpu:.1}%"))
                    .unwrap_or_else(|| "—".to_string()),
            ]
        })
        .collect::<Vec<_>>();

    out.push_str(&table(
        &["Strategy", "Status", "Live", "CPU"],
        &rows,
        &[Align::Left, Align::Left, Align::Center, Align::Right],
        None,
        true,
    ));

    let strays = roster.strays();
    if !strays.is_empty() {
        out.push_str(&format!(
            "<footer>{} live thread(s) with no roster row</footer>",
            strays.len()
        ));
    }
    if let Some(threads) = state.prom.instant("hotpath_threads").await.unwrap_or(None) {
        out.push_str(&format!(
            "<footer>process: {threads:.0} threads · strategies live {}/{} · ❌ = no CPU series</footer>",
            roster.live_count(),
            roster.expected_count()
        ));
    }
    out
}

fn rich_escape(text: &str) -> String {
    crate::tg::render::escape(text)
}
