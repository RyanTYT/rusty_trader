//! `/status` — one screen: liveness, load, ordering latency, every gauge.
//!
//! Process-level numbers are a fixed list; gauges are discovered from
//! `hotpath_gauge` so a new instrumented gauge shows up without a code change.
//! `bar_sub_errors_*` (per-contract) collapses into one row to keep the table
//! readable.

use anyhow::Result;

use crate::db;
use crate::format::humanise::{bytes, clock, duration, ms};
use crate::format::sparkline::sparkline;
use crate::state::Shared;
use crate::tg::rich::{table, Align};

const MINUTES: i64 = 60;
const STEP: i64 = 60;
/// Sparklines are the expensive part (one range query each).
const SPARK_KEYS: usize = 8;

const WIRE: &str = "histogram_quantile(0.99, sum by (le) (rate(hotpath_function_duration_seconds_bucket{function=~\".*_order_submit_ibkr_wire\"}[5m])))";

pub async fn run(state: &Shared, _args: &[&str]) -> Result<String> {
    let now = db::now();
    let (sys_open, metric_open) = db::messages::firing_counts(&state.db).await?;
    let prom_up = state.prom.healthy().await;

    let threads = state.prom.instant("hotpath_threads").await.unwrap_or(None);
    let cpu = state
        .prom
        .instant("sum(hotpath_thread_cpu_percent)")
        .await
        .unwrap_or(None);
    let rss = state.prom.instant("hotpath_rss_bytes").await.unwrap_or(None);
    let uptime = state
        .prom
        .instant("hotpath_uptime_seconds")
        .await
        .unwrap_or(None);
    let wire = state.prom.instant(WIRE).await.unwrap_or(None);

    let mut summary = vec![
        row(
            "threads",
            threads.map(|v| format!("{v:.0}")).unwrap_or_else(|| "—".into()),
            spark(state, "hotpath_threads").await,
        ),
        row(
            "cpu",
            cpu.map(|v| format!("{v:.1} %")).unwrap_or_else(|| "—".into()),
            spark(state, "sum(hotpath_thread_cpu_percent)").await,
        ),
        row(
            "rss",
            rss.map(bytes).unwrap_or_else(|| "—".into()),
            String::new(),
        ),
        row(
            "uptime",
            uptime.map(duration).unwrap_or_else(|| "—".into()),
            String::new(),
        ),
        row("wire p99", ms(wire), spark(state, WIRE).await),
    ];
    summary.sort_by(|a, b| a[0].cmp(&b[0]));

    let mut gauges: Vec<(String, Option<f64>)> = state
        .prom
        .instant_all("hotpath_gauge")
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(label, value)| {
            let key = label.strip_prefix("key=").unwrap_or(&label).to_string();
            (!key.is_empty()).then_some((key, value))
        })
        .collect();
    gauges.sort_by(|a, b| a.0.cmp(&b.0));

    let (errors, others): (Vec<_>, Vec<_>) = gauges
        .into_iter()
        .partition(|(key, _)| key.starts_with("bar_sub_errors"));

    let mut rows = Vec::new();
    for (index, (key, value)) in others.iter().enumerate() {
        let trend = if index < SPARK_KEYS {
            spark(state, &format!("hotpath_gauge{{key=\"{key}\"}}")).await
        } else {
            String::new()
        };
        rows.push(row(key, gauge_value(key, *value), trend));
    }
    if !errors.is_empty() {
        let sum: f64 = errors.iter().filter_map(|(_, v)| *v).sum();
        rows.push(vec![
            "bar_sub_errors".to_string(),
            format!("{} series · Σ {sum:.0}", errors.len()),
            String::new(),
        ]);
    }

    let mut out = String::from("<h3>⏱ Status</h3>");
    out.push_str(&format!(
        "<p>Prometheus {} · alerts <b>{sys_open}</b> system / <b>{metric_open}</b> metric · <i>{} UTC</i></p>",
        if prom_up { "up" } else { "DOWN" },
        clock(now)
    ));
    out.push_str(&table(
        &["Process", "Value", "60 min"],
        &summary,
        &[Align::Left, Align::Right, Align::Left],
        None,
        true,
    ));

    if rows.is_empty() {
        out.push_str("<p><i>no hotpath gauges reported</i></p>");
    } else {
        out.push_str("<h4>Gauges</h4>");
        out.push_str(&table(
            &["Gauge", "Value", "60 min"],
            &rows,
            &[Align::Left, Align::Right, Align::Left],
            None,
            true,
        ));
        let with_trend = rows.iter().filter(|r| !r[2].is_empty()).count();
        out.push_str(&format!(
            "<footer>{with_trend} trend(s) · {MINUTES} min at {STEP} s</footer>"
        ));
    }
    Ok(out)
}

fn row(name: &str, value: String, trend: String) -> Vec<String> {
    vec![name.to_string(), value, trend]
}

async fn spark(state: &Shared, query: &str) -> String {
    let values = state
        .prom
        .range(query, MINUTES, STEP)
        .await
        .unwrap_or_default();
    if values.is_empty() {
        String::new()
    } else {
        sparkline(&values)
    }
}

fn gauge_value(key: &str, value: Option<f64>) -> String {
    let Some(value) = value else {
        return "—".into();
    };
    if key.ends_with("_seconds") {
        format!("{value:.2} s")
    } else if key.ends_with("_bytes") {
        bytes(value)
    } else if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value:.2}")
    }
}
