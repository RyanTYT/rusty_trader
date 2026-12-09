//! `/help` — the command list as tap-able buttons plus a plain-text table.

use anyhow::Result;

use crate::state::Shared;

pub fn keyboard() -> Vec<Vec<(&'static str, &'static str)>> {
    vec![
        vec![("⏱ Status", "/status"), ("🩺 Health", "/health")],
        vec![("💼 Account", "/account"), ("📜 Logs", "/logs")],
        vec![("🧵 Strategies", "/strategies")],
        vec![("❓ Help", "/help")],
    ]
}

pub async fn run(_state: &Shared, _args: &[&str]) -> Result<String> {
    let rows = [
        ("/status", "threads, CPU, memory, wire p99, bar lag"),
        ("/health", "Telegram, Prometheus and sqlite checks"),
        ("/logs [level] [n]", "recent log lines, e.g. /logs ERROR 40"),
        ("/account", "cash, equity and working orders"),
        ("/strategies", "strategy threads: live or dead"),
        ("/restart [force]", "recycle the trading container (guarded)"),
        ("/cancel <id> [, …]", "mark open command(s) cancelled"),
        ("/help", "this list"),
    ];

    let width = rows
        .iter()
        .map(|(command, _)| command.len())
        .max()
        .unwrap_or(0);
    let mut out = String::from("<b>🤖 COMMANDS</b>\n<pre>");
    for (command, what) in rows {
        out.push_str(&format!("{command:<width$}  {what}\n", width = width));
    }
    out.pop();
    out.push_str("</pre>");
    Ok(out)
}
