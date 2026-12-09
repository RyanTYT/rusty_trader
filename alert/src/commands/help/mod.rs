//! `/help` — the command list as tap-able buttons plus a plain-text table.

use anyhow::Result;

use crate::state::Shared;
use crate::tg::render::escape;

pub fn keyboard() -> Vec<Vec<(&'static str, &'static str)>> {
    vec![
        vec![("⏱ Status", "/status"), ("🩺 Health", "/health")],
        vec![("💼 Account", "/account"), ("📜 Logs", "/logs")],
        vec![("🧵 Strategies", "/strategies")],
        vec![("❓ Help", "/help")],
    ]
}

pub async fn run(_state: &Shared, _args: &[&str]) -> Result<String> {
    Ok(render())
}

fn render() -> String {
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
        // The usage column contains placeholders like `<id>`, which Telegram
        // would parse as HTML tags. Escape the whole row; the rendered width
        // is unchanged, so the alignment still holds.
        out.push_str(&escape(&format!(
            "{command:<width$}  {what}\n",
            width = width
        )));
    }
    out.pop();
    out.push_str("</pre>");
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn placeholders_are_escaped() {
        let body = super::render();
        assert!(body.contains("&lt;id&gt;"), "usage column must be escaped");
        assert!(!body.contains("<id>"), "a raw <id> fails Telegram's parser");
    }
}
