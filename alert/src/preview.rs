//! A human-in-the-loop render check for every interactive element the bot can
//! send: one message holding a rich table, caption, footer, inline keyboard and
//! a link, followed by a checklist of what each piece must do.
//!
//! It is deliberately not an assertion test. It sends the message, prints the
//! checklist and passes; the reader verifies the rendering in Telegram. Credentials
//! come from the environment only (`TG_BOT_TOKEN`, `TG_CHAT_ID`) — the test never
//! reads `.env` itself.

use anyhow::Result;

use crate::commands::account;
use crate::state::Shared;
use crate::tg::rich::{table, Align};

/// Callback data of the preview restart button. It is intentionally never
/// registered in `meta`, so pressing it must answer "confirmation expired".
const RESTART_PREVIEW: &str = "restart:preview:0";

/// The preview's own keyboard. The account buttons use `pv:` data so the bot
/// can append a Back button after expanding.
pub fn keyboard() -> Vec<Vec<(&'static str, &'static str)>> {
    vec![
        vec![("Show all", "pv:all"), ("Top 5", "pv:top")],
        vec![("Status · all", "sv:all"), ("Status · top", "sv:top")],
        vec![("Restart?", RESTART_PREVIEW)],
    ]
}

/// Keep every button inside the preview namespace, so collapsing comes back
/// here (and keeps the Back row) instead of falling into the plain command.
fn own(rows: Vec<Vec<(&'static str, &'static str)>>) -> Vec<Vec<(&'static str, &'static str)>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|(label, data)| {
                    let data = data
                        .strip_prefix("acct:")
                        .map(|rest| match rest {
                            "all" => "pv:all",
                            "top" => "pv:top",
                            _ => data,
                        })
                        .or_else(|| {
                            data.strip_prefix("status:").map(|rest| match rest {
                                "all" => "sv:all",
                                "top" => "sv:top",
                                _ => data,
                            })
                        })
                        .unwrap_or(data);
                    (label, data)
                })
                .collect()
        })
        .collect()
}

/// Expand or collapse this message's holdings in place, keeping a way back.
/// Route a `pv:` / `sv:` callback from the preview message.
pub async fn handle(state: &Shared, chat_id: i64, message_id: i64, data: &str) -> Result<()> {
    match data.split_once(':').unwrap_or((data, "")) {
        ("pv", "back") => back(state, chat_id, message_id).await,
        ("pv", "all") => toggle(state, chat_id, message_id, true).await,
        ("pv", "top") => toggle(state, chat_id, message_id, false).await,
        ("sv", "all") => status(state, chat_id, message_id, true).await,
        ("sv", "top") => status(state, chat_id, message_id, false).await,
        _ => Ok(()),
    }
}

pub async fn toggle(state: &Shared, chat_id: i64, message_id: i64, all: bool) -> Result<()> {
    tracing::info!("preview toggle all={all} message={message_id}");
    let snapshot = account::fetch(state).await?;
    let toggle = account::needs_toggle(&snapshot);
    let mut rows = own(account::keyboard(all, toggle));
    rows.push(vec![("⬅ Back", "pv:back")]);
    state
        .tg
        .edit_rich(chat_id, message_id, &account::render(&snapshot, all), &rows)
        .await
}

/// The same toggle for `/status`, also staying inside the preview.
pub async fn status(state: &Shared, chat_id: i64, message_id: i64, all: bool) -> Result<()> {
    tracing::info!("preview status all={all} message={message_id}");
    let (text, series) = crate::commands::status::run(state, all).await?;
    let mut rows = own(crate::commands::status::keyboard(all, series));
    rows.push(vec![("⬅ Back", "pv:back")]);
    state.tg.edit_rich(chat_id, message_id, &text, &rows).await
}

/// Put the checklist message back on the same message id.
pub async fn back(state: &Shared, chat_id: i64, message_id: i64) -> Result<()> {
    state
        .tg
        .edit_rich(chat_id, message_id, &html(), &keyboard())
        .await
}

pub fn html() -> String {
    let rows = vec![
        vec![
            "AAPL".into(),
            "USD".into(),
            "10.00".into(),
            "182.40".into(),
            "2,469.20".into(),
        ],
        vec![
            "CASH:SGD".into(),
            "SGD".into(),
            "12,345.60".into(),
            "1.00".into(),
            "12,345.60".into(),
        ],
        vec![
            "TSLA 2026-12-18 250C".into(),
            "USD".into(),
            "-1.50".into(),
            "8.20".into(),
            "-16.60".into(),
        ],
    ];

    let mut html = String::from("<h3>🧪 Interactive component check</h3>");
    html.push_str(
        "<p>Everything the bot can render is packed into this one message on purpose: a rich \
         table with its caption, headings, a footer, a link and one button of every kind. \
         Press each button once and walk the checklist below.</p>",
    );
    html.push_str(&table(
        &["Symbol", "Ccy", "Qty", "Avg", "SGD"],
        &rows,
        &[
            Align::Left,
            Align::Left,
            Align::Right,
            Align::Right,
            Align::Right,
        ],
        Some("component preview · 3 rows · left/left/right/right/right"),
        true,
    ));

    html.push_str("<h4>What each component should do</h4>");
    html.push_str(
        "<p><b>1 · Table</b> — bordered, striped, compact; the caption sits above the grid \
         and the header row is emphasised. Digits line up on the right, symbols on the left.</p>",
    );
    html.push_str(
        "<p><b>2 · Headings</b> — the title is larger than the section heading; both are \
         bold and unindented.</p>",
    );
    html.push_str(
        "<p><b>3 · Footer</b> — a small, muted line at the very bottom of the message.</p>",
    );
    html.push_str(
        "<p><b>4 · Link</b> — <a href=\"https://core.telegram.org/bots/api#rich-messages\">\
         rich message documentation</a> opens in your browser when tapped.</p>",
    );
    html.push_str(
        "<p><b>5 · <i>Show all</i></b> — refetches <code>/account</code> and edits \
         <i>this</i> message in place: reconciliation rows past five and holdings past \
         twelve appear. <b>6 · <i>Top 5</i></b> collapses both again. If the trading bot is \
         down, the edit reports that it could not reach the API — that is the expected \
         failure path.</p>",
    );
    html.push_str(
        "<p><b>7 · <i>Status · all</i></b> — the same toggle for <code>/status</code>: every \
         gauge row and every sparkline instead of the first eight. <b>8 · <i>Status · top</i></b> \
         re-collapses.</p>",
    );
    html.push_str(
        "<p><b>9 · <i>Restart?</i></b> — this prompt nonce was never registered, so the bot \
         must answer <b>confirmation expired — run /restart again</b> and restart nothing. \
         Pressing it is safe.</p>",
    );
    html.push_str(
        "<p><b>10 · Command menu</b> (not embeddable) — type <code>/</code> in the chat: the \
         menu must list every command with its description, set by <code>setMyCommands</code> \
         at boot.</p>",
    );
    html.push_str(
        "<p>If a table shows as plain monospace text instead of a grid, this client rejects \
         rich messages and the bot fell back to <code>&lt;pre&gt;</code> — note that down.</p>",
    );
    html.push_str("<footer>component preview · sent by <code>cargo test</code></footer>");
    html
}

#[tokio::test]
#[ignore = "sends a real Telegram message; run explicitly"]
async fn every_interactive_component_in_one_message() {
    let var = |name: &str| {
        std::env::var(name)
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
    };
    let (Some(token), Some(chat)) = (var("TG_BOT_TOKEN"), var("TG_CHAT_ID")) else {
        eprintln!(
            "SKIPPED: TG_BOT_TOKEN / TG_CHAT_ID are unset (or empty). Run it as:\n  \
             cd APP/alert && set -a; source ../.env; set +a; \
             cargo test --features preview preview -- --ignored --nocapture"
        );
        return;
    };
    let chat_id: i64 = chat
        .parse()
        .expect("TG_CHAT_ID must be the numeric chat id");

    let tg = crate::tg::Tg::new(token, "https://api.telegram.org".into());
    let id = tg
        .send_rich(chat_id, &html(), &keyboard(), false)
        .await
        .expect("sending the component preview");

    eprintln!(
        "component preview sent as message {id}.\n\
         CHECK, in Telegram, that:\n\
         \u{2022} the table is a bordered, striped grid with a caption, not monospace text;\n\
         \u{2022} Symbol/Ccy are left-aligned and Qty/Avg/SGD right-aligned;\n\
         \u{2022} the title is larger than the section heading, and the footer is small and muted;\n\
         \u{2022} the link opens the Bot API rich-message page;\n\
         \u{2022} Show all / Top 5 edit this message in place (5 reconciliation rows, 12 holdings);\n\
         \u{2022} Status · all / Status · top do the same for the gauge table;\n\
         \u{2022} Restart? answers \u{201c}confirmation expired\u{201d} and restarts nothing;\n\
         \u{2022} typing `/` lists every command with its description.\n\
         This test passes on delivery; the rendering is yours to confirm."
    );
}
