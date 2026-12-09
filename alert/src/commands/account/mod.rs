//! `/account` — the broker's view, our books, and the difference between them.
//!
//! `GET /account` on the trading app returns `broker` (read live through the
//! IBKR position/account streams), `strategies` (our memoised valuation) and
//! `reconcile` (the two position books merged row by row). Neither side is
//! derived from the other, so a `mismatch` row is a real disagreement.
//!
//! The position list is shown top-5 by SGD with a button that edits the same
//! message to the full list (callback data `acct:all`), and back (`acct:top`).

use anyhow::Result;

use crate::format::humanise::money;
use crate::state::Shared;
use crate::tg::rich::{table, Align};
use crate::trading::{Cash, RowStatus, Snapshot};

const TOP: usize = 5;

pub async fn run(state: &Shared, all: bool) -> Result<(String, usize)> {
    let snapshot = fetch(state).await?;
    let count = snapshot.reconcile.rows.len();
    Ok((render(&snapshot, all), count))
}

/// Edit the message a button was pressed on (no new chat message, no journal).
pub async fn expand(state: &Shared, chat_id: i64, message_id: i64, all: bool) -> Result<()> {
    let snapshot = fetch(state).await?;
    let count = snapshot.reconcile.rows.len();
    state
        .tg
        .edit_rich(chat_id, message_id, &render(&snapshot, all), &keyboard(all, count))
        .await
}

pub fn keyboard(all: bool, positions: usize) -> Vec<Vec<(&'static str, &'static str)>> {
    if positions <= TOP {
        return Vec::new();
    }
    if all {
        vec![vec![("Top 5", "acct:top")]]
    } else {
        vec![vec![("Show all", "acct:all")]]
    }
}

async fn fetch(state: &Shared) -> Result<Snapshot> {
    state.trading.account().await
}

fn render(snapshot: &Snapshot, all: bool) -> String {
    let mut out = String::from("<h3>💼 Account</h3>");

    match &snapshot.broker {
        Some(broker) => {
            let base_cash = match broker.base_cash {
                Some(value) => format!(
                    "{} cash {}{}",
                    broker.base_currency,
                    money(value),
                    if broker.base_cash_derived { "*" } else { "" }
                ),
                None => format!("{} cash ?", broker.base_currency),
            };
            out.push_str(&format!(
                "<p>{} · NL <b>{}</b> · cash {} · {}</p>",
                crate::tg::render::escape(&broker.account),
                broker.net_liquidation.map(money).unwrap_or_else(|| "?".into()),
                broker.total_cash.map(money).unwrap_or_else(|| "?".into()),
                base_cash,
            ));
            out.push_str(&format!(
                "<footer>broker read {} · snapshot {}{}</footer>",
                crate::tg::render::escape(&broker.fetched_at),
                crate::tg::render::escape(&snapshot.updated_at),
                if broker.base_cash_derived {
                    format!(
                        " · * {} cash backed out of the totals (no {} balance row)",
                        broker.base_currency, broker.base_currency
                    )
                } else {
                    String::new()
                },
            ));
        }
        None => {
            out.push_str(&format!(
                "<p><b>broker unavailable</b> · <i>{}</i></p>",
                crate::tg::render::escape(snapshot.broker_error.as_deref().unwrap_or("no reply"))
            ));
        }
    }

    let (cash, cash_sgd_delta) = cash_rows(
        snapshot.broker.as_ref().map(|b| b.cash.as_slice()).unwrap_or(&[]),
        &snapshot.reconcile.book_cash,
    );
    if !cash.is_empty() {
        let caption = format!(
            "Δ in each currency · Σ|Δ| ≈ SGD {} · book last written {} (sync is boot-only)",
            money(cash_sgd_delta),
            snapshot
                .book_updated_at
                .as_deref()
                .map(crate::tg::render::escape)
                .unwrap_or_else(|| "?".into()),
        );
        out.push_str("<h4>Cash</h4>");
        out.push_str(&table(
            &["Ccy", "Broker", "Book", "Δ", "Δ SGD"],
            &cash,
            &[
                Align::Left,
                Align::Right,
                Align::Right,
                Align::Right,
                Align::Right,
            ],
            Some(&caption),
            true,
        ));
    }

    let rows = &snapshot.reconcile.rows;
    if !rows.is_empty() {
        let limit = if all { rows.len() } else { TOP };
        let position_rows = rows
            .iter()
            .take(limit)
            .map(|row| {
                vec![
                    glyph(row.status).to_string(),
                    row.symbol.clone(),
                    row.asset.clone(),
                    row.currency.clone(),
                    trim(row.broker_qty),
                    trim(row.book_qty),
                    row.avg_cost.map(trim).unwrap_or_else(|| "—".into()),
                    trim(row.delta),
                    row.sgd.map(money).unwrap_or_else(|| "?".into()),
                ]
            })
            .collect::<Vec<_>>();
        let caption = format!(
            "{} of {} positions · Σ|Δ| ≈ SGD {} · {} mismatch · {} broker-only · {} book-only",
            position_rows.len(),
            rows.len(),
            money(snapshot.reconcile.abs_delta_sgd),
            snapshot.reconcile.mismatches,
            snapshot.reconcile.broker_only,
            snapshot.reconcile.book_only,
        );
        out.push_str("<h4>Positions</h4>");
        out.push_str(&table(
            &["", "Symbol", "Asset", "Ccy", "Broker", "Book", "Avg", "Δ", "SGD"],
            &position_rows,
            &[
                Align::Center,
                Align::Left,
                Align::Left,
                Align::Left,
                Align::Right,
                Align::Right,
                Align::Right,
                Align::Right,
                Align::Right,
            ],
            Some(&caption),
            true,
        ));
    } else if snapshot.broker.is_some() {
        out.push_str("<p><i>no positions on either side</i></p>");
    }

    let mut strategies = snapshot.strategies.iter().collect::<Vec<_>>();
    strategies.sort_by(|a, b| b.sgd.unwrap_or(f64::MIN).total_cmp(&a.sgd.unwrap_or(f64::MIN)));
    if !strategies.is_empty() {
        out.push_str("<h4>Equity</h4>");
        let rows = strategies
            .into_iter()
            .map(|strategy| {
                vec![
                    strategy.name.clone(),
                    strategy.sgd.map(money).unwrap_or_else(|| "?".into()),
                ]
            })
            .collect::<Vec<_>>();
        out.push_str(&table(
            &["Strategy", "SGD"],
            &rows,
            &[Align::Left, Align::Right],
            None,
            true,
        ));
    }

    out.push_str(&format!(
        "<p>total <b>{}</b> (hub {}) · {} order(s) working</p>",
        money(snapshot.total_sgd),
        money(snapshot.hub_sgd),
        snapshot.open_orders
    ));
    out.push_str("<footer>Δ = broker − book · ✓ ok · ⚠ mismatch · ＋ broker-only · − book-only</footer>");
    out
}

/// Merges the broker's cash list with the book's `CASH:*` rows.
///
/// Returns the table rows plus Σ|Δ| in SGD — the only cross-currency number
/// that means anything, since the native deltas are in different units.
fn cash_rows(broker: &[Cash], book: &[Cash]) -> (Vec<Vec<String>>, f64) {
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Side {
        quantity: f64,
        sgd: Option<f64>,
    }

    let mut merged: BTreeMap<String, (Side, Side)> = BTreeMap::new();
    for cash in broker {
        let side = &mut merged.entry(cash.currency.clone()).or_default().0;
        side.quantity += cash.quantity;
        side.sgd = match (side.sgd, cash.sgd) {
            (Some(a), Some(b)) => Some(a + b),
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
    }
    for cash in book {
        let side = &mut merged.entry(cash.currency.clone()).or_default().1;
        side.quantity += cash.quantity;
        side.sgd = match (side.sgd, cash.sgd) {
            (Some(a), Some(b)) => Some(a + b),
            (Some(a), None) => Some(a),
            (None, b) => b,
        };
    }

    let mut total = 0.0;
    let rows = merged
        .into_iter()
        .map(|(currency, (broker, book))| {
            let native = broker.quantity - book.quantity;
            // A currency absent from one side is worth zero there, not
            // unknown: the other side's valuation alone is the difference.
            let sgd = match (broker.sgd, book.sgd) {
                (Some(b), Some(k)) => Some(b - k),
                (Some(b), None) => Some(b),
                (None, Some(k)) => Some(-k),
                (None, None) => None,
            };
            let sgd = match sgd {
                Some(delta) => {
                    total += delta.abs();
                    money(delta)
                }
                None => "—".to_string(),
            };
            vec![currency, money(broker.quantity), money(book.quantity), money(native), sgd]
        })
        .collect();
    (rows, total)
}

fn glyph(status: RowStatus) -> &'static str {
    match status {
        RowStatus::Ok => "✓",
        RowStatus::Mismatch => "⚠",
        RowStatus::BrokerOnly => "＋",
        RowStatus::BookOnly => "−",
    }
}

fn trim(value: f64) -> String {
    if value.fract() == 0.0 {
        format!("{value:.0}")
    } else {
        format!("{value:.4}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trading::PositionRow;

    const SNAPSHOT: &str = r#"{
        "broker": {
            "account": "DU1",
            "net_liquidation": 1000.0,
            "total_cash": 500.0,
            "cash": [{"currency": "SGD", "quantity": 500.0}],
            "fetched_at": "2026-12-09T01:00:00Z"
        },
        "broker_error": null,
        "strategies": [
            {"name": "zeta", "sgd": 10.0},
            {"name": "alpha", "sgd": 20.0}
        ],
        "hub_sgd": 900.0,
        "total_sgd": 930.0,
        "reconcile": {
            "rows": [
                {"symbol": "AAPL", "asset": "stock", "currency": "USD",
                 "broker_qty": 10.0, "book_qty": 7.0, "delta": 3.0,
                 "avg_cost": 100.0, "sgd": 1300.0, "status": "mismatch"},
                {"symbol": "MSFT", "asset": "stock", "currency": "USD",
                 "broker_qty": 2.0, "book_qty": 2.0, "delta": 0.0,
                 "avg_cost": 50.0, "sgd": 200.0, "status": "ok"}
            ],
            "mismatches": 1,
            "broker_only": 0,
            "book_only": 0,
            "abs_delta_sgd": 390.0,
            "book_cash": [{"currency": "SGD", "quantity": 400.0}]
        },
        "open_orders": 2,
        "updated_at": "2026-12-09T01:00:01Z"
    }"#;

    #[test]
    fn renders_native_tables_with_mismatch_marks() {
        let snapshot: Snapshot = serde_json::from_str(SNAPSHOT).unwrap();
        let text = render(&snapshot, false);

        assert!(text.contains("<h3>💼 Account</h3>"));
        assert!(text.contains("<table bordered striped compact>"));
        assert!(text.contains("<caption>2 of 2 positions"), "{text}");
        assert!(text.contains("1 mismatch"), "{text}");
        assert!(text.contains("⚠"), "{text}");
        assert!(text.contains("✓"), "{text}");
        assert!(text.contains("Σ|Δ| ≈ SGD 390.00"), "{text}");
        // cash merge: broker 500 vs book 400
        assert!(text.contains("<td align=\"right\">500.00</td>"), "{text}");
        // equity sorted descending
        let alpha = text.find("alpha").unwrap();
        let zeta = text.find("zeta").unwrap();
        assert!(alpha < zeta);
    }

    /// The base currency is a *balance*; `BASE` rows (totals) never reach the
    /// bot, and cash rows carry an SGD valuation so the delta is comparable.
    const MULTI_CASH: &str = r#"{
        "broker": {
            "account": "DU1",
            "net_liquidation": 1000.0,
            "total_cash": 300.0,
            "base_currency": "SGD",
            "base_cash": -5.0,
            "base_cash_derived": false,
            "cash": [
                {"currency": "GBP", "quantity": -317.18, "sgd": -540.0},
                {"currency": "SGD", "quantity": -5.0, "sgd": -5.0}
            ],
            "fetched_at": "2026-12-09T01:00:00Z"
        },
        "broker_error": null,
        "strategies": [],
        "hub_sgd": 0.0,
        "total_sgd": 0.0,
        "reconcile": {
            "rows": [],
            "mismatches": 0,
            "broker_only": 0,
            "book_only": 0,
            "abs_delta_sgd": 0.0,
            "book_cash": [{"currency": "SGD", "quantity": 0.0, "sgd": 0.0}]
        },
        "open_orders": 0,
        "book_updated_at": "2026-12-08T22:00:00Z",
        "updated_at": "2026-12-09T01:00:01Z"
    }"#;

    #[test]
    fn cash_shows_the_base_balance_and_sgd_delta() {
        let snapshot: Snapshot = serde_json::from_str(MULTI_CASH).unwrap();
        let text = render(&snapshot, false);
        // the real SGD balance, not the BASE total
        assert!(text.contains("SGD cash -5.00"), "{text}");
        // GBP only exists on the broker side; its SGD delta is what matters
        assert!(text.contains("Σ|Δ| ≈ SGD 545.00"), "{text}");
        assert!(text.contains("book last written 2026-12-08T22:00:00Z"), "{text}");
    }

    #[test]
    fn derived_base_cash_is_marked() {
        let mut snapshot: Snapshot = serde_json::from_str(MULTI_CASH).unwrap();
        if let Some(broker) = snapshot.broker.as_mut() {
            broker.base_cash = Some(281_816.39);
            broker.base_cash_derived = true;
        }
        let text = render(&snapshot, false);
        assert!(text.contains("SGD cash 281,816.39*"), "{text}");
        assert!(text.contains("backed out of the totals"), "{text}");
    }

    #[test]
    fn top_five_collapses_and_keyboard_toggles() {
        let mut snapshot: Snapshot = serde_json::from_str(SNAPSHOT).unwrap();
        snapshot.reconcile.rows = (0..8)
            .map(|index| {
                let mut row = PositionRow {
                    symbol: format!("S{index}"),
                    asset: "stock".into(),
                    currency: "USD".into(),
                    broker_qty: 1.0,
                    book_qty: 1.0,
                    delta: 0.0,
                    avg_cost: Some(1.0),
                    sgd: Some(1.0),
                    status: RowStatus::Ok,
                };
                row.sgd = Some(100.0 - index as f64);
                row
            })
            .collect();

        let text = render(&snapshot, false);
        assert!(text.contains("5 of 8 positions"), "{text}");
        assert!(text.contains("S4"));
        assert!(!text.contains("S5"));

        let all = render(&snapshot, true);
        assert!(all.contains("8 of 8 positions"));
        assert!(all.contains("S7"));

        assert_eq!(keyboard(false, 8), vec![vec![("Show all", "acct:all")]]);
        assert_eq!(keyboard(true, 8), vec![vec![("Top 5", "acct:top")]]);
        assert!(keyboard(false, 5).is_empty());
    }

    #[test]
    fn broker_outage_still_renders_cash_and_equity() {
        let outage = SNAPSHOT.replace(
            r#""broker": {
            "account": "DU1",
            "net_liquidation": 1000.0,
            "total_cash": 500.0,
            "cash": [{"currency": "SGD", "quantity": 500.0}],
            "fetched_at": "2026-12-09T01:00:00Z"
        },"#,
            r#""broker": null,"#,
        );
        let snapshot: Snapshot = serde_json::from_str(&outage).unwrap();
        let text = render(&snapshot, false);
        assert!(text.contains("broker unavailable"), "{text}");
        assert!(text.contains("<h4>Cash</h4>"), "{text}");
        assert!(text.contains("<h4>Equity</h4>"), "{text}");
    }
}
