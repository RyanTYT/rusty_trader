//! Cross-strategy funding: absolute-weight allocation with FX-routed cash placement.
//!
//! Weights are absolute claims on the whole fund (`0.7` = "ideally 70% of the
//! fund"). A strategy that exists and does not ask to reallocate is frozen at
//! its actual equity; one with no rows yet is always seeded. `__unallocated__`
//! is the only slack actor: it absorbs leftovers, pays for conversions, and is
//! the `order_ref` of every funding FX order.
//!
//! Invariants: a strategy may only be **credited** in a currency listed in its
//! `cash_prefs` — an empty list means it accepts any currency and is paid in
//! kind from whatever the hub holds (decreases are unrestricted),
//! `sum(delta) == 0`, and nothing is booked for a conversion that could not be
//! planned.
//!
//! The hub's own negative cash is delivered from its positives before anything
//! plans against it: largest debt first, one awaited market order at a time.
//!
//! **T+1 caveat** — there is deliberately no settlement guard. A conversion
//! filled by a previous boot can still show as a debit while it settles, and
//! would be converted a *second* time here. Watch for this if funding ever runs
//! more than once a day; a same-day double-convert costs the spread twice.
//!
//! Needs `StrategyBroker::get_fund_value() -> Result<f64, String>` (awaited)
//! and `OrderEngine::place_order_checked(handle, pool, weak_client, order)
//! -> Result<i32, String>`.

use crate::database::tables::DbTables;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use ibapi::orders::{Action, order_builder::market_order};
use sqlx::PgPool;

#[cfg(not(feature = "backtest"))]
use crate::fx_commission::forex_commission;
#[cfg(feature = "backtest")]
use crate::backtester::helpers::fill_model::forex_commission;

use crate::{
    broker::contract_broker::ContractBroker,
    contract::{base_currency, build_contract_from_stock},
    database::{
        models::{AssetType, CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys},
        models_crud::current_positions::current_positions::{
            CurrentPositionsFullKeys, CurrentPositionsOps, CurrentPositionsPrimaryKeys,
            CurrentPositionsUpdateKeys,
        },
    },
    execution::order_engine::{OrderEngine, OrderIBKR},
    market_data::{
        consolidator::Consolidator,
        traits::{historical_data_supplier::PriceSupplier, strategy_value::GetStrategyValue},
    },
    schedule::contract_scheduler::ContractScheduler,
    strategy::strategy::{StrategyBrokerCore, StrategyFund},
};

/// The unallocated bucket: never in the roster, accepts any currency.
///
/// It is the funding hub — every funding FX order carries this as its
/// `order_ref`, and it absorbs whatever the roster does not claim.
pub const UNALLOCATED: &str = "__unallocated__";

const EPS: f64 = 1e-9;

/// Commission, in SGD, that IBKR charges for an FX order of `notional_sgd`:
/// 0.20 basis points of trade value, USD 2.00 minimum per order, booked in the
/// account's base currency.
fn fx_fee_sgd(notional_sgd: f64, usd_sgd: f64) -> f64 {
    forex_commission(notional_sgd / usd_sgd) * usd_sgd
}

/// SGD quantity to trade so `deficit_sgd` is cleared *after* the order's own
/// commission: buying `d` only nets `d - fee(d)`.
///
/// Solves `q = d + fee(q)` with `fee(q) = max(q * 0.20/10_000, 2 USD in SGD)`:
/// above `min_sgd * (1 - b) / b` (≈ SGD 135k) the bps term binds, below it the
/// USD 2.00 minimum does. Exactly one branch, no iteration.
fn sgd_topup_qty(deficit_sgd: f64, usd_sgd: f64) -> f64 {
    const BPS: f64 = 0.20 / 10_000.0;
    let min_sgd = forex_commission(0.0) * usd_sgd;
    let switch = min_sgd * (1.0 - BPS) / BPS;
    if deficit_sgd >= switch {
        deficit_sgd / (1.0 - BPS)
    } else {
        deficit_sgd + min_sgd
    }
}

/// What a funding pass did, for logging/telemetry.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct FundingSummary {
    /// Total fund value in SGD at the start of the pass.
    pub fund_value: f64,
    /// Target allocation per participating strategy, in SGD.
    pub allocations: Vec<(String, f64)>,
    /// Capital left in the unallocated hub.
    pub unallocated: f64,
}

/// Per-strategy working set for the allocation solve.
struct Book {
    /// Roster name.
    name: String,
    /// Funding preferences (weight, minimum, cash preferences, reallocate).
    fund: StrategyFund,
    /// Current equity in SGD.
    equity: f64,
    /// Current cash per currency, in units of that currency.
    cash: BTreeMap<String, f64>,
    /// Whether the strategy already has position rows in the DB.
    #[allow(dead_code)]
    exists: bool,
    /// Whether this pass may move money for it (reallocate requested or new).
    participating: bool,
    /// Solved target equity in SGD (0 when knocked out).
    target: f64,
}

impl Book {
    /// SGD the book should receive (positive) or pay (negative).
    fn delta(&self) -> f64 {
        self.target - self.equity
    }
}

/// One CASH row adjustment, in units of that currency.
struct Move {
    strategy: String,
    currency: String,
    quantity: f64,
}

/// Rebalance the roster to absolute weights, routing cash through the hub.
///
/// # Arguments
///
/// - `handle` — runtime used to hop DB work onto Tokio from this sync function;
/// - `client` — IBKR client, used for funding FX orders;
/// - `consolidator` — fund/strategy valuation and FX prices;
/// - `strategies` — the roster as `(name, StrategyFund)`;
/// - `pool` — DB pool for CASH rows.
///
/// # Behaviour
///
/// 1. Snapshot: fund value, per-strategy equity and CASH balances; append the
///    hub book and reject duplicate names.
/// 2. Validate: weights finite and non-negative, sum ≤ 1.
/// 3. Solve: scale absolute weights down when over-subscribed (warn), then
///    knock out, lowest rank first, any strategy whose rationed target is
///    below `min_capital`. Non-participating strategies stay at actual equity.
/// 4. Convert each cash currency to an SGD rate.
/// 5. Deliver the hub's negative cash from its own positives: largest debt
///    first, one market order at a time, awaiting each fill.
/// 6. Leg 1: payers drain into the hub, cheapest currency first; a payer whose
///    cash is all in positions is pushed negative in its last preferred
///    currency (real leverage, cleared on the next sale).
/// 7. Convert where the projected hub balance cannot cover a receiver in kind:
///    sell the hub's largest surplus, buy the receiver's top preference, place
///    a checked funding order and wait up to 60 s for the bought leg to land.
/// 8. Leg 2: pay receivers from actual hub balances, crediting only currencies
///    they accept. Anything left short is logged and counted as pending.
///
/// # Errors
///
/// Duplicate strategy names, weights summing above 1, a negative/non-finite
/// weight, a non-positive fund value or available capital, a failed FX price
/// lookup or DB write, a rejected funding order, a 60-second FX fill timeout,
/// or (under the `backtest` feature) any conversion at all.
pub async fn fund_strategies<R, B, S>(
    client: &Arc<R>,
    consolidator: &Arc<Consolidator<B, S>>,
    strategies: &[(String, StrategyFund)],
    pool: PgPool,
) -> Result<FundingSummary, String>
where
    R: crate::execution::order_engine::LocalOrderBroker + ContractBroker,
    B: crate::broker::data_broker::SharedBroker + 'static,
    S: ContractScheduler + Send + Sync,
{
    // ── Snapshot ────────────────────────────────────────────────────────
    let fund_value = consolidator.get_fund_value().await?;
    let rows = {
        let mut db = crate::database::db::DbDirect::connect(&pool);
        db.current_positions(&AssetType::Stock)
            .get_all_pos_grouped_by_strat()
            .await
            .map_err(|e| format!("funding: {e}"))?
    };

    let mut names = std::collections::HashSet::new();
    let mut has_dup = "";
    let mut books: Vec<Book> = Vec::with_capacity(strategies.len());
    for (name, fund_strat) in strategies {
        if !names.insert(name.as_str()) {
            has_dup = name.as_str();
        }
        let exists = rows.iter().any(
            |r| matches!(r, CurrentPositionsFullKeys::Stock(k) if k.strategy.as_str() == name),
        );
        let participating = fund_strat.to_reallocate || !exists;
        let equity = consolidator
            .get_strategy_sgd_value(&name)
            .await
            .unwrap_or(0.0);
        books.push(Book {
            name: name.to_string(),
            fund: fund_strat.clone(),
            equity,
            cash: BTreeMap::new(),
            exists,
            participating,
            target: 0.0,
        });
    }
    if has_dup != "" {
        return Err(format!("funding: duplicate strategy '{}'", has_dup));
    }
    books.push(Book {
        name: UNALLOCATED.to_string(),
        fund: StrategyFund::default(),
        equity: consolidator
            .get_strategy_sgd_value(UNALLOCATED)
            .await
            .unwrap_or(0.0),
        cash: BTreeMap::new(),
        exists: true,
        participating: false,
        target: 0.0,
    });
    let hub = books.len() - 1;

    for row in &rows {
        let CurrentPositionsFullKeys::Stock(k) = row else {
            continue;
        };
        let Some(ccy) = k.stock.strip_prefix("CASH:") else {
            continue;
        };
        if let Some(book) = books.iter_mut().find(|b| b.name == k.strategy) {
            *book.cash.entry(ccy.to_string()).or_default() += k.quantity;
        }
    }

    // ── Validate ────────────────────────────────────────────────────────
    let total_weight: f64 = books.iter().map(|b| b.fund.weight).sum();
    if total_weight > 1.0 + EPS {
        return Err(format!(
            "funding: weights sum to {total_weight}, must be <= 1"
        ));
    }
    for b in &books {
        if b.name == UNALLOCATED {
            continue;
        }
        if !b.fund.weight.is_finite() || b.fund.weight < 0.0 {
            return Err(format!("funding: '{}' has negative weight", b.name));
        }
    }

    // ── Solve: ration absolute wants across A, then knock out floor misses ──
    // Solve exactly which strategies are allocated and how much weight to give
    if fund_value <= 0.0 {
        return Err(format!("funding: non-positive fund value {fund_value}"));
    }
    let mut live: Vec<usize> = (0..hub).filter(|&i| books[i].participating).collect();
    let frozen: f64 = books
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != hub && !books[*i].participating)
        .map(|(_, b)| b.equity)
        .sum();
    let available = fund_value - frozen;

    // ── FX rates to SGD ────────────────────────────────────────────────
    let mut rates: BTreeMap<String, f64> = BTreeMap::new();
    let mut currencies: Vec<String> = books
        .iter()
        .flat_map(|b| b.cash.keys().chain(b.fund.cash_prefs.iter()).cloned())
        .collect();
    currencies.sort();
    currencies.dedup();
    for ccy in currencies {
        let rate = if ccy == base_currency() {
            1.0
        } else {
            consolidator
                .get_current_price(
                    build_contract_from_stock(
                        &format!("CASH:{ccy}"),
                        &String::new(),
                        &base_currency().to_string(),
                    ),
                    false,
                    &[],
                )
                .await?
        };
        rates.insert(ccy, rate);
    }

    // ── Deliver the hub's negative cash, then plan against what landed ──
    // `unknown` and the hub itself are bookkeeping, not allocations: when no
    // other strategy is funded this round, a negative hub is reported, not
    // fatal.
    let allocating = live
        .iter()
        .any(|&i| books[i].fund.weight > EPS && books[i].name != "unknown");

    let mut projected = match flush_hub_debit(&pool, client, &rates, consolidator.as_ref()).await {
        Ok(hub) => hub,
        Err(e) if !allocating => {
            tracing::warn!("funding: hub flatten failed, nothing to allocate this round: {e}");
            hub_cash(&pool).await?
        }
        Err(e) => return Err(e),
    };
    let mut pending = 0usize;

    if !allocating {
        tracing::info!(
            "funding: nothing to allocate this round (hub {available:.2} of {fund_value:.2})"
        );
        return Ok(FundingSummary {
            fund_value,
            allocations: Vec::new(),
            unallocated: available.max(0.0),
        });
    }

    if available < -EPS {
        return Err(format!(
            "funding: non-positive available capital {available}"
        ));
    }
    if available <= EPS {
        // Everything is already deployed (a restart on a funded book): there is
        // nothing in the hub to allocate, which is a no-op, not an error.
        tracing::info!("funding: nothing to allocate (hub {available:.2} of {fund_value:.2})");
        return Ok(FundingSummary {
            fund_value,
            allocations: Vec::new(),
            unallocated: available.max(0.0),
        });
    }
    loop {
        let sum_w: f64 = live.iter().map(|&i| books[i].fund.weight).sum();
        let scale = if sum_w > 0.0 {
            (available / (sum_w * fund_value)).min(1.0)
        } else {
            0.0
        };
        if scale < 1.0 - EPS {
            tracing::warn!(
                "funding: over-subscribed (wants {:.2} > available {available:.2}), scale {scale:.4}",
                sum_w * fund_value
            );
        }
        for &i in &live {
            books[i].target = scale * books[i].fund.weight * fund_value;
        }
        // Lowest rank first: smaller weight, higher priority number, name desc.
        let violator = live
            .iter()
            .copied()
            .filter(|&i| books[i].target < books[i].fund.min_capital)
            .min_by(|&a, &b| {
                books[a]
                    .fund
                    .weight
                    .total_cmp(&books[b].fund.weight)
                    .then(books[b].fund.priority.cmp(&books[a].fund.priority))
                    .then(books[b].name.cmp(&books[a].name))
            });
        let Some(i) = violator else { break };
        tracing::warn!(
            "funding: '{}' rationed target {:.2} < min_capital {:.2}, knocked out",
            books[i].name,
            books[i].target,
            books[i].fund.min_capital
        );
        books[i].target = 0.0;
        live.retain(|&x| x != i);
    }

    // ── Leg 1: payers drain into the hub (cheapest currency first) ──────
    let mut leg1: Vec<Move> = Vec::new();

    // Weight-0 books are residual placeholders (they can never receive
    // capital), so any CASH row they hold is bookkeeping residue: sweep
    // every row, signed as-is, into the hub so no book is left holding a
    // cross-currency net (e.g. +SGD / −USD) it can never spend.
    for book in books
        .iter()
        .filter(|b| b.participating && b.fund.weight <= EPS)
    {
        for (ccy, qty) in &book.cash {
            if qty.abs() <= EPS {
                continue;
            }
            leg1.push(Move {
                strategy: book.name.clone(),
                currency: ccy.clone(),
                quantity: -qty,
            });
            leg1.push(Move {
                strategy: UNALLOCATED.to_string(),
                currency: ccy.clone(),
                quantity: *qty,
            });
            *projected.entry(ccy.clone()).or_default() += *qty;
        }
    }

    for payer in books
        .iter()
        .filter(|b| b.participating && b.fund.weight > EPS && b.delta() < -EPS)
    {
        let mut need = -payer.delta();
        let mut candidates: Vec<(&String, f64)> = payer
            .cash
            .iter()
            .filter(|(_, qty)| **qty > 0.0)
            .map(|(ccy, qty)| (ccy, qty * *rates.get(ccy).unwrap_or(&1.0)))
            .collect();
        // Non-preferred positives first, then preferred in reverse order.
        candidates.sort_by(|a, b| {
            let rank = |ccy: &str| {
                payer
                    .fund
                    .cash_prefs
                    .iter()
                    .position(|p| p == ccy)
                    .map_or((0, 0), |i| (1, payer.fund.cash_prefs.len() - i))
            };
            rank(a.0).cmp(&rank(b.0)).then(b.1.total_cmp(&a.1))
        });
        for (ccy, value) in candidates {
            if need <= EPS {
                break;
            }
            let take = need.min(value);
            let units = take / rates.get(ccy).copied().unwrap_or(1.0);
            leg1.push(Move {
                strategy: payer.name.clone(),
                currency: ccy.clone(),
                quantity: -units,
            });
            leg1.push(Move {
                strategy: UNALLOCATED.to_string(),
                currency: ccy.clone(),
                quantity: units,
            });
            *projected.entry(ccy.clone()).or_default() += units;
            need -= take;
        }
        if need > EPS {
            // All cash is in positions: real leverage, clears on the next sale.
            let ccy = payer
                .fund
                .cash_prefs
                .last()
                .cloned()
                .unwrap_or_else(|| base_currency().to_string());
            let units = need / rates.get(&ccy).copied().unwrap_or(1.0);
            tracing::error!(
                "funding: '{}' is cash-short, pushing {ccy} negative by {need:.2} base units",
                payer.name
            );
            leg1.push(Move {
                strategy: payer.name.clone(),
                currency: ccy.clone(),
                quantity: -units,
            });
            leg1.push(Move {
                strategy: UNALLOCATED.to_string(),
                currency: ccy.clone(),
                quantity: units,
            });
            *projected.entry(ccy).or_default() += units;
        }
    }
    // Book leg 1 first so the poll baseline is exact.
    for m in &leg1 {
        write_cash(consolidator, &pool, &m.strategy, &m.currency, m.quantity).await?;
    }

    // ── Conversions the projected hub balance cannot cover in kind ──────
    let mut fx: Vec<(String, String, f64)> = Vec::new();
    for receiver in books
        .iter()
        .filter(|b| b.participating && b.fund.weight > EPS && b.delta() > EPS)
    {
        // Empty `cash_prefs` = accept anything: leg 2 pays this receiver in
        // kind from whatever the hub holds, so there is nothing to convert
        // and no preferred buy currency to convert into.
        if receiver.fund.cash_prefs.is_empty() {
            continue;
        }
        let mut need = receiver.delta();
        for ccy in &receiver.fund.cash_prefs {
            if need <= EPS {
                break;
            }
            let take = (projected.get(ccy).copied().unwrap_or(0.0).max(0.0)
                * rates.get(ccy).copied().unwrap_or(1.0))
            .min(need);
            *projected.entry(ccy.clone()).or_default() -=
                take / rates.get(ccy).copied().unwrap_or(1.0);
            need -= take;
        }
        if need <= EPS {
            continue;
        }
        // Sell the hub's largest surplus, buy the receiver's top preference.
        let source = projected
            .iter()
            .filter(|(ccy, qty)| **qty > EPS && !receiver.fund.cash_prefs.contains(ccy))
            .max_by(|a, b| {
                (a.1 * rates.get(a.0).copied().unwrap_or(1.0))
                    .total_cmp(&(b.1 * rates.get(b.0).copied().unwrap_or(1.0)))
            })
            .map(|(ccy, _)| ccy.clone());
        let Some(sell) = source else {
            tracing::error!(
                "funding: no positive balance to convert for '{}' (short {need:.2} base units)",
                receiver.name
            );
            pending += 1;
            continue;
        };
        let buy = receiver.fund.cash_prefs[0].clone();
        let buy_qty = need / rates.get(&buy).copied().unwrap_or(1.0);
        *projected.entry(sell.clone()).or_default() -=
            need / rates.get(&sell).copied().unwrap_or(1.0);
        fx.push((sell, buy, buy_qty));
    }

    // ── Execute conversions, waiting for the hub's bought leg ───────────
    for (sell, buy, buy_qty) in &fx {
        #[cfg(not(feature = "backtest"))]
        let before = hub_cash(&pool).await?.get(buy).copied().unwrap_or(0.0);

        let mut order = market_order(Action::Buy, *buy_qty);
        order.order_ref = UNALLOCATED.to_string();
        let order_ibkr = OrderIBKR::new(
            build_contract_from_stock(&format!("FX:{buy}/{sell}"), &String::new(), &String::new()),
            order,
            -1,
        );
        let normalised_buy_qty = order_ibkr.order().total_quantity;
        OrderEngine::place_fx_order(
            pool.clone(),
            &Arc::downgrade(client),
            order_ibkr,
            consolidator.as_ref(),
        )
        .await
        .map_err(|e| format!("funding: FX {sell} -> {buy} rejected: {e}"))?;


        // The replay fills the conversion on submit, so there is nothing to wait for.
        #[cfg(not(feature = "backtest"))]
        {
            let tolerance = (normalised_buy_qty * 0.005).max(1.0);
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while hub_cash(&pool).await?.get(buy).copied().unwrap_or(0.0) + tolerance
                < before + normalised_buy_qty
            {
                if std::time::Instant::now() >= deadline {
                    return Err(format!(
                        "funding: FX fill for CASH:{buy} did not arrive in 60s"
                    ));
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
    }

    // ── Leg 2: pay receivers from actual hub balances, accepted ccy only ──
    let mut hub_balances = hub_cash(&pool).await?;
    for receiver in books
        .iter()
        .filter(|b| b.participating && b.fund.weight > EPS && b.delta() > EPS)
    {
        let mut need = receiver.delta();
        let accepted = acceptable_currencies(&receiver.fund.cash_prefs, &hub_balances, &rates);
        for ccy in &accepted {
            if need <= EPS {
                break;
            }
            let available = hub_balances.get(ccy).copied().unwrap_or(0.0).max(0.0);
            let take = (available * rates.get(ccy).copied().unwrap_or(1.0)).min(need);
            if take <= EPS {
                continue;
            }
            let units = take / rates.get(ccy).copied().unwrap_or(1.0);
            write_cash(consolidator, &pool, &receiver.name, ccy, units).await?;
            write_cash(consolidator, &pool, UNALLOCATED, ccy, -units).await?;
            *hub_balances.entry(ccy.clone()).or_default() -= units;
            need -= take;
        }
        if need > EPS {
            tracing::error!(
                "funding: '{}' under-funded by {need:.2} base units (left in hub)",
                receiver.name
            );
            pending += 1;
        }
    }

    // ── Result ─────────────────────────────────────────────────────────
    let allocations: Vec<(String, f64)> = books
        .iter()
        .filter(|b| b.participating)
        .map(|b| (b.name.clone(), b.target))
        .collect();
    let unallocated = available - allocations.iter().map(|(_, t)| t).sum::<f64>();

    tracing::info!(
        "funding: F={fund_value:.2} A={available:.2} unallocated={unallocated:.2} \
         fx={} pending={pending}",
        fx.len()
    );
    for (name, target) in &allocations {
        tracing::info!("funding: {name} -> {target:.2}");
    }

    consolidator.invalidate_strategy_value_cache();

    Ok(FundingSummary {
        fund_value,
        allocations,
        unallocated,
    })
}

/// Currencies a book accepts as credit, most-preferred first.
///
/// An empty `cash_prefs` means "accept anything": use the hub's positive
/// balances, largest SGD value first, so funding finishes with as few
/// currencies as possible and at most one balance is left partially drained.
fn acceptable_currencies(
    cash_prefs: &[String],
    available: &BTreeMap<String, f64>,
    rates: &BTreeMap<String, f64>,
) -> Vec<String> {
    if !cash_prefs.is_empty() {
        return cash_prefs.to_vec();
    }
    let mut ranked: Vec<(String, f64)> = available
        .iter()
        .filter(|(_, qty)| **qty > EPS)
        .map(|(ccy, qty)| (ccy.clone(), qty * rates.get(ccy).copied().unwrap_or(1.0)))
        .collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    ranked.into_iter().map(|(ccy, _)| ccy).collect()
}

/// One additive CASH row write. `avg_price` is the currency's SGD rate, matching
/// what the syncer stores for cash rows.
async fn write_cash<B, S>(
    consolidator: &Arc<Consolidator<B, S>>,
    pool: &PgPool,
    strategy: &str,
    currency: &str,
    quantity: f64,
) -> Result<(), String>
where
    B: crate::broker::data_broker::SharedBroker,
    S: ContractScheduler + Send + Sync,
{
    if quantity.abs() <= EPS {
        return Ok(());
    }
    let avg_price = if currency == base_currency() {
        1.0
    } else {
        consolidator
            .get_current_price(
                build_contract_from_stock(
                    &format!("CASH:{currency}"),
                    &String::new(),
                    &base_currency().to_string(),
                ),
                false,
                &[],
            )
            .await?
    };
    let (strategy, stock) = (strategy.to_string(), format!("CASH:{currency}"));
    let mut db = crate::database::db::DbDirect::connect(pool);
    db.current_positions(&AssetType::Stock)
        .update_positions_additive(
            CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
                strategy,
                stock,
                primary_exchange: String::new(),
                currency: base_currency().to_string(),
            }),
            CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
                quantity: Some(quantity),
                avg_price: Some(avg_price),
                last_updated: None,
            }),
        )
        .await
        .map_err(|e| format!("funding: {e}"))
}

/// Delivers the hub's negative cash from its own positive balances.
///
/// A negative `__unallocated__` row is the hub's debit: strategies keep their
/// cash in their own rows and leg 1 only moves positive cash hub-ward. Non-SGD
/// debts are paid first, largest debt from the largest positive balance, one
/// market order at a time; the row is re-read after each fill so the next
/// quantity is settled cash, not a projection. A source is never drained below
/// zero, so this is leverage-neutral.
///
/// Every FX order costs a commission booked in SGD, which our cash rows do not
/// see during the run, so the estimates are accumulated and the SGD side is
/// cleared last with one top-up order sized to cover its own commission too.
/// No settlement guard: a same-day second run can convert an unsettled debit
/// twice.
///
/// Returns the hub's balances as the DB has them now, for the allocation to
/// plan against.
async fn flush_hub_debit<R, P>(
    pool: &PgPool,
    client: &Arc<R>,
    rates: &BTreeMap<String, f64>,
    price_supplier: &P,
) -> Result<BTreeMap<String, f64>, String>
where
    R: crate::execution::order_engine::LocalOrderBroker + ContractBroker,
    P: PriceSupplier,
{
    let base = base_currency();
    let usd_sgd = match rates.get("USD").copied() {
        Some(rate) if rate > 0.0 => rate,
        _ => {
            tracing::warn!("funding: no USD rate, commission estimates fall back to 1.0");
            1.0
        }
    };
    let mut hub = hub_cash(pool).await?;
    // IBKR books FX commissions in the account's base currency (SGD) and they
    // never reach our `CASH:` rows during the run, so they are accumulated
    // here and charged against the SGD side below.
    let mut fees_sgd = 0.0f64;

    'debts: loop {
        let Some(debt) = hub
            .iter()
            .filter(|(ccy, qty)| **qty < -EPS && ccy.as_str() != base)
            .min_by(|a, b| a.1.total_cmp(b.1))
            .map(|(ccy, _)| ccy.clone())
        else {
            break;
        };
        let owed = -hub[&debt];
        let Some(source) = hub
            .iter()
            .filter(|(ccy, qty)| **qty > EPS && **ccy != debt)
            .max_by(|a, b| {
                (a.1 * rates.get(a.0).copied().unwrap_or(1.0))
                    .total_cmp(&(b.1 * rates.get(b.0).copied().unwrap_or(1.0)))
            })
            .map(|(ccy, _)| ccy.clone())
        else {
            tracing::error!("funding: hub {debt} short {owed:.2}, no positive balance covers it");
            break;
        };
        let buy_qty = owed.min(
            hub[&source] * rates.get(&source).copied().unwrap_or(1.0)
                / rates.get(&debt).copied().unwrap_or(1.0),
        );
        if buy_qty <= EPS {
            break;
        }

        let mut order = market_order(Action::Buy, buy_qty);
        order.order_ref = UNALLOCATED.to_string();
        let order_ibkr = OrderIBKR::new(
            build_contract_from_stock(
                &format!("FX:{debt}/{source}"),
                &String::new(),
                &String::new(),
            ),
            order,
            -1,
        );
        let filled = order_ibkr.order().total_quantity;
        if filled <= EPS {
            tracing::warn!(
                "funding: skipping {debt} debt of {owed:.2}: order quantity floors to zero"
            );
            break 'debts;
        }
        OrderEngine::place_fx_order(
            pool.clone(),
            &Arc::downgrade(client),
            order_ibkr,
            price_supplier,
        )
        .await
        .map_err(|e| format!("funding: hub {source} -> {debt} rejected: {e}"))?;
        fees_sgd += fx_fee_sgd(filled * rates.get(&debt).copied().unwrap_or(1.0), usd_sgd);

        // Await the row, not a projection.
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            hub = hub_cash(pool).await?;
            if hub.get(&debt).copied().unwrap_or(0.0) + EPS >= -owed + filled {
                break;
            }
            if std::time::Instant::now() >= deadline {
                tracing::error!("funding: hub {debt} fill did not arrive in 60s");
                break 'debts;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    // ── SGD side: the commissions above land here, so clear it too ──────
    let hub_sgd = hub.get(base).copied().unwrap_or(0.0) - fees_sgd;
    if hub_sgd < -EPS {
        let owed = -hub_sgd;
        let Some(source) = hub
            .iter()
            .filter(|(ccy, qty)| **qty > EPS && ccy.as_str() != base)
            .max_by(|a, b| {
                (a.1 * rates.get(a.0).copied().unwrap_or(1.0))
                    .total_cmp(&(b.1 * rates.get(b.0).copied().unwrap_or(1.0)))
            })
            .map(|(ccy, _)| ccy.clone())
        else {
            tracing::error!("funding: hub {base} short {owed:.2}, no positive balance covers it");
            return Ok(hub);
        };
        let source_sgd = hub[&source] * rates.get(&source).copied().unwrap_or(1.0);
        // One order, sized to also cover its own commission (see
        // `sgd_topup_qty`), never more than the source can pay.
        let buy_qty = sgd_topup_qty(owed, usd_sgd).ceil().min(source_sgd.floor());
        if buy_qty <= EPS {
            tracing::error!("funding: hub {base} short {owed:.2}, but {source} cannot fund the top-up");
            return Ok(hub);
        }

        let before = hub.get(base).copied().unwrap_or(0.0);
        let mut order = market_order(Action::Buy, buy_qty);
        order.order_ref = UNALLOCATED.to_string();
        let order_ibkr = OrderIBKR::new(
            build_contract_from_stock(
                &format!("FX:{base}/{source}"),
                &String::new(),
                &String::new(),
            ),
            order,
            -1,
        );
        let filled = order_ibkr.order().total_quantity;
        if filled <= EPS {
            tracing::warn!("funding: {base} top-up of {buy_qty:.2} floors to zero");
            return Ok(hub);
        }
        OrderEngine::place_fx_order(
            pool.clone(),
            &Arc::downgrade(client),
            order_ibkr,
            price_supplier,
        )
        .await
        .map_err(|e| format!("funding: hub {source} -> {base} rejected: {e}"))?;

        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            hub = hub_cash(pool).await?;
            if hub.get(base).copied().unwrap_or(0.0) + EPS >= before + filled {
                break;
            }
            if std::time::Instant::now() >= deadline {
                tracing::error!("funding: hub {base} top-up did not arrive in 60s");
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    Ok(hub)
}

/// Every `CASH:*` balance the hub holds.
async fn hub_cash(pool: &PgPool) -> Result<BTreeMap<String, f64>, String> {
    let mut db = crate::database::db::DbDirect::connect(pool);
    let rows = db
        .current_positions(&AssetType::Stock)
        .get_pos_by_strat(UNALLOCATED)
        .await
        .map_err(|e| format!("funding: {e}"))?;
    let mut cash = BTreeMap::new();
    for row in &rows {
        let CurrentPositionsFullKeys::Stock(k) = row else {
            continue;
        };
        if let Some(ccy) = k.stock.strip_prefix("CASH:") {
            *cash.entry(ccy.to_string()).or_default() += k.quantity;
        }
    }
    Ok(cash)
}

#[cfg(test)]
mod tests {
    use super::*;

    const USD_SGD: f64 = 1.35;

    #[test]
    fn fee_is_the_usd_minimum_below_the_bps_threshold() {
        // 0.20 bp of SGD 1,000 is SGD 0.20, below the USD 2.00 floor.
        assert!((fx_fee_sgd(1_000.0, USD_SGD) - 2.70).abs() < 1e-9);
    }

    #[test]
    fn fee_is_the_bps_term_above_the_threshold() {
        let notional = 1_000_000.0;
        assert!((fx_fee_sgd(notional, USD_SGD) - notional * 0.00002).abs() < 1e-6);
    }

    #[test]
    fn topup_clears_the_deficit_after_its_own_commission() {
        let deficit = 431.20;
        let qty = sgd_topup_qty(deficit, USD_SGD);
        assert!((qty - (deficit + 2.70)).abs() < 1e-9);
        assert!(qty - fx_fee_sgd(qty, USD_SGD) >= deficit);
    }

    #[test]
    fn topup_follows_the_bps_term_for_a_large_deficit() {
        let deficit = 500_000.0;
        let qty = sgd_topup_qty(deficit, USD_SGD);
        assert!(qty > deficit);
        assert!((qty - fx_fee_sgd(qty, USD_SGD) - deficit).abs() < 1e-6);
    }

    #[test]
    fn topup_branches_meet_at_the_switch() {
        let min_sgd = forex_commission(0.0) * USD_SGD;
        let bps = 0.20 / 10_000.0;
        let switch = min_sgd * (1.0 - bps) / bps;
        let qty = sgd_topup_qty(switch, USD_SGD);
        assert!((qty - (switch + min_sgd)).abs() < 1e-6);
        assert!((qty - switch / (1.0 - bps)).abs() < 1e-6);
    }
}
