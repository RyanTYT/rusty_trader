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
//! Leg 0 delivers the hub's own negative cash before anything else: strategies
//! keep their balances in their own rows and leg 1 only ever moves *positive*
//! cash into the hub, so a negative `__unallocated__` row is the hub's debit,
//! not a strategy's. It is bought back out of the hub's positive balances and
//! routed through the same `order_ref = UNALLOCATED` FX path.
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

use crate::{
    contract::build_contract_from_stock,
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

/// Smallest SGD debt worth delivering. Anything below this is spread dust:
/// converting it would cost more in spread than the debit itself.
const FLATTEN_EPS_SGD: f64 = 0.01;

/// What delivering the hub's negatives would cost and produce.
struct FlattenPlan {
    /// Hub cash after the deliveries are applied.
    projected: BTreeMap<String, f64>,
    /// `(sell, buy, buy units)` conversions to route through the FX path.
    conversions: Vec<(String, String, f64)>,
    /// `(currency, SGD bought back)` for the summary.
    delivered: Vec<(String, f64)>,
    /// Debts with no positive balance left to pay for them.
    unresolved: usize,
}

impl FlattenPlan {
    /// The replay lane never carries a broker debit, so it never flattens.
    fn none(cash: &BTreeMap<String, f64>) -> Self {
        Self {
            projected: cash.clone(),
            conversions: Vec::new(),
            delivered: Vec::new(),
            unresolved: 0,
        }
    }
}

/// Plans the buy-back of every negative hub balance from the hub's positives.
///
/// Largest debt first, paid from the largest positive balance each time, so a
/// hub holding `{USD +218k, GBP -317, HKD -588}` ends flat in GBP/HKD and
/// ~905 SGD lighter in USD. A source is never pushed below zero: the delivery
/// is paid out of cash the hub already holds, which is what keeps it
/// leverage-neutral. Unpayable debts are left negative and counted.
fn plan_flatten(cash: &BTreeMap<String, f64>, rates: &BTreeMap<String, f64>) -> FlattenPlan {
    let mut projected = cash.clone();
    let mut conversions = Vec::new();
    let mut delivered = Vec::new();
    let mut unresolved = 0usize;

    let mut debts: Vec<(String, f64)> = cash
        .iter()
        .filter(|(_, qty)| **qty < -EPS)
        .filter_map(|(ccy, qty)| {
            let rate = *rates.get(ccy)?;
            Some((ccy.clone(), -qty * rate))
        })
        .filter(|(_, need)| *need > FLATTEN_EPS_SGD)
        .collect();
    debts.sort_by(|a, b| b.1.total_cmp(&a.1));

    for (debt, mut need) in debts {
        let buy_rate = rates[&debt];
        while need > FLATTEN_EPS_SGD {
            let source = projected
                .iter()
                .filter(|(ccy, qty)| **qty > EPS && **ccy != debt)
                .map(|(ccy, qty)| {
                    (
                        ccy.clone(),
                        qty * rates.get(ccy).copied().unwrap_or(1.0),
                    )
                })
                .filter(|(_, value)| *value > FLATTEN_EPS_SGD)
                .max_by(|a, b| a.1.total_cmp(&b.1));
            let Some((sell, available_sgd)) = source else {
                break;
            };
            let take = need.min(available_sgd);
            let sell_rate = rates.get(&sell).copied().unwrap_or(1.0);
            let sell_units = take / sell_rate;
            let buy_units = take / buy_rate;
            *projected.entry(sell.clone()).or_default() -= sell_units;
            *projected.entry(debt.clone()).or_default() += buy_units;
            tracing::warn!(
                debt = %debt,
                sell = %sell,
                sgd = take,
                "funding: hub {debt} was negative, converting {sell} to deliver it"
            );
            conversions.push((sell, debt.clone(), buy_units));
            delivered.push((debt.clone(), take));
            need -= take;
        }
        if need > FLATTEN_EPS_SGD {
            tracing::error!(
                "funding: hub {debt} short {need:.2} SGD with no positive cash to cover it; \
                 left negative"
            );
            unresolved += 1;
        }
    }

    FlattenPlan {
        projected,
        conversions,
        delivered,
        unresolved,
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
    /// Hub debits delivered in this pass: `(currency, SGD bought back)`.
    pub flattened: Vec<(String, f64)>,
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
/// 5. Leg 1: payers drain into the hub, cheapest currency first; a payer whose
///    cash is all in positions is pushed negative in its last preferred
///    currency (real leverage, cleared on the next sale).
/// 6. Convert where the projected hub balance cannot cover a receiver in kind:
///    sell the hub's largest surplus, buy the receiver's top preference, place
///    a checked funding order and wait up to 60 s for the bought leg to land.
/// 7. Leg 2: pay receivers from actual hub balances, crediting only currencies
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
    R: crate::execution::order_engine::LocalOrderBroker,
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
            flattened: Vec::new(),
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

    // ── FX rates to SGD ────────────────────────────────────────────────
    let mut rates: BTreeMap<String, f64> = BTreeMap::new();
    let mut currencies: Vec<String> = books
        .iter()
        .flat_map(|b| b.cash.keys().chain(b.fund.cash_prefs.iter()).cloned())
        .collect();
    currencies.sort();
    currencies.dedup();
    for ccy in currencies {
        let rate = if ccy == "SGD" {
            1.0
        } else {
            consolidator
                .get_current_price(
                    build_contract_from_stock(
                        &format!("CASH:{ccy}"),
                        &String::new(),
                        &"SGD".to_string(),
                    ),
                    false,
                    &[],
                )
                .await?
        };
        rates.insert(ccy, rate);
    }

    // ── Leg 0: deliver the hub's negative cash ─────────────────────────
    // A negative `__unallocated__` row is the hub's own debit: strategies hold
    // their balances in their own rows and leg 1 only ever moves positive cash
    // into the hub. Deliver it from the hub's positives before anything below
    // plans against that cash. `projected` carries the correction so the
    // receiver conversions cannot sell what leg 0 already spent.
    let plan = if cfg!(feature = "backtest") {
        FlattenPlan::none(&books[hub].cash)
    } else {
        plan_flatten(&books[hub].cash, &rates)
    };
    let mut projected = plan.projected;
    let flatten = plan.conversions;
    let flattened = plan.delivered;
    let mut pending = plan.unresolved;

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
                .unwrap_or_else(|| "SGD".to_string());
            let units = need / rates.get(&ccy).copied().unwrap_or(1.0);
            tracing::error!(
                "funding: '{}' is cash-short, pushing {ccy} negative by {need:.2} SGD",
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
    // The hub deliveries go first: they are debts, not allocations.
    let mut fx: Vec<(String, String, f64)> = flatten;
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
                "funding: no positive balance to convert for '{}' (short {need:.2} SGD)",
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
        OrderEngine::place_order_checked(pool.clone(), &Arc::downgrade(client), order_ibkr)
            .await
            .map_err(|e| format!("funding: FX {sell} -> {buy} rejected: {e}"))?;

        if buy_qty * rates.get(buy).copied().unwrap_or(1.0) < 25_000.0 {
            tracing::warn!("funding: {sell} -> {buy} below IDEALPRO minimum, routed odd-lot");
        }

        // The replay fills the conversion on submit, so there is nothing to wait for.
        #[cfg(not(feature = "backtest"))]
        {
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while hub_cash(&pool).await?.get(buy).copied().unwrap_or(0.0) + EPS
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
                "funding: '{}' under-funded by {need:.2} SGD (left in hub)",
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
         fx={} flattened={} pending={pending}",
        fx.len(),
        flattened.len()
    );
    for (name, target) in &allocations {
        tracing::info!("funding: {name} -> {target:.2}");
    }

    Ok(FundingSummary {
        fund_value,
        allocations,
        unallocated,
        flattened,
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
    let avg_price = if currency == "SGD" {
        1.0
    } else {
        consolidator
            .get_current_price(
                build_contract_from_stock(
                    &format!("CASH:{currency}"),
                    &String::new(),
                    &"SGD".to_string(),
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
                currency: "SGD".to_string(),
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
mod flatten_tests {
    use super::*;

    fn cash(pairs: &[(&str, f64)]) -> BTreeMap<String, f64> {
        pairs.iter().map(|(c, q)| ((*c).to_string(), *q)).collect()
    }

    fn rates() -> BTreeMap<String, f64> {
        cash(&[("SGD", 1.0), ("USD", 1.3), ("GBP", 1.7)])
    }

    #[test]
    fn delivers_a_hub_debit_from_the_largest_positive() {
        let plan = plan_flatten(&cash(&[("USD", 1000.0), ("GBP", -100.0)]), &rates());
        assert_eq!(plan.conversions.len(), 1);
        let (sell, buy, buy_units) = &plan.conversions[0];
        assert_eq!((sell.as_str(), buy.as_str()), ("USD", "GBP"));
        assert!((buy_units - 100.0).abs() < 1e-9);
        assert!(plan.projected["GBP"].abs() < 1e-9);
        assert!((plan.projected["USD"] - (1000.0 - 170.0 / 1.3)).abs() < 1e-9);
        assert_eq!(plan.unresolved, 0);
        assert_eq!(plan.delivered, vec![("GBP".to_string(), 170.0)]);
    }

    #[test]
    fn leaves_dust_alone() {
        let plan = plan_flatten(&cash(&[("USD", 1000.0), ("GBP", -0.004)]), &rates());
        assert!(plan.conversions.is_empty());
        assert_eq!(plan.unresolved, 0);
        assert_eq!(plan.projected, cash(&[("USD", 1000.0), ("GBP", -0.004)]));
    }

    #[test]
    fn caps_the_delivery_at_the_available_cash() {
        let plan = plan_flatten(&cash(&[("USD", 50.0), ("GBP", -100.0)]), &rates());
        assert_eq!(plan.conversions.len(), 1);
        // 50 USD = 65 SGD, so only 65/1.7 GBP can be bought back.
        assert!((plan.projected["GBP"] + (100.0 - 65.0 / 1.7)).abs() < 1e-9);
        assert!(plan.projected["USD"].abs() < 1e-9);
        assert_eq!(plan.unresolved, 1);
    }

    #[test]
    fn clean_hub_plans_nothing() {
        let input = cash(&[("USD", 1000.0), ("SGD", 25.0)]);
        let plan = plan_flatten(&input, &rates());
        assert!(plan.conversions.is_empty());
        assert!(plan.delivered.is_empty());
        assert_eq!(plan.unresolved, 0);
        assert_eq!(plan.projected, input);
    }
}
