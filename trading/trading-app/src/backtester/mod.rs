//! Backtester — replays historical bars through the production strategy code
//! with a simulated broker.
//!
//! # Module map (reading order)
//!
//! 1. [`config`](crate::backtester::config) — what a pass is configured with: window, capital, bar
//!    interval, slippage, commission, fill lag, `Storage`, strategies.
//! 2. [`client`](crate::backtester::client) — the broker itself: [`BacktestClient`](crate::backtester::client::client::BacktestClient)
//!    (dataset + clock + order book + settlement), [`dataset`](crate::backtester::client::dataset)
//!    (the bar grid and its cursor) and [`accounts`](crate::backtester::client::accounts)
//!    (the per-strategy row stores).
//! 3. [`broker`](crate::backtester::broker) — the trait implementations: `PriceSource`, `ContractBroker`,
//!    `OrderRouter`, `DataBroker` and `Backtester` for `Arc<BacktestClient>`,
//!    one file each.
//! 4. [`session`](crate::backtester::session) — the thread-local replay session installed by `run`, and the
//!    `current()` lookup the CRUD layer's `in_mem!` guard uses.
//! 5. [`helpers`](crate::backtester::helpers) — fill models, synthetic executions, results/statistics,
//!    valuation and the session calendar.
//! 6. this module — `run`, the single loop that wires the above in order.
//!
//! # Architecture
//!
//! The backtester is **the third implementation of the client traits**, not a
//! parallel engine. A pass owns a
//! [`BacktestClient`](crate::backtester::client::client::BacktestClient) (bars,
//! clock, accounts, orders, settlement), a
//! [`Consolidator`](crate::market_data::consolidator::Consolidator) bound to it,
//! and an [`OrderEngine`](crate::execution::order_engine::OrderEngine). The
//! strategy talks to the consolidator, the engine places orders through the
//! client's [`OrderRouter`](crate::broker::order_router::OrderRouter), and every
//! settlement goes through
//! [`apply_execution`](crate::execution::settlement::apply_execution) — so the
//! memory lane is served by the thread-local session's accounts and the
//! Postgres lane writes the same rows through SQL. The loop is identical in
//! both; only the session guard, the prologue/epilogue and the equity source
//! differ.
//!
//! The client is deliberately `!Send` and `!Sync`: the replay is one OS thread,
//! and the session asserts that. The live-only bounds live in the
//! `SharedBroker` / `LocalOrderBroker` markers, so this module never has to
//! pretend to be thread-safe.
//!
//! # Determinism
//!
//! Active strategies are visited in name-sorted order. Warm-up is positioned at
//! the configured window start, so the warm feed is exactly the bars before the
//! first replayed slot.

pub mod broker;
pub mod client;
pub mod config;
pub mod helpers;
pub mod session;

use std::str::FromStr;
use std::sync::{Arc, Weak};

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::backtester::broker::backtester::Backtester;
use crate::backtester::client::BacktestClient;
use crate::backtester::client::dataset::HistoricalData;
use crate::backtester::config::{BacktestConfig, BacktestPeriod, Storage};
use crate::backtester::helpers::results::{BacktestResults, EquitySnapshot};
use crate::contract::{base_currency, build_contract_from_stock, default_fx_rate};
use crate::database::crud::CRUDTrait;
use crate::database::db::DbDirect;
use crate::database::models::{AssetType, OptionType};
use crate::database::models_crud::current_positions::current_positions::CurrentPositionsFullKeys;
use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
use crate::database::tables::DbTables;
use crate::execution::fx_backed_up_order::OrderStore;
use crate::execution::order_engine::OrderEngine;
use crate::helpers::allocator::fund_strategies;
use crate::helpers::sentinel::Sentinel;
use crate::market_data::consolidator::Consolidator;
use crate::market_data::feed::MarketDataHandler;
use crate::strategy::strategy::{StrategyDetails, StrategyEnum, StrategyExecutor, StrategyFund};
use ibapi::contracts::{Contract, ExpirationDate};

/// Consolidator bound to the replay client.
pub type RunConsolidator = Consolidator<Arc<BacktestClient>>;

/// One pass's output.
pub struct RunOutput {
    /// Per-strategy results, name-sorted.
    pub results: Vec<(String, BacktestResults)>,
    /// Sum of the accounts, plus the residual left un-traded.
    pub rollup: Vec<EquitySnapshot>,
    /// Starting cash not split across strategies.
    pub residual: f64,
}

/// Replays `config`'s active strategies over the bars.
///
/// `bars` is the preloaded slot matrix; `None` loads it from Postgres with the
/// warm-up prefix already at the front. Synchronous on purpose: the few async
/// bridges (bar loading, warming, session prep, results) go through `handle`,
/// so call it from a thread that is not currently inside the runtime.
///
/// # Errors
/// Returns an error for an unknown strategy, a bar-load failure, a funding
/// failure, a replay failure, or a result failure.
pub fn run(
    pool: PgPool,
    config: &BacktestConfig,
    bars: Option<Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>>,
    handle: &tokio::runtime::Handle,
) -> Result<RunOutput, String> {
    let mut keys: Vec<String> = config
        .strategies
        .iter()
        .filter(|(_, spec)| spec.active)
        .map(|(name, _)| name.clone())
        .collect();
    keys.sort();
    if keys.is_empty() {
        return Err("backtest: no active strategies".into());
    }
    let mut strategies: Vec<StrategyEnum> = keys
        .iter()
        .map(|key| {
            StrategyEnum::from_spec(key, &config.strategies[key], pool.clone(), handle.clone())
                .ok_or_else(|| format!("Unknown strategy '{key}'"))
        })
        .collect::<Result<_, String>>()?;
    let names: Vec<String> = strategies.iter().map(StrategyExecutor::get_name).collect();
    let warmup = strategies
        .iter()
        .map(|strategy| strategy.warmup_bars_required())
        .max()
        .unwrap_or(0);
    let dataset = match bars {
        Some(grid) => {
            let grid = match &config.period {
                BacktestPeriod::TimeRange { end, .. } => {
                    let end = *end;
                    Arc::new(
                        grid.iter()
                            .filter(|row| {
                                row.iter()
                                    .flatten()
                                    .next()
                                    .map(|bar| bar.get_time() <= end)
                                    .unwrap_or(false)
                            })
                            .cloned()
                            .collect(),
                    )
                }
                BacktestPeriod::NumBars(_) => grid,
            };
            HistoricalData::from_bars(grid)
        }
        None => handle.block_on(HistoricalData::load(&pool, config, warmup))?,
    };
    let start = match &config.period {
        BacktestPeriod::TimeRange { start, .. } => *start,
        BacktestPeriod::NumBars(_) => dataset
            .first_time()
            .ok_or("backtest: the dataset has no bars")?,
    };
    dataset.publish(start);
    crate::schedule::session_calendar::install_from_slots(dataset.grid().as_ref());
    let count = strategies.len() as f64;
    let capital = config.starting_capital_sgd;
    let share = capital / count;
    let residual = capital - share * count;
    let store = Arc::new(OrderStore::open_at(&format!(
        "{}.orders.redb",
        config.output_path
    ))?);
    let client = Arc::new(BacktestClient::new(
        pool.clone(),
        handle.clone(),
        config.clone(),
        dataset,
        Some(store.clone()),
    ));
    let memory = config.storage() == Storage::Memory;

    // ── Prologue: accounts, Postgres rows, funding ──────────────────────────
    let _guard = session::begin_run(&client, &pool, handle, &names, capital, start, memory)?;
    let consolidator: Arc<RunConsolidator> = Arc::new(Consolidator::new_for_backtest(
        handle.clone(),
        pool.clone(),
        client.clone(),
        MarketDataHandler::new(pool.clone()),
    ));
    let details: Vec<StrategyDetails> = strategies
        .iter()
        .map(StrategyExecutor::get_strategy_details)
        .collect();
    for detail in &details {
        client.register(detail.clone());
    }
    let funds: Vec<(String, StrategyFund)> = strategies
        .iter_mut()
        .map(|strategy| (strategy.get_name(), strategy.fund_strategy()))
        .collect();
    handle
        .block_on(fund_strategies(
            &client,
            &consolidator,
            &funds,
            pool.clone(),
        ))
        .map_err(|e| format!("funding: {e}"))?;
    let _ = client.drain_fills();

    // ── Warm-up ─────────────────────────────────────────────────────────────
    client.begin_warm_up();
    let mut boundary = start;
    for strategy in strategies.iter_mut() {
        boundary =
            boundary.max(handle.block_on(strategy.warm_up_data(&consolidator, &pool, start))?);
    }
    client.end_warm_up();
    client.dataset().seek_from(boundary);

    // ── Slot loop ───────────────────────────────────────────────────────────
    let weak_client: Weak<BacktestClient> = Arc::downgrade(&client);
    let weak_consolidator: Weak<RunConsolidator> = Arc::downgrade(&consolidator);
    let mut curves: Vec<Vec<EquitySnapshot>> = strategies.iter().map(|_| Vec::new()).collect();

    let option_contract = |stock: &String,
                           primary_exchange: &String,
                           currency: &String,
                           expiry: &str,
                           strike: f64,
                           multiplier: f64,
                           option_type: OptionType|
     -> Contract {
        let mut contract = Contract::option(
            stock,
            ExpirationDate::from_str(expiry).expect("Failed to convert expiry to ExpirationDate"),
            strike,
            match option_type {
                OptionType::Put => ibapi::contracts::OptionRight::Put,
                OptionType::Call => ibapi::contracts::OptionRight::Call,
            },
        );
        contract.primary_exchange = primary_exchange.as_str().into();
        contract.currency = currency.as_str().into();
        contract.multiplier = Some(multiplier);
        contract
    };

    let base = base_currency();
    let fx_rate = |currency: &str| -> f64 {
        if currency == base {
            return 1.0;
        }
        let pair = Contract {
            symbol: currency.into(),
            exchange: "IDEALPRO".into(),
            primary_exchange: "".into(),
            currency: base.into(),
            security_type: Some(ibapi::contracts::SecurityType::ForexPair),
            ..Default::default()
        };
        client
            .price(&pair)
            .unwrap_or_else(|_| default_fx_rate(currency).unwrap_or(1.0))
    };

    let snapshot = |name: &str, at: DateTime<Utc>| -> EquitySnapshot {
        let mut cash = 0.0;
        let mut positions_value = 0.0;
        handle.block_on(async {
            let mut db = DbDirect::connect(&pool);
            for asset in [AssetType::Stock, AssetType::Option] {
                let Ok(rows) = db.current_positions(&asset).read_all().await else {
                    continue;
                };
                for row in rows {
                    let (contract, quantity, avg_price) = match row {
                        CurrentPositionsFullKeys::Stock(row) => {
                            if row.strategy != name {
                                continue;
                            }
                            if row.stock.starts_with("CASH:") {
                                let ccy = row.stock.trim_start_matches("CASH:");
                                cash += row.quantity * fx_rate(ccy);
                                continue;
                            }
                            (
                                build_contract_from_stock(
                                    &row.stock,
                                    &row.primary_exchange,
                                    &row.currency,
                                ),
                                row.quantity,
                                row.avg_price,
                            )
                        }
                        CurrentPositionsFullKeys::Options(row) => {
                            if row.strategy != name {
                                continue;
                            }
                            (
                                option_contract(
                                    &row.stock,
                                    &row.primary_exchange,
                                    &row.currency,
                                    &row.expiry,
                                    row.strike,
                                    row.multiplier,
                                    row.option_type,
                                ),
                                row.quantity,
                                row.avg_price,
                            )
                        }
                    };
                    positions_value += quantity
                        * client.price(&contract).unwrap_or(avg_price)
                        * fx_rate(contract.currency.as_str());
                }
            }
        });
        EquitySnapshot {
            time: at,
            cash,
            positions_value,
            equity: cash + positions_value,
        }
    };

    while let Some(slot) = client.get_next_bars() {
        for fill in handle.block_on(client.drain_fills()) {
            let Some(index) = details
                .iter()
                .position(|detail| detail.name == fill.strategy)
            else {
                continue;
            };
            if !details[index].hooks_execution {
                continue;
            }
            if let Err(e) = strategies[index].on_fill(fill.execution) {
                tracing::error!("on_fill for {} failed: {e}", fill.strategy);
            }
        }

        for (contract, bar) in config.subscribed_contracts.iter().zip(slot.iter()) {
            let Some(bar) = bar.as_ref() else {
                continue;
            };
            for (strategy, detail) in strategies.iter_mut().zip(details.iter()) {
                let outcome = strategy.on_bar_update(contract, bar, &consolidator, &pool)?;
                handle.block_on(OrderEngine::handle_bar_update_outcome(
                    pool.clone(),
                    &weak_client,
                    &weak_consolidator,
                    outcome,
                    detail,
                    &store,
                ));
            }
        }

        for (strategy, detail) in strategies.iter_mut().zip(details.iter()) {
            let outcome = strategy.on_bar_update(
                &Contract::sentinel(),
                &HistoricalDataFullKeys::sentinel(),
                &consolidator,
                &pool,
            )?;
            handle.block_on(OrderEngine::handle_bar_update_outcome(
                pool.clone(),
                &weak_client,
                &weak_consolidator,
                outcome,
                detail,
                &store,
            ));
        }

        for fill in handle.block_on(client.drain_fills()) {
            let Some(index) = details
                .iter()
                .position(|detail| detail.name == fill.strategy)
            else {
                continue;
            };
            if !details[index].hooks_execution {
                continue;
            }
            if let Err(e) = strategies[index].on_fill(fill.execution) {
                tracing::error!("on_fill for {} failed: {e}", fill.strategy);
            }
        }

        let at = client.now().unwrap_or(start);
        for (index, name) in names.iter().enumerate() {
            curves[index].push(snapshot(name, at));
        }
    }

    // ── Epilogue: results, rollup, table clean-up ───────────────────────────
    let mut results = Vec::with_capacity(names.len());
    for (index, name) in names.iter().enumerate() {
        let result = handle.block_on(BacktestResults::compute(
            &pool,
            &curves[index],
            share,
            config.stock_bar_interval,
            name,
        ))?;
        results.push((name.clone(), result));
    }
    let mut rollup: Vec<EquitySnapshot> = Vec::new();
    let slots = curves.first().map(|curve| curve.len()).unwrap_or(0);
    for index in 0..slots {
        let mut cash = residual;
        let mut positions_value = 0.0;
        let mut time = None;
        for curve in &curves {
            if let Some(point) = curve.get(index) {
                cash += point.cash;
                positions_value += point.positions_value;
                time = Some(point.time);
            }
        }
        if let Some(time) = time {
            rollup.push(EquitySnapshot {
                time,
                cash,
                positions_value,
                equity: cash + positions_value,
            });
        }
    }
    session::end_run(&pool, handle, memory)?;
    Ok(RunOutput {
        results,
        rollup,
        residual,
    })
}
