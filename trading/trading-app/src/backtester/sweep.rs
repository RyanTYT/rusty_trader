//! `run_one_backtest` — run a single in-memory backtest for a given param
//! set. Shared with the optimizer crate (the research/optimization layer
//! builds a param grid + runs each via this + scores the results).
//!
//! The backtester binary itself no longer runs param sweeps — it runs one
//! backtest per active strategy in `backtest.json` (see `run_backtest` in
//! the parent module). Sweeps / grids / TPE are the optimizer's job.

use std::collections::HashMap;
use std::sync::Arc;

use serde::Serialize;

use crate::backtester::methods::in_memory::replay::InMemoryReplay;
use crate::backtester::output::results::BacktestResults;
use crate::backtester::setup::config::BacktestConfig;
use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
use crate::contract::get_local_symbol;
use crate::strategy::ContractEntry;

/// One sweep result: the params that produced it + the computed metrics.
#[derive(Debug, Serialize)]
pub struct SweepResult {
    /// The parameter set that produced `results`.
    pub params: HashMap<String, f64>,
    /// Metrics for that parameter set.
    pub results: BacktestResults,
}

/// Run a single in-memory backtest (one sweep entry). Constructs the
/// per-backtest pieces (strategy with params, clock, prices, consolidator),
/// runs `InMemoryReplay::run_with_bars`, + computes the results in-memory.
/// No `BacktestContext` (avoids `OrderStore::open()` file contention across
/// parallel backtests — the order_store is unused in-memory).
///
/// `pub` so the `optimizer` crate (the research/optimization layer) can call
/// it directly — the optimizer builds a param grid, runs each via this, +
/// scores the results.
///
/// Bars should be in a 2D shape of e.g.
///
/// Subscribed to AAPL, QQQ
///
/// [[AAPL_0, QQQ_0], [AAPL_1, QQQ_1], ...]
///
/// for cache friendliness
///
/// # Arguments
///
/// - `name` — strategy name, resolved by `construct_strategy`;
/// - `pool` — DB pool for the strategy's own reads and the light context;
/// - `config` — backtest configuration (period, interval, capital,
///   subscribed contracts);
/// - `params` — the parameter set for this sweep entry, applied through the
///   strategy's `with_backtest_params` path;
/// - `bars` — pre-loaded bars in the 2D layout above;
/// - `handle` — runtime handle used by DB reads inside the strategy.
///
/// # Errors
///
/// `Unknown strategy '{name}'`, or any error from the replay's warm-up/run.
///
/// # Panics
///
/// A poisoned `InMemoryState` lock while computing results.
pub fn run_one_backtest(
    name: &str,
    pool: &sqlx::PgPool,
    config: &BacktestConfig,
    params: &HashMap<String, f64>,
    bars: Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>,
    handle: &tokio::runtime::Handle,
) -> Result<SweepResult, String> {
    // Build a minimal StrategySpec from the param map — no per-strategy
    // contracts / benchmark → relative uses its hardcoded defaults (the
    // optimizer doesn't override the instrument set). The params ARE applied
    // via construct_strategy (which now calls with_backtest_params for
    // relative too — fixing the latent relative-params-drop bug).
    let spec = crate::strategy::StrategySpec {
        active: true,
        params: params.clone(),
        contracts: config
            .subscribed_contracts
            .iter()
            .map(|contract| ContractEntry {
                stock: get_local_symbol(contract),
                primary_exchange: contract.primary_exchange.to_string(),
                currency: contract.currency.to_string(),
            })
            .collect(),
        benchmark: None,
    };
    let strategy = crate::strategy::construct_strategy(name, &spec, pool.clone(), handle.clone())
        .ok_or_else(|| format!("Unknown strategy '{name}'"))?;
    // Build the light execution surface (clock/prices/consolidator) — shared
    // with BacktestContext::build, avoids the OrderStore::open() file contention.
    let light = crate::backtester::setup::context::build_light_context(pool, config, handle.clone());
    // Set the bar cache, warm up, trim to post-warm-up, run_with_bars, clear
    // — all in one helper (shared with the single route).
    let (equity, state) =
        InMemoryReplay.run_with_warm_up(strategy, bars, config, handle, &light)?;
    let results = BacktestResults::compute_in_memory(
        &equity,
        &state,
        config.starting_capital_sgd,
        config.stock_bar_interval,
    );
    Ok(SweepResult {
        params: params.clone(),
        results,
    })
}
