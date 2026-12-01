// //! Backtester — replays historical bars through the production strategy and
// //! reconciliation code with a simulated broker and a point-in-time price
// //! oracle. Feature-gated on `backtest`.
// //!
// //! # Architecture
// //! Two execution lanes share one strategy contract:
// //! - **InMemory** — `BacktestClient::run_with_warm_up` drives the sleeves
// //!   against an in-memory account and bar cache; nothing is written to the
// //!   trading tables.
// //! - **Db** — `HistoricalReplay` runs the real handlers, writing real
// //!   transactions/positions/open orders and reconciling against them.
// //!
// //! Entry points:
// //! - [`run_backtest`] — one backtest per active strategy in
// //!   `config.strategies`, each writing `backtest_results_{name}.json`.
// //! - [`run_multi_route`] — one shared market pass with per-strategy
// //!   accounts seeded by an equal split of the fund capital; Db mode delegates
// //!   to an internal Db-lane runner and the rollup goes to
// //!   `backtest_results_blended5_multi_db.json`.
// //!
// //! Setup types: [`BacktestConfig`] (period, capital, fees, mode, strategy
// //! specs), [`LightContext`] (clock/prices/consolidator) and
// //! [`BacktestContext`] (the full Db surface plus broker/order engine/order
// //! store). [`BacktestMethod`] is the Db replay trait.
// //!
// //! # Determinism and parity
// //! Active strategies are always visited in name-sorted order, so output
// //! ordering and account seeding are stable. Warm-up is positioned at the
// //! configured window start, not at the `warmup_bars_required` hint, because
// //! the inclusive `read_last_n` warm feed would otherwise swallow replay bars.
// //! The two lanes are **not** pin-comparable: the Db broker materializes fills
// //! at the current bar's close.
// //!
// //! # Data
// //! For [`BacktestPeriod::TimeRange`] the runner checks the loaded bars once
// //! per run. If every contract has data it refreshes the continuous
// //! aggregate; if any contract is empty it enters offline mode and never tries
// //! IBKR/Alpaca — bars must already be in `market_data.historical_data`.
// //!
// //! # Layout
// //! - `config.rs` — [`BacktestConfig`], the storage lane and the period.
// //! - `session.rs` — the thread-local [`ReplaySession`](session::ReplaySession).
// //! - `broker/` — the port implementations and the [`Backtester`](broker::Backtester) loop trait.
// //! - `client/` — the replay client: dataset, accounts, clock, orders, settlement.
// //! - `helpers/` — fill models, synthetic executions, brackets, results, chart.
// //! - `run` — the runner, shared with the optimizer crate.
// //!
// //! Build & run: `cargo run --bin backtest --features backtest`.
//
pub mod broker;
pub mod client;
pub mod helpers;
pub mod session;
pub mod config;
//
// pub use client::{BacktestClient, BacktestConsolidator};
// pub use helpers::fill_model::CommissionModel;
// pub use client::replay::{InMemoryMultiContext, InMemoryReplay, InMemoryRunContext, MultiRunOutput};
// pub use helpers::results::{BacktestResults, EquityCurve};
// pub use client::clock::BacktestClock;
// pub use config::{BacktestConfig, BacktestMode, BacktestPeriod};
// pub use client::replay::{LightContext, build_light_context};
//
// use std::collections::HashMap;
// use std::sync::Arc;
//
// use sqlx::PgPool;
//
// use crate::database::crud::CRUDTrait;
// use crate::database::db::DbDirect;
// use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
// use crate::database::tables::DbTables;
//
// use crate::backtester::client::dataset::HistoricalData;
// use crate::backtester::client::replay::build_light_context_with_store;
// use crate::strategy::strategy::StrategyExecutor;
//
// /// Entry point for the single-strategy lane. Runs each active strategy in
// /// `config.strategies` as its own backtest with the params defined in
// /// `backtest.json`; the union of contracts plus benchmarks is loaded once.
// ///
// /// Inactive strategies are logged and skipped. Each active strategy writes
// /// `backtest_results_{name}.json` in the current directory.
// ///
// /// # Errors
// /// Returns an error for an unknown strategy name, a market-data load failure,
// /// a replay task join failure, or a result serialization/write failure. All
// /// strategy-level details are propagated as strings.
// pub async fn run_backtest(pool: PgPool, config: BacktestConfig) -> Result<(), String> {
//     let handle = tokio::runtime::Handle::current();
//     run_single_route(pool, config, handle).await
// }
//
// /// Single-strategy lane: one strategy at a time, each in its own replay.
// ///
// /// InMemory mode builds the light context and calls
// /// `run_with_warm_up` on a blocking thread (no `OrderStore::open()`); Db mode
// /// builds the full [`BacktestContext`] and calls `HistoricalReplay`. Both run
// /// off the async runtime because the strategy functions are synchronous and
// /// the replay uses `handle.block_on`.
// ///
// /// Results are computed per lane (`compute_in_memory` vs `compute`) and
// /// written to `backtest_results_{name}.json`.
// async fn run_single_route(
//     pool: PgPool,
//     config: BacktestConfig,
//     handle: tokio::runtime::Handle,
// ) -> Result<(), String> {
//     if config.mode == BacktestMode::Db {
//         return run_multi_route_db(pool, config).await;
//     }
//     let starting_capital = config.starting_capital_sgd;
//     let mode = config.mode;
//
//     // Iterate strategies in a stable order (sorted by name) for deterministic
//     // output ordering. Inactive strategies are logged + skipped.
//     let mut entries: Vec<(&String, &crate::strategy::StrategySpec)> =
//         config.strategies.iter().collect();
//     entries.sort_by(|a, b| a.0.cmp(b.0));
//
//     for (name, spec) in entries {
//         if !spec.active {
//             tracing::info!("Strategy '{name}' inactive (active=false) — skipping");
//             continue;
//         }
//         let name_str = name.as_str();
//         let strategy =
//             crate::strategy::construct_strategy(name_str, spec, pool.clone(), handle.clone())
//                 .ok_or_else(|| format!("Unknown strategy '{name_str}'"))?;
//
//         // 3. Run on a blocking thread (sync strategy fns + `handle.block_on`
//         //    need a non-tokio thread). InMemory uses the light context; Db
//         //    uses the full BacktestContext.
//         let results = match mode {
//             BacktestMode::Db => unreachable!("Db mode returns before the per-strategy loop"),
//             BacktestMode::InMemory => {
//                 let bars_arc = HistoricalData::load(
//                     &pool,
//                     &config,
//                     strategy.warmup_bars_required(),
//                 )
//                 .await?
//                 .grid();
//                 let config_clone = config.clone();
//                 let pool_clone = pool.clone();
//                 let handle_clone = handle.clone();
//                 let (equity, state) = tokio::task::spawn_blocking(move || {
//                     let light = build_light_context(&pool_clone, &config_clone, handle_clone.clone());
//                     InMemoryReplay::run_with_warm_up(
//                         &light.client,
//                         strategy,
//                         bars_arc,
//                         &config_clone,
//                         &handle_clone,
//                         &light,
//                     )
//                 })
//                 .await
//                 .map_err(|e| format!("replayer join: {e:?}"))??;
//                 BacktestResults::compute_in_memory(
//                     &equity,
//                     &state,
//                     starting_capital,
//                     config.stock_bar_interval,
//                 )
//             }
//         };
//
//         // 4. Results.
//         let output_path = format!("backtest_results_{name_str}.json");
//         results.write_json(&output_path)?;
//         // println!(
//         //     "{}",
//         //     serde_json::to_string_pretty(&results).map_err(|e| format!("serialize: {e}"))?
//         // );
//     }
//     Ok(())
// }
//
// /// Outcome of one replay pass over a set of strategies.
// pub struct RunOutput {
//     /// Per-strategy results, in run order (name-sorted).
//     pub results: Vec<(String, BacktestResults)>,
//     /// Combined equity across every account.
//     pub rollup: EquityCurve,
//     /// Starting cash left un-traded by the equal-split seeding.
//     pub residual: f64,
// }
//
// /// One parameter set's outcome; the optimizer's unit of work.
// pub struct SweepResult {
//     /// The parameters that produced `results`.
//     pub params: std::collections::HashMap<String, f64>,
//     /// Metrics for that parameter set.
//     pub results: BacktestResults,
// }
//
// /// Runs one replay pass over already-loaded bars.
// ///
// /// Bars are supplied by the caller so the optimizer can load a window once and
// /// reuse it across parameter sets. The Db lane runs the same pass and mirrors
// /// its settlements into Postgres ([`Storage`]).
// ///
// /// # Errors
// /// Returns an error when no strategies are supplied or the replay join fails.
// pub fn run(
//     pool: &PgPool,
//     config: &BacktestConfig,
//     strategies: Vec<crate::strategy::strategy::StrategyEnum>,
//     bars: Arc<Vec<Vec<Option<HistoricalDataFullKeys>>>>,
//     handle: &tokio::runtime::Handle,
// ) -> Result<RunOutput, String> {
//     if strategies.is_empty() {
//         return Err("run: no active strategies".into());
//     }
//     let seed = config.starting_capital_sgd / strategies.len() as f64;
//     let seeds = vec![seed; strategies.len()];
//     let light = build_light_context(pool, config, handle.clone());
//     let out = InMemoryReplay::run_multi_with_warm_up(
//         &light.client,
//         strategies,
//         seeds.clone(),
//         bars,
//         config,
//         handle,
//         &light,
//     )?;
//     let mut results = Vec::with_capacity(out.names.len());
//     for (i, name) in out.names.iter().enumerate() {
//         results.push((
//             name.clone(),
//             BacktestResults::compute_in_memory(
//                 &out.curves[i],
//                 &out.states[i],
//                 seeds[i],
//                 config.stock_bar_interval,
//             ),
//         ));
//     }
//     Ok(RunOutput {
//         results,
//         rollup: out.rollup,
//         residual: out.residual,
//     })
// }
//
// /// Multi-strategy lane: one replay pass for every active strategy, so they
// /// share a single market surface (clock, prices, consolidator) while each
// /// keeps its own account. Fills attribute to the owning strategy by
// /// construction (`PositionKey.strategy`).
// ///
// /// Seeding is an equal split (`starting_capital_sgd / n`) with the residual
// /// left un-traded. Each account writes its own `backtest_results_{name}.json`
// /// and the rollup is written to `backtest_results_blended5_multi.json`.
// ///
// /// Db mode is delegated to the internal Db-lane runner; only InMemory uses the
// /// in-memory multi state model.
// ///
// /// # Errors
// /// Returns an error when there are no active strategies, when a strategy name
// /// is unknown, on a market-data load failure, on a replay join failure, or on
// /// result/rollup I/O.
// pub async fn run_multi_route(pool: PgPool, config: BacktestConfig) -> Result<(), String> {
//     // Db lane: ONE shared pass over the union of contracts driving every
//     // active sleeve on real DB state (`run_multi_route_db`). The ≥2 guard
//     // stays on the InMemory lane only — solo Db runs are legitimate (the
//     // sleeve IS the fund; the mpsc pool handles 1–4 active sleeves).
//     if config.mode == BacktestMode::Db {
//         return run_multi_route_db(pool, config).await;
//     }
//     let handle = tokio::runtime::Handle::current();
//
//     // 2. Active strategies in deterministic (name-sorted) order.
//     let mut entries: Vec<(&String, &crate::strategy::StrategySpec)> =
//         config.strategies.iter().collect();
//     entries.sort_by(|a, b| a.0.cmp(b.0));
//     let mut strategies: Vec<crate::strategy::strategy::StrategyEnum> = Vec::new();
//     for (name, spec) in &entries {
//         if !spec.active {
//             tracing::info!("Strategy '{name}' inactive (active=false) — skipping");
//             continue;
//         }
//         let strategy =
//             crate::strategy::construct_strategy(name, spec, pool.clone(), handle.clone())
//                 .ok_or_else(|| format!("Unknown strategy '{name}'"))?;
//         strategies.push(strategy);
//     }
//     if strategies.is_empty() {
//         return Err("run_multi_route: no active strategies".into());
//     }
//
//     // 3. Load bars once (the deepest warmup hint), then one blocking pass.
//     let max_warm = strategies
//         .iter()
//         .map(|s| s.warmup_bars_required())
//         .max()
//         .unwrap_or(0);
//     let bars_arc = HistoricalData::load(&pool, &config, max_warm).await?.grid();
//
//     let config_clone = config.clone();
//     let pool_clone = pool.clone();
//     let handle_clone = handle.clone();
//     let out = tokio::task::spawn_blocking(move || {
//         run(&pool_clone, &config_clone, strategies, bars_arc, &handle_clone)
//     })
//     .await
//     .map_err(|e| format!("multi replayer join: {e:?}"))??;
//
//     // 4. Per-strategy results (each account's own starting capital) + rollup.
//     for (name, results) in &out.results {
//         let output_path = format!("backtest_results_{name}.json");
//         results.write_json(&output_path)?;
//         tracing::info!("multi pass: {name} results → {output_path}");
//     }
//
//     let per_final: serde_json::Map<String, serde_json::Value> = out
//         .results
//         .iter()
//         .map(|(name, results)| (name.clone(), serde_json::json!(results.final_equity)))
//         .collect();
//     let rollup_json = serde_json::json!({
//         "mode": "multi_rollup",
//         "starting_capital_sgd": config.starting_capital_sgd,
//         "residual_sgd": out.residual,
//         "per_strategy_final_equity_sgd": per_final,
//         "rollup_equity_curve": out
//             .rollup
//             .snapshots
//             .iter()
//             .map(|s| serde_json::json!({
//                 "time_ms": s.time.timestamp_millis(),
//                 "cash": s.cash,
//                 "positions_value": s.positions_value,
//                 "equity": s.equity,
//             }))
//             .collect::<Vec<_>>(),
//     });
//     std::fs::write(
//         "backtest_results_blended5_multi.json",
//         serde_json::to_string_pretty(&rollup_json).map_err(|e| format!("serialize rollup: {e}"))?,
//     )
//     .map_err(|e| format!("write rollup: {e}"))?;
//     tracing::info!("multi pass: rollup → backtest_results_blended5_multi.json");
//     Ok(())
// }
//
// /// Db-lane multi runner: one `HistoricalReplay`-shaped pass over the union of
// /// contracts, driving every active sleeve against real DB state. No
// /// `Account` is installed; equity snapshots read the database per slot.
// /// Accepts one to four active sleeves — a solo sleeve is legitimate here
// /// (the sleeve is the fund), so there is no minimum-participant guard.
// ///
// /// Warm-up runs at the configured window start for every sleeve (the analogue
// /// of the InMemory per-strategy `bar_times`): `warm_up_data` consumes every DB
// /// bar up to that instant, so the replay then starts at the first bar at or
// /// after it. The replay slice is trimmed at the deepest warm-up end.
// ///
// /// This lane is **not** pin-comparable with InMemory: fills materialize at
// /// the current bar's close.
// ///
// /// # Errors
// /// Returns an error when there are no active strategies, when the period is
// /// `NumBars` (warm-up needs a time boundary), on data/warm-up/replay
// /// failures, or on result/rollup I/O.
// async fn run_multi_route_db(pool: PgPool, config: BacktestConfig) -> Result<(), String> {
//     let handle = tokio::runtime::Handle::current();
//
//     // 1. Active strategies in deterministic (name-sorted) order.
//     let mut entries: Vec<(&String, &crate::strategy::StrategySpec)> =
//         config.strategies.iter().collect();
//     entries.sort_by(|a, b| a.0.cmp(b.0));
//     let mut strategies: Vec<crate::strategy::strategy::StrategyEnum> = Vec::new();
//     for (name, spec) in &entries {
//         if !spec.active {
//             tracing::info!("Strategy '{name}' inactive (active=false) — skipping");
//             continue;
//         }
//         let strategy =
//             crate::strategy::construct_strategy(name, spec, pool.clone(), handle.clone())
//                 .ok_or_else(|| format!("Unknown strategy '{name}'"))?;
//         strategies.push(strategy);
//     }
//     if strategies.is_empty() {
//         return Err("run_multi_route (Db): no active strategies".into());
//     }
//
//     // 3. Clear the previous run's state, then register the strategy rows
//     //    (FK targets for the mirrored settlements).
//     wipe_run_state(&pool).await?;
//     for s in &strategies {
//         let mut db = DbDirect::connect(&pool);
//         if let Err(e) = db
//             .strategy()
//             .create_or_ignore(&crate::database::models::StrategyFullKeys {
//                 strategy: s.get_name(),
//                 status: crate::database::models::Status::Active,
//             })
//             .await
//         {
//             tracing::error!("backtest: create strategy row failed: {e:?}");
//         }
//     }
//
//     // 4. Load bars once (deepest warmup hint) and run the shared loop with
//     //    the settlements mirrored into Postgres.
//     let max_warm = strategies
//         .iter()
//         .map(|s| s.warmup_bars_required())
//         .max()
//         .unwrap_or(0);
//     let bars_arc = HistoricalData::load(&pool, &config, max_warm).await?.grid();
//     let seed = config.starting_capital_sgd / strategies.len() as f64;
//     let seeds = vec![seed; strategies.len()];
//
//     let config_clone = config.clone();
//     let pool_clone = pool.clone();
//     let handle_clone = handle.clone();
//     let out = tokio::task::spawn_blocking(move || {
//         let light = build_light_context_with_store(
//             &pool_clone,
//             &config_clone,
//             handle_clone.clone(),
//             Some(Arc::new(
//                 crate::execution::fx_backed_up_order::OrderStore::open()
//                     .map_err(|e| format!("open order store: {e:?}"))?,
//             )),
//         );
//         let out = InMemoryReplay::run_multi_with_warm_up(
//             &light.client,
//             strategies,
//             seeds.clone(),
//             bars_arc,
//             &config_clone,
//             &handle_clone,
//             &light,
//         )?;
//         Ok::<_, String>((out, light, seeds))
//     })
//     .await
//     .map_err(|e| format!("multi replayer join: {e:?}"))??;
//
//     // 5. Results come from the accounts (the loop's authoritative state);
//     //    the mirrored rows exist for inspection and are cleared at the end.
//     let (out, light, seeds) = out;
//     light.client.flush_mirror().await?;
//     for (i, name) in out.names.iter().enumerate() {
//         let results = BacktestResults::compute_in_memory(
//             &out.curves[i],
//             &out.states[i],
//             seeds[i],
//             config.stock_bar_interval,
//         );
//         let output_path = format!("backtest_results_{name}.json");
//         results.write_json(&output_path)?;
//         tracing::info!("multi pass (Db): {name} results → {output_path}");
//     }
//
//     let mut per_final = serde_json::Map::new();
//     for (i, name) in out.names.iter().enumerate() {
//         per_final.insert(
//             name.clone(),
//             serde_json::json!(out.curves[i].last_equity().unwrap_or(f64::NAN)),
//         );
//     }
//     let rollup_json = serde_json::json!({
//         "mode": "multi_rollup_db",
//         "starting_capital_sgd": config.starting_capital_sgd,
//         "residual_sgd": out.residual,
//         "per_strategy_final_equity_sgd": per_final,
//         "rollup_equity_curve": out
//             .rollup
//             .snapshots
//             .iter()
//             .map(|s| serde_json::json!({
//                 "time_ms": s.time.timestamp_millis(),
//                 "cash": s.cash,
//                 "positions_value": s.positions_value,
//                 "equity": s.equity,
//             }))
//             .collect::<Vec<_>>(),
//     });
//     std::fs::write(
//         "backtest_results_blended5_multi_db.json",
//         serde_json::to_string_pretty(&rollup_json).map_err(|e| format!("serialize rollup: {e}"))?,
//     )
//     .map_err(|e| format!("write rollup: {e}"))?;
//
//     write_state_sidecar(&out).await?;
//     tracing::info!(
//         "multi pass (Db): {} strategies over {} slots — state sidecar → backtest_results_state.txt",
//         out.names.len(),
//         out.curves.first().map(|c| c.snapshots.len()).unwrap_or(0),
//     );
//     let _ = &light;
//     if std::env::var("BACKTEST_KEEP_DB").is_err() {
//         wipe_run_state(&pool).await?;
//     }
//     Ok(())
// }
//
// /// Clears the run-state tables (never `market_data.*`).
// async fn wipe_run_state(pool: &PgPool) -> Result<(), String> {
//     let statements = [
//         "TRUNCATE TABLE trading.staged_commissions",
//         "TRUNCATE TABLE trading.stock_transactions",
//         "TRUNCATE TABLE trading.option_transactions",
//         "TRUNCATE TABLE trading.open_stock_orders",
//         "TRUNCATE TABLE trading.open_option_orders",
//         "TRUNCATE TABLE trading.current_stock_positions",
//         "TRUNCATE TABLE trading.current_option_positions",
//         "TRUNCATE TABLE trading.target_stock_positions",
//         "TRUNCATE TABLE trading.target_option_positions",
//         "TRUNCATE TABLE logs.logs",
//         "TRUNCATE TABLE logs.cancelled_orders",
//     ];
//     for statement in statements {
//         if let Err(e) = sqlx::query(statement).execute(pool).await {
//             tracing::warn!("wipe_run_state: {statement}: {e:?}");
//         }
//     }
//     Ok(())
// }
//
// /// Writes the account state the mirrors produced, one line per strategy.
// async fn write_state_sidecar(out: &MultiRunOutput) -> Result<(), String> {
//     let mut text = String::new();
//     for (i, name) in out.names.iter().enumerate() {
//         let state = &out.states[i];
//         let transactions = state.transactions.read().expect("account transactions poisoned");
//         let stock_rows = transactions.iter().filter(|t| !t.stock.starts_with("FX:")).count();
//         let fx_rows = transactions.len() - stock_rows;
//         let fees: f64 = transactions.iter().map(|t| t.fees).sum();
//         let mut positions: Vec<String> = state
//             .current_positions_snapshot()
//             .into_iter()
//             .map(|(key, pos)| format!("{}={:.6}", key.stock, pos.quantity))
//             .collect();
//         positions.sort();
//         text.push_str(&format!(
//             "{name}: rows={} stock_rows={stock_rows} fx_rows={fx_rows} fees={fees:.6} {}\n",
//             transactions.len(),
//             positions.join(" "),
//         ));
//     }
//     std::fs::write("backtest_results_state.txt", text)
//         .map_err(|e| format!("write state sidecar: {e}"))
// }
//
// // ── Slot loop (moved from the in-memory replay) ────────────────────────────
//
// use crate::backtester::broker::backtester::Backtester;
// use crate::helpers::sentinel::Sentinel;
// use crate::strategy::strategy::StrategyDetails;
// use ibapi::contracts::Contract;
// use crate::backtester::client::accounts::Account;
// use crate::backtester::client::replay::dispatch_executions;
//
// /// Run the bar loop with pre-loaded shared bars. Returns the equity curve
// /// + the `Account` (the sweep uses the state for results).
// /// 
// /// For each timestamp row: publish the clock and close to every contract,
// /// run the real `on_bar_update`, reconcile the outcome against the
// /// in-memory state (no DB, no broker), run the bucket-end sentinel, then
// /// snapshot equity from the state. The thread-local state is installed
// /// before the loop and cleared after it; the returned `Arc` remains valid.
// /// 
// /// # Panics
// /// 
// /// A bar row's contract index does not align with
// /// `config.subscribed_contracts` (the two `.expect`s in the loop), or a
// /// timestamp row contains no bars.
// pub(crate) fn run_with_bars(
//     ctx: InMemoryRunContext,
// ) -> Result<(EquityCurve, Arc<Account>), String> {
//         // 1. Create + seed the in-memory state (CASH:SGD = starting capital).
//         let strat_name = ctx.strategy.get_name();
//         let mut strategy = ctx.strategy;
//         let state = Arc::new(Account::new(
//             strat_name.clone(),
//             ctx.config.starting_capital_sgd,
//         ));
//
//         // 2. Register the account on the client so the strategy's cfg-gated
//         //    CRUD branches + the Consolidator's read branch find it by name.
//         ctx.client.insert_account(strat_name.clone(), state.clone());
//
//         // 3. Replay.
//         // let contract: Contract = ctx
//         //     .config
//         //     .subscribed_contracts
//         //     .first()
//         //     .cloned()
//         //     .expect("BacktestConfig.subscribed_contracts must be non-empty");
//         let mut equity = EquityCurve::new();
//         let mut order_id: i32 = 0;
//         while let Some(contracts) = ctx.client.get_next_bars() {
//             let mut this_time = None;
//             for idx in 0..contracts.len() {
//                 let opt_bar = contracts
//                     .get(idx)
//                     .expect("Expected idx from contracts to be within bounds");
//                 let contract = ctx
//                     .config
//                     .subscribed_contracts
//                     .get(idx)
//                     .expect("Expected contract aligned with opt_bar in replay");
//                 // for opt_bar in contracts {
//                 let bar = match opt_bar {
//                     Some(v) => v,
//                     None => continue,
//                 };
//                 let time = bar.get_time();
//                 this_time = Some(time);
//                 ctx.clock.set(time);
//                 ctx.client.dataset().publish(time);
//                 let close = bar.get_price();
//                 ctx.client.publish_close(&contract, close);
//
//                 // --- REAL prod on_bar_update (cfg-gated branches write to
//                 //     Account instead of the DB) ---
//                 let outcome = strategy
//                     .on_bar_update(&contract, bar, ctx.consolidator, &ctx.consolidator.pool)
//                     .unwrap_or_else(|e| {
//                         tracing::error!("on_bar_update error: {e:?}");
//                         crate::strategy::strategy::BarUpdateOutcome::NoAction
//                     });
//
//                 // --- NEW in-memory reconcile (no DB, no broker) ---
//                 if let Err(e) = ctx.client.handle_bar_update_outcomes(
//                     ctx.consolidator,
//                     ctx.strategy_details,
//                     outcome.clone(),
//                     &contract,
//                     bar,
//                     &contracts,
//                 ) {
//                     tracing::error!("InMemory reconcile error: {e:?}");
//                 }
//             }
//
//             // Bucket-end sentinel (engine convention — helpers::sentinel): this
//             // bucket's bars are done arriving. Blended5 sleeves flush the
//             // pending row on it (emission at completion — user directive
//             // 2026-11-13); every other strategy ignores the sentinel symbol.
//             // The emitted outcome reconciles IMMEDIATELY, with this bucket's
//             // bars as the fill context.
//             let sentinel_contract = Contract::sentinel();
//             let sentinel_bar = HistoricalDataFullKeys::sentinel();
//             let outcome = strategy
//                 .on_bar_update(&sentinel_contract, &sentinel_bar, ctx.consolidator, &ctx.consolidator.pool)
//                 .unwrap_or_else(|e| {
//                     tracing::error!("on_bar_update error: {e:?}");
//                     crate::strategy::strategy::BarUpdateOutcome::NoAction
//                 });
//             if let Err(e) = ctx.client.handle_bar_update_outcomes(
//                 ctx.consolidator,
//                 ctx.strategy_details,
//                 outcome.clone(),
//                 &sentinel_contract,
//                 &sentinel_bar,
//                 &contracts,
//             ) {
//                 tracing::error!("InMemory reconcile error: {e:?}");
//             }
//
//             let owner = strategy.get_name();
//             dispatch_executions(ctx.client, std::slice::from_ref(&owner), std::slice::from_mut(&mut strategy));
//
//             // 4. Equity snapshot (read directly from the Account — no
//             //    DB, no `block_on`).
//             let positions = state.current_positions_snapshot();
//             let snap = crate::backtester::helpers::results::compute_snapshot_from_positions(
//                 positions,
//                 ctx.consolidator.as_ref(),
//                 this_time.unwrap(),
//                 0.0,
//             );
//             equity.push(snap);
//         }
//
//         Ok((equity, state))
// }
//
// /// Run the multi-strategy bar loop with pre-loaded shared bars. Each
// /// strategy gets its own seeded [`Account`]; the thread-local is
// /// switched per strategy call. Returns per-strategy curves + states, the
// /// residual cash, and the rollup curve.
// /// 
// /// Composition-of-solos invariant: with one account per strategy and the
// /// clock/close published once per bar before any strategy sees it, each
// /// strategy's curve matches its solo run. Two deliberate differences from
// /// solo:
// /// 
// /// - parked intents fill FIRST at each slot (before new bars are fed);
// /// - fills resolve their settlement state through the fill router by
// ///   `order_ref`, so a pooled fill lands in the owning strategy's account.
// /// 
// /// Per-strategy `order_id` counters start at zero and advance
// /// independently. The rollup adds the residual to the summed curves.
// /// 
// /// # Panics
// /// 
// /// - `strategies.len() != seeds.len()`;
// /// - the seeds over-commit `starting_capital_sgd`;
// /// - a timestamp row contains no bars.
// pub(crate) fn run_multi_with_bars(
//     mut ctx: InMemoryMultiContext,
// ) -> Result<MultiRunOutput, String> {
//         assert_eq!(
//             ctx.strategies.len(),
//             ctx.seeds.len(),
//             "run_multi_with_bars: strategies/seeds length mismatch"
//         );
//
//         let names: Vec<String> = ctx.strategies.iter().map(|s| s.get_name()).collect();
//         let details: Vec<StrategyDetails> = ctx
//             .strategies
//             .iter()
//             .map(|s| s.get_strategy_details())
//             .collect();
//
//         // 1. Per-strategy states (own accounts, transfer-seeded).
//         let seeds: Vec<(String, f64)> = names.iter().cloned().zip(ctx.seeds.iter().copied()).collect();
//         let states = ctx.client.start_accounts(&seeds);
//         let residual = ctx.config.starting_capital_sgd - ctx.seeds.iter().sum::<f64>();
//         assert!(
//             residual >= -1e-6,
//             "transfer seeding over-commits: capital {} < Σ seeds {}",
//             ctx.config.starting_capital_sgd,
//             ctx.seeds.iter().sum::<f64>()
//         );
//         let residual = residual.max(0.0);
//
//
//         // 2. Replay. Per-strategy order_id counters (each starts at 0, exactly
//         //    like a solo run — synthetic execution ids stay per-account).
//         let mut order_ids = vec![0i32; names.len()];
//         let mut curves: Vec<EquityCurve> = (0..names.len()).map(|_| EquityCurve::new()).collect();
//         let mut rollup = EquityCurve::new();
//         let mut cells_eq = vec![0.0f64; names.len()];
//
//         while let Some(slot) = ctx.client.get_next_bars() {
//             for i in 0..ctx.strategies.len() {
//                 if let Err(e) = ctx.client.drain_resting_orders_fill_first(
//                     ctx.consolidator.as_ref(),
//                     &states[i],
//                     &slot,
//                     &ctx.config.subscribed_contracts,
//                 ) {
//                     tracing::error!(
//                         "InMemory multi fill-first drain error [{}]: {e:?}",
//                         names[i]
//                     );
//                 }
//             }
//             dispatch_executions(ctx.client, &names, &mut ctx.strategies);
//             let mut this_time = None;
//             for (opt_bar, contract) in slot.iter().zip(ctx.config.subscribed_contracts.iter()) {
//                 let bar = match opt_bar {
//                     Some(v) => v,
//                     None => continue,
//                 };
//                 let time = bar.get_time();
//                 this_time = Some(time);
//                 ctx.clock.set(time);
//                 ctx.client.dataset().publish(time);
//                 let close = bar.get_price();
//                 ctx.client.publish_close(&contract, close);
//
//                 for i in 0..ctx.strategies.len() {
//                         let outcome = ctx.strategies[i]
//                         .on_bar_update(&contract, bar, ctx.consolidator, &ctx.consolidator.pool)
//                         .unwrap_or_else(|e| {
//                             tracing::error!("on_bar_update error [{}]: {e:?}", names[i]);
//                             crate::strategy::strategy::BarUpdateOutcome::NoAction
//                         });
//                     if let Err(e) = ctx.client.handle_bar_update_outcomes(
//                         ctx.consolidator,
//                         &details[i],
//                         outcome.clone(),
//                         &contract,
//                         bar,
//                         &slot,
//                     ) {
//                         tracing::error!("InMemory multi reconcile error [{}]: {e:?}", names[i]);
//                     }
//                 }
//             }
//
//             // Handle Bucket-end sentinel
//             if let Some(_t) = this_time {
//                 let sentinel_contract = Contract::sentinel();
//                 let sentinel_bar = HistoricalDataFullKeys::sentinel();
//                 for i in 0..ctx.strategies.len() {
//                         let outcome = ctx.strategies[i]
//                         .on_bar_update(&sentinel_contract, &sentinel_bar, ctx.consolidator, &ctx.consolidator.pool)
//                         .unwrap_or_else(|e| {
//                             tracing::error!("on_bar_update error [{}]: {e:?}", names[i]);
//                             crate::strategy::strategy::BarUpdateOutcome::NoAction
//                         });
//                     if let Err(e) = ctx.client.handle_bar_update_outcomes(
//                         ctx.consolidator,
//                         &details[i],
//                         outcome.clone(),
//                         &sentinel_contract,
//                         &sentinel_bar,
//                         &slot,
//                     ) {
//                         tracing::error!("InMemory multi reconcile error [{}]: {e:?}", names[i]);
//                     }
//                 }
//             }
//
//             dispatch_executions(ctx.client, &names, &mut ctx.strategies);
//
//             // 3. Equity snapshots: per-strategy + rollup (residual + Σ).
//             let t = this_time.unwrap();
//             let mut sum_cash = residual;
//             let mut sum_pv = 0.0;
//             let mut sum_eq = residual;
//             for i in 0..ctx.strategies.len() {
//                 let positions = states[i].current_positions_snapshot();
//                 let snap = crate::backtester::helpers::results::compute_snapshot_from_positions(
//                     positions,
//                     ctx.consolidator.as_ref(),
//                     t,
//                     0.0,
//                 );
//                 sum_cash += snap.cash;
//                 sum_pv += snap.positions_value;
//                 sum_eq += snap.equity;
//                 cells_eq[i] = snap.equity;
//                 curves[i].push(snap);
//             }
//             rollup.push(crate::backtester::helpers::results::EquitySnapshot {
//                 time: t,
//                 cash: sum_cash,
//                 positions_value: sum_pv,
//                 equity: sum_eq,
//             });
//             // §8 diag seam: per-slot equity row (writer closed over env).
//         }
//
//         Ok(MultiRunOutput {
//             names,
//             curves,
//             states,
//             residual,
//             rollup,
//         })
// }
