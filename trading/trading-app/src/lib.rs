//! Automated IBKR trading system: live execution, historical replay and
//! backtesting.
//!
//! This is an application crate with a testable library core. The binary in
//! `src/main.rs` wires the live process; `src/bin/local_backtest.rs` drives a
//! replay. It is **not** a published library API yet — see
//! `docs/future-api.md` for the parked plan to expose a narrow facade.
//!
//! # Design notes (mdbook)
//!
//! The prose companion to these docs is the mdbook in `docs/`:
//!
//! - `docs/src/architecture.md` — the system: what runs, in what order.
//! - `docs/src/code-architecture.md` — the code: the client traits, what is
//!   built on them, and how the database layer is put together.
//! - `docs/src/backtesting.md` — the replay lane end to end.
//!
//! Build it with `mdbook serve docs` (or `mdbook build docs`), or browse the
//! generated `docs/book/index.html`.
//!
//! # System architecture
//!
//! ```text
//!   IBKR gateway
//!        │  bars, prices, contract details, executions, order events
//!        ▼
//!   broker traits  ◄── implemented by the live `ibapi::Client`
//!        │
//!        ├──▶ market_data::Consolidator ──▶ bars, prices, contracts, FX,
//!        │                                  strategy value
//!        │                                        │
//!        │                                        ▼
//!        │                                  strategy::on_bar_update
//!        │                                        │ BarUpdateOutcome
//!        │                                        ▼
//!        └──▶ execution::OrderEngine ─────────────┘  place / cancel / fills
//!                     │
//!                     ▼
//!                 database (DbTxn / DbDirect)
//! ```
//!
//! Three processes share this graph: live (`init_app`), replay (`backtester`,
//! feature `backtest`) and the test suite. Only the client at the bottom
//! changes; the layers above it are the same code.
//!
//! # Code architecture
//!
//! ## The client is the foundation, and it is a parameter
//!
//! Nothing in the core calls IBKR directly. Every capability the core needs is
//! a small trait in [`broker`], and the concrete client is supplied by
//! composition:
//!
//! | Trait | Capability | Live | Replay | Tests |
//! |---|---|---|---|---|
//! | [`OrderRouter`](crate::broker::order_router::OrderRouter) | place / cancel orders | `Client` | `BacktestClient` | `FakeClient` |
//! | [`PriceSource`](crate::broker::price_source::PriceSource) | one snapshot price | `Client` | `BacktestClient` | `FakeClient` |
//! | [`ContractBroker`](crate::broker::contract_broker::ContractBroker) | validate / describe a contract | `Consolidator` | `BacktestClient` | `FakeClient` |
//! | [`DataBroker`](crate::broker::data_broker::DataBroker) | `PriceSource` + `ContractBroker` + `Clone` | `Arc<Client>` | `Arc<BacktestClient>` | `Arc<FakeClient>` |
//! | [`PositionsTracker`](crate::broker::positions::PositionsTracker) | stream executions, orders, account updates | `Client` | — | `FakeClient` |
//! | [`OrderFeed`](crate::broker::order_feed::OrderFeed) | account-wide order stream | `Arc<Client>` | — | `FakeClient` |
//! | [`MarketDataFeed`](crate::broker::market_data_feed::MarketDataFeed) | realtime bars | `Arc<Client>` | dataset | `FakeClient` |
//!
//! The two big consumers require **different subsets**, and both take what they
//! need as parameters rather than owning a client:
//!
//! - [`Consolidator`](crate::market_data::consolidator::Consolidator) is
//!   generic over `B: DataBroker` and `S: ContractScheduler`. It reads market
//!   data, contract details and historical bars, and never places an order.
//!   Live code writes `Consolidator` (which defaults to `Arc<Client>`), tests
//!   write `Consolidator<Arc<FakeClient>, FakeScheduler>`, the replay writes
//!   `Consolidator<Arc<BacktestClient>, IbkrContractScheduler>`.
//! - [`OrderEngine`](crate::execution::order_engine::OrderEngine) takes the
//!   *order* client and the *market* client separately:
//!   `handle_bar_update_outcome<R: LocalOrderBroker, M: PriceSupplier>(&self,
//!   weak_client: &Weak<R>, consolidator: &Weak<M>, …)`. The order client routes
//!   and cancels; the market client prices the trade.
//! - Strategies need `PriceSupplier + ContractBroker + GetStrategyValue`,
//!   bundled as `StrategyBroker`.
//!
//! The two clients **may be the same object or different ones**, as long as each
//! implements the trait its consumer asks for: live passes `Arc<Client>` and the
//! consolidator to the engine, the replay passes `Arc<BacktestClient>` for both,
//! and a test can pass a market-only fake and an order-recording fake.
//!
//! ## Layers above the client, in reading order
//!
//! 1. [`broker`] — the traits themselves, plus the live and marker impls. Nothing
//!    above this layer knows `ibapi` types beyond `Contract`.
//! 2. [`market_data`] — the [`Consolidator`](crate::market_data::consolidator::Consolidator)
//!    (prices, validated contracts, FX, strategy value), the producer/consumer
//!    rings that carry bars, and the
//!    [`PriceSupplier`](crate::market_data::traits::historical_data_supplier::PriceSupplier)
//!    trait strategies see.
//! 3. [`execution`] — the [`OrderEngine`](crate::execution::order_engine::OrderEngine)
//!    (turn a [`BarUpdateOutcome`](crate::strategy::strategy::BarUpdateOutcome)
//!    into orders), FX planning, parked orders, settlement, and the live
//!    order-update stream / syncer.
//! 4. [`database`] — schema types, the typed CRUD macros, and the
//!    [`DbTxn`](crate::database::db::DbTxn) / [`DbDirect`](crate::database::db::DbDirect)
//!    sessions everything writes through.
//! 5. [`strategy`] — strategy definitions, intents/outcomes, and the fund layer.
//! 6. [`strategy_wrappers`] — gate/chain composition around a strategy.
//! 7. `backtester` (feature `backtest`), `init_app` (live), `server` (reads) —
//!    the three compositions of the same graph.
//! 8. [`helpers`], [`ibc`], [`logger`], [`schedule`] — support.
//!
//! # Persistence and transactions
//!
//! All model access goes through [`database`]. A [`DbTxn`](crate::database::db::DbTxn)
//! owns one `sqlx::Transaction` and auto-rolls back when dropped, so a
//! multi-write handler must `commit()` explicitly. [`DbDirect`](crate::database::db::DbDirect)
//! is a pooled connection without `BEGIN`; use it for single statements and
//! sequences that do not need atomicity. Model handles borrow the session and
//! are exclusive: run one operation at a time, then drop the handle.
//!
//! The execution handler deliberately writes one transaction per execution
//! (open-order update/delete + transaction + position/cash updates) and only
//! forwards the strategy hook and places backed-up orders **after** commit.
//!
//! The replay swaps the *destination*, not the calls: an `in_mem!` guard at the
//! top of the CRUD methods routes the same statements into the run's
//! `Accounts` registry when a replay session is installed. See the
//! `backtester` module (feature `backtest`).
//!
//! # Key concepts
//!
//! - **Strategy** — code that consumes bars and returns a
//!   [`BarUpdateOutcome`](crate::strategy::strategy::BarUpdateOutcome):
//!   `EmitOrders` (place/cancel now), `PendingDbQuery` (let the engine read
//!   target/current positions and decide), or `NoAction`.
//! - **Target vs current positions** — `trading.target_*_positions` is what a
//!   strategy wants; `trading.current_*_positions` is what it holds. The
//!   engine trades the difference.
//! - **Transactions** — one row per execution, with price, quantity, fees and
//!   signed side. Positions are updated additively from executions.
//! - **Open orders** — working orders mirrored from IBKR. Rows with
//!   `order_perm_id = -1` are *optimistic* placeholders written before IBKR
//!   acknowledges the order.
//! - **Parked / backed-up orders** — orders stored in the redb-backed
//!   [`OrderStore`](crate::execution::fx_backed_up_order::OrderStore) until
//!   cash/FX conditions allow placement.
//! - **Fund and sleeves** — the fund layer runs several sleeves against one
//!   capital pool. Its [`PoolState`](crate::strategy_wrappers::gates::impls::fund_gate::PoolState)
//!   is **per run** (construction-time TLS + captured `Arc`), not process
//!   global; the ledger lives in the run.
//!
//! # Feature flags
//!
//! - `backtest` — compiles `backtester` and excludes `init_app`; replay
//!   code is `#[cfg(feature = "backtest")]`.
//! - `test-utils` — exposes `test_internals` so integration tests can reach
//!   `pub(crate)` helpers without widening production visibility.
//!
//! # Testing
//!
//! Because every outside capability is a trait, the test suite mocks at the
//! trait, not at the module: `tests/common/fake_client.rs::FakeClient` is the
//! single implementation of all broker-side traits (bars, prices, contracts,
//! orders, executions, account updates), `FakeConsolidator` wraps it for the
//! `PriceSupplier` seam and `FakeScheduler` for the contract scheduler. No
//! core-engine trait is ever faked.
//!
//! `tests/` mirrors `src/` (`tests/database`, `tests/execution`,
//! `tests/market_data`, …). Database tests are `#[ignore]` by default and
//! require `TEST_DATABASE_URL`; they truncate the target database on setup and
//! teardown. Complex execution flows are table-driven JSON scenario cases
//! stored next to their runners. See `docs/src/testing.md` and
//! `docs/src/scenarios.md`.
//!
//! # Documentation conventions
//!
//! Documentation here is written for maintainers of the current code, not for
//! an external API consumer. Every module and every item — private included —
//! should state its contract: units and encodings, side effects, error and
//! panic conditions, transaction/atomicity behaviour, and concurrency or
//! lifetime constraints. Prefer *why* and *invariants* over restating the
//! signature. Use `# Errors`, `# Panics`, `# Safety` and `# Invariants`
//! sections where they apply; private helpers may use plain prose.
//!
//! Related documents:
//! `docs/src/architecture.md` (system),
//! `docs/src/code-architecture.md` (code),
//! `docs/src/glossary.md`,
//! `docs/src/known_bugs.md`.

/// Historical replay and backtesting (feature `backtest`).
#[cfg(feature = "backtest")]
pub mod backtester;
/// IBKR IDEALPRO commission, compiled in both lanes.
///
/// The implementation lives with the simulated broker
/// (`backtester/helpers/fill_model.rs`); this path just makes it reachable from
/// the live lane, where the `backtester` module is not compiled.
#[cfg(not(feature = "backtest"))]
#[path = "backtester/helpers/fill_model.rs"]
#[allow(dead_code)] // outside the backtester only `forex_commission` is used
mod fx_fill_model;
/// Re-export of the commission model for the live lane.
#[cfg(not(feature = "backtest"))]
pub mod fx_commission {
    pub use super::fx_fill_model::forex_commission;
}
/// Client-facing traits (`OrderRouter`, `DataBroker`, `PriceSource`, …) that every layer builds on.
pub mod broker;
/// Local contract vocabulary and row ⇄ IBKR contract conversions.
pub mod contract;
/// TimescaleDB models, executors, CRUD and table accessors.
pub mod database;
/// Order placement, fills, position updates, and IBKR synchronisation.
pub mod execution;
/// Small shared helpers (memoisation, timeouts, queues, …).
pub mod helpers;
/// IB Gateway process lifecycle.
pub mod ibc;
/// Live application bootstrap: config, strategies, controllers, shutdown.
#[cfg(not(feature = "backtest"))]
pub mod init_app;
/// Logging setup and market-hours helpers.
pub mod logger;
/// Bar consolidation, price providers, and SPMC ring distribution.
pub mod market_data;
/// Trading-session and scheduling helpers.
pub mod schedule;
/// Read-only axum HTTP API (prices, FX, strategy values, health).
pub mod server;
/// Strategy definitions, intents/outcomes, and the fund layer.
pub mod strategy;
/// Gate/chain composition around strategies.
pub mod strategy_wrappers;

/// Test-only re-exports of internal items that are otherwise `pub(crate)` or private.
/// This module is gated on `test-utils` feature (or `test` cfg for unit tests).
/// Production builds (without `test-utils`) are untouched.
/// External test files (under `tests/`) import via `trading_app::test_internals::...`
/// and the test binaries are built with `--features test-utils`.
#[cfg(all(any(test, feature = "test-utils"), not(feature = "backtest")))]
pub mod test_internals {
    // ─── Types (already pub in source — safe to pub use) ───────────────────
    pub use crate::contract::{HashContract, LocalContractTypes};
    pub use crate::helpers::memoise::{AnyMemoized, Memoized};
    pub use crate::helpers::sync_timeout::TimeoutError;
    pub use crate::ibc::IBGateway;
    pub use crate::market_data::feed::DataSubscription;
    pub use crate::market_data::feed::consumer::strategy_consumer::{IbkrBarConsumer, IbkrBarType};

    // ─── Functions (pub(crate) in source — wrapped as pub here) ────────────
    // The source functions stay pub(crate); these pub wrappers delegate to them,
    // so prod visibility is unchanged but tests can call them.

    // ibc
    pub use crate::ibc::{with_gateway, with_gateway_retry};

    // helpers
    pub fn get_local_symbol(contract: &ibapi::contracts::Contract) -> String {
        crate::contract::get_local_symbol(contract)
    }
    pub fn build_contract_from_stock(
        stock: &String,
        primary_exchange: &String,
        currency: &String,
    ) -> ibapi::contracts::Contract {
        crate::contract::build_contract_from_stock(stock, primary_exchange, currency)
    }
    pub fn get_contract_from(pos_diff: &LocalContractTypes) -> ibapi::contracts::Contract {
        crate::contract::get_contract_from(pos_diff)
    }
    pub fn timeout<F, O, E>(duration: std::time::Duration, func: F) -> Result<O, TimeoutError<E>>
    where
        F: FnOnce() -> Result<O, E> + Send + 'static,
        O: Send + 'static,
        E: Send + 'static,
    {
        crate::helpers::sync_timeout::timeout(duration, func)
    }

    // database
    pub fn map_to_placeholder(key: usize, column_name: &str) -> String {
        crate::database::crud::map_to_placeholder(key, column_name)
    }

    // market_data (consolidator)
    pub fn last_bar_available_time_forex(
        now: chrono::DateTime<chrono_tz::Tz>,
    ) -> chrono::DateTime<chrono_tz::Tz> {
        crate::market_data::consolidator::last_bar_available_time_forex(now)
    }
    pub fn last_bar_available(
        now: chrono::DateTime<chrono_tz::Tz>,
        asset_type: &crate::database::models::AssetType,
    ) -> Option<chrono::DateTime<chrono_tz::Tz>> {
        crate::market_data::consolidator::last_bar_available(now, asset_type)
    }
    pub fn is_fx_trading_datetime(dt: &chrono::DateTime<chrono_tz::Tz>) -> bool {
        crate::market_data::consolidator::is_fx_trading_datetime(dt)
    }
    pub fn fx_trading_day_start(
        date: &chrono::NaiveDate,
        tz: &chrono_tz::Tz,
    ) -> chrono::DateTime<chrono_tz::Tz> {
        crate::market_data::consolidator::fx_trading_day_start(date, tz)
    }

    // market_data (consumer helper)
    pub use crate::market_data::feed::consumer::helper::aggregate_bars; // already pub
    pub fn next_boundary(
        from: std::time::SystemTime,
        interval: std::time::Duration,
    ) -> std::time::SystemTime {
        crate::market_data::feed::consumer::helper::next_boundary(from, interval)
    }

    // logger
    pub fn is_stock_open_hard(dt: &chrono::DateTime<chrono_tz::Tz>) -> bool {
        crate::logger::is_stock_open_hard(dt)
    }
    pub fn is_autorestart(dt: chrono::DateTime<chrono::Utc>) -> bool {
        crate::logger::is_autorestart(dt)
    }
    pub fn is_apac_reset_now(now_utc: &chrono::DateTime<chrono::Utc>) -> bool {
        crate::logger::is_apac_reset_now(now_utc)
    }
    pub fn is_any_open(dt: &chrono::DateTime<chrono_tz::Tz>) -> bool {
        crate::logger::is_any_open(dt)
    }

    // ─── CRUD constructors (pub(crate) in source — wrapped as pub here) ────
    // Re-exports the CRUD types + pub wrapper constructors.
    pub use crate::database::models_crud::current_positions::current_option_positions::CurrentOptionPositionsCRUD;
    pub use crate::database::models_crud::current_positions::current_stock_positions::CurrentStockPositionsCRUD;
    pub use crate::database::models_crud::historical_data::historical_forex_data::HistoricalForexDataCRUD;
    pub use crate::database::models_crud::historical_data::historical_options_data::HistoricalOptionsDataCRUD;
    pub use crate::database::models_crud::historical_data::historical_stock_data::HistoricalStockDataCRUD;
    pub use crate::database::models_crud::logs::LogsCRUD;
    pub use crate::database::models_crud::notification::NotificationCRUD;
    pub use crate::database::models_crud::open_orders::open_option_orders::OpenOptionOrdersCRUD;
    pub use crate::database::models_crud::open_orders::open_stock_orders::OpenStockOrdersCRUD;
    pub use crate::database::models_crud::target_positions::target_option_positions::TargetOptionPositionsCRUD;
    pub use crate::database::models_crud::target_positions::target_stock_positions::TargetStockPositionsCRUD;
    pub use crate::database::models_crud::transactions::option_transactions::OptionTransactionsCRUD;
    pub use crate::database::models_crud::transactions::stock_transactions::StockTransactionsCRUD;

    pub fn current_stock_positions_crud(pool: &sqlx::PgPool) -> CurrentStockPositionsCRUD<'_> {
        CurrentStockPositionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn current_option_positions_crud(pool: &sqlx::PgPool) -> CurrentOptionPositionsCRUD<'_> {
        CurrentOptionPositionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn open_stock_orders_crud(pool: &sqlx::PgPool) -> OpenStockOrdersCRUD<'_> {
        OpenStockOrdersCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn open_option_orders_crud(pool: &sqlx::PgPool) -> OpenOptionOrdersCRUD<'_> {
        OpenOptionOrdersCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn target_stock_positions_crud(pool: &sqlx::PgPool) -> TargetStockPositionsCRUD<'_> {
        TargetStockPositionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn target_option_positions_crud(pool: &sqlx::PgPool) -> TargetOptionPositionsCRUD<'_> {
        TargetOptionPositionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn stock_transactions_crud(pool: &sqlx::PgPool) -> StockTransactionsCRUD<'_> {
        StockTransactionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn option_transactions_crud(pool: &sqlx::PgPool) -> OptionTransactionsCRUD<'_> {
        OptionTransactionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn historical_stock_data_crud(pool: &sqlx::PgPool) -> HistoricalStockDataCRUD<'_> {
        HistoricalStockDataCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn historical_options_data_crud(pool: &sqlx::PgPool) -> HistoricalOptionsDataCRUD<'_> {
        HistoricalOptionsDataCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn historical_forex_data_crud(pool: &sqlx::PgPool) -> HistoricalForexDataCRUD<'_> {
        HistoricalForexDataCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn logs_crud(pool: &sqlx::PgPool) -> LogsCRUD<'_> {
        LogsCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub fn notification_crud(pool: &sqlx::PgPool) -> NotificationCRUD<'_> {
        NotificationCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub use crate::database::models_crud::cancelled_orders::CancelledOrdersCRUD;
    pub fn cancelled_orders_crud(pool: &sqlx::PgPool) -> CancelledOrdersCRUD<'_> {
        CancelledOrdersCRUD::new(crate::database::db::Exec::Pool(pool))
    }
    pub use crate::database::models_crud::staged_commissions::StagedCommissionsCRUD;
    pub fn staged_commissions_crud(pool: &sqlx::PgPool) -> StagedCommissionsCRUD<'_> {
        StagedCommissionsCRUD::new(crate::database::db::Exec::Pool(pool))
    }

    // ─── StrategyParameters constructor (fields are pub(crate) — wrapped here) ──
    pub use crate::init_app::StrategyParameters;
    pub fn strategy_parameters(
        strategy: crate::strategy::strategy::StrategyEnum,
        subscribed_contracts: Vec<crate::market_data::feed::DataSubscription>,
    ) -> StrategyParameters {
        StrategyParameters {
            strategy,
            subscribed_contracts,
        }
    }
}

#[macro_export]
macro_rules! arc_drop_async {
    ($app_state:ident) => {
        let mut app_state =
            std::sync::Arc::into_inner($app_state).expect("Expected only 1 strong reference");
        app_state.async_drop().await;
    };
}
