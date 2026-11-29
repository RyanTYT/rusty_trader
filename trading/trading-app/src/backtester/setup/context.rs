//! Shared execution surface for all backtest methods. Two shapes:
//! - [`LightContext`] — clock + price supplier + consolidator. The pieces
//!   every method needs. Used by the InMemory path (single + sweep) —
//!   avoids constructing the order_engine/order_store (which would
//!   open the [`OrderStore`](crate::execution::fx_backed_up_order) file + contend across parallel sweep backtests).
//! - [`BacktestContext`] — the full execution surface (LightContext +
//!   order_engine, order_store, strategy). Used by the DB-backed
//!   `HistoricalReplay` method only.
//!
//! `BacktestContext::build` reuses `build_light_context` so the
//! clock/client/consolidator wiring isn't duplicated.

use std::sync::Arc;

use sqlx::PgPool;

use crate::execution::fx_backed_up_order::OrderStore;
use crate::execution::order_engine::OrderEngine;
use crate::market_data::consolidator::Consolidator;
use crate::market_data::feed::MarketDataHandler;
use crate::strategy::strategy::{StrategyDetails, StrategyEnum, StrategyExecutor};

use crate::backtester::execution::client::BacktestClient;
use crate::backtester::setup::clock::BacktestClock;
use crate::backtester::setup::config::BacktestConfig;

/// The light execution surface — clock + replay client + consolidator. The
/// pieces every backtest method needs; constructed without the order_engine /
/// order_store (so no `OrderStore::open()` file contention).
/// Used by the InMemory path (single route + sweep).
pub struct LightContext {
    /// The replay clock; advanced to the current bar before each tick.
    pub clock: Arc<BacktestClock>,
    /// Replay client the consolidator reads through.
    pub client: Arc<BacktestClient>,
    /// Read facade wired to the oracle, with memoisation disabled.
    pub consolidator: Arc<Consolidator>,
}

/// Build the light execution surface (clock + client + consolidator) from a
/// pool + config. Shared by the InMemory single route, the sweep
/// (`run_one_backtest`), + `BacktestContext::build` (so the wiring isn't
/// duplicated).
///
/// The consolidator is built with `new_for_backtest`, so no lookup is
/// memoised: every price/value read reaches the oracle (and therefore the
/// replayed history) instead of a cache that could hold a stale bar.
pub fn build_light_context(
    pool: &PgPool,
    config: &BacktestConfig,
    handle: tokio::runtime::Handle,
) -> LightContext {
    build_light_context_with_store(pool, config, handle, None)
}

/// [`build_light_context`] plus an optional parked-order store for the client
/// to release after an FX funding fill.
fn build_light_context_with_store(
    pool: &PgPool,
    config: &BacktestConfig,
    handle: tokio::runtime::Handle,
    order_store: Option<Arc<OrderStore>>,
) -> LightContext {
    let clock = Arc::new(BacktestClock::new());
    let client = Arc::new(BacktestClient::new_with_store(
        clock.clone(),
        handle,
        pool.clone(),
        config,
        order_store,
    ));
    let market_data_handler = MarketDataHandler::new(pool.clone());
    let consolidator = Arc::new(Consolidator::new_for_backtest(
        pool.clone(),
        client.clone(),
        market_data_handler,
    ));
    LightContext {
        clock,
        client,
        consolidator,
    }
}

/// The full execution surface — `LightContext` + order_engine +
/// order_store + strategy. Used by the DB-backed `HistoricalReplay` method
/// (which needs the order_engine/order_store for real reconciliation).
pub struct BacktestContext {
    /// Database pool used by the client, engine and handlers.
    pub pool: PgPool,
    /// Handle of the owning runtime; used for `block_on` and spawned writes.
    pub handle: tokio::runtime::Handle,
    /// The run's configuration (bar intervals, fees, period, lag).
    pub config: BacktestConfig,
    /// The replay clock shared with the oracle.
    pub clock: Arc<BacktestClock>,
    /// Replay client; it also owns the simulated book and fill settlement.
    pub client: Arc<BacktestClient>,
    /// Read facade over the oracle.
    pub consolidator: Arc<Consolidator>,
    /// Order engine used for placement/cancellation.
    pub order_engine: OrderEngine,
    /// Parked-order store (opened from `ORDERS_FILE_PATH`).
    pub order_store: Arc<OrderStore>,
    /// The strategy under test.
    pub strategy: StrategyEnum,
    /// The strategy's metadata, resolved once for the run.
    pub strategy_details: StrategyDetails,
}

impl BacktestContext {
    /// Construct the full execution surface. Reuses `build_light_context` for
    /// the clock/client/consolidator, then adds the order_engine/order_store.
    ///
    /// # Panics
    /// Panics when the parked-order store cannot be opened — either
    /// `ORDERS_FILE_PATH` is unset or the redb file cannot be created
    /// (permissions, contention, corrupt file).
    pub fn build(
        config: BacktestConfig,
        pool: PgPool,
        handle: tokio::runtime::Handle,
        strategy: StrategyEnum,
    ) -> Self {
        let order_store =
            Arc::new(OrderStore::open().expect("Expected to open OrderStore for backtest"));
        let light = build_light_context_with_store(
            &pool,
            &config,
            handle.clone(),
            Some(order_store.clone()),
        );
        let order_engine = OrderEngine::new(pool.clone(), handle.clone());
        let strategy_details = strategy.get_strategy_details();
        Self {
            pool,
            handle,
            config,
            clock: light.clock,
            client: light.client,
            consolidator: light.consolidator,
            order_engine,
            order_store,
            strategy,
            strategy_details,
        }
    }
}
