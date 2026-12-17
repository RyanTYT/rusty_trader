//! Thread-local handle to the replay client for the duration of a run.

use std::cell::RefCell;
use std::sync::Arc;
use std::thread::{self, ThreadId};

use crate::backtester::client::BacktestClient;
use crate::contract::base_currency;
use crate::database::crud::CRUDTrait;
use crate::database::db::DbDirect;
use crate::database::models::{
    AssetType, CurrentStockPositionsPrimaryKeys, CurrentStockPositionsUpdateKeys, Status,
    StrategyFullKeys,
};
use crate::database::models_crud::current_positions::current_positions::{
    CurrentPositionsOps, CurrentPositionsPrimaryKeys, CurrentPositionsUpdateKeys,
};
use crate::database::tables::DbTables;
use crate::helpers::allocator::UNALLOCATED;

/// Run-state tables wiped before and after a Postgres-lane pass.
const RUN_STATE_TABLES: [&str; 11] = [
    "trading.staged_commissions",
    "trading.stock_transactions",
    "trading.option_transactions",
    "trading.open_stock_orders",
    "trading.open_option_orders",
    "trading.current_stock_positions",
    "trading.current_option_positions",
    "trading.target_stock_positions",
    "trading.target_option_positions",
    "logs.logs",
    "logs.cancelled_orders",
];

/// The replay client, tagged with the thread that installed it.
pub struct ReplaySession {
    client: Arc<BacktestClient>,
    thread: ThreadId,
}

impl ReplaySession {
    /// Wraps `client` for the calling thread.
    pub fn new(client: Arc<BacktestClient>) -> Self {
        Self {
            client,
            thread: thread::current().id(),
        }
    }

    /// The client installed for this session.
    pub fn client(&self) -> &Arc<BacktestClient> {
        &self.client
    }

    /// Panics when the session is read from a thread other than its own.
    pub fn assert_local(&self) {
        assert_eq!(
            self.thread,
            thread::current().id(),
            "replay session read off its owning thread"
        );
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<ReplaySession>>> = const { RefCell::new(None) };
}

/// Installs `session` for the calling thread until the guard drops.
///
/// # Panics
///
/// Panics when a session is already installed on this thread.
pub fn install(session: Arc<ReplaySession>) -> SessionGuard {
    CURRENT.with(|cell| {
        let mut slot = cell.borrow_mut();
        assert!(
            slot.is_none(),
            "a replay session is already installed on this thread"
        );
        *slot = Some(session);
    });
    SessionGuard
}

/// The session installed on the calling thread, if any.
pub fn current() -> Option<Arc<ReplaySession>> {
    CURRENT.with(|cell| cell.borrow().clone())
}

/// Clears the installed session when dropped.
pub struct SessionGuard;

impl Drop for SessionGuard {
    fn drop(&mut self) {
        CURRENT.with(|cell| *cell.borrow_mut() = None);
    }
}

/// Prepares the run's tables before the first slot.
///
/// Both lanes start with the whole capital in the allocator's hub
/// (`__unallocated__`), so the funding pass decides each strategy's cash.
/// Memory lane: installs the session on the calling thread. Postgres lane:
/// wipes the run-state tables and inserts the strategy rows. The guard (memory
/// lane only) must outlive the pass.
///
/// # Errors
/// Returns a string for any SQL failure in the Postgres lane.
pub fn begin_run(
    client: &Arc<BacktestClient>,
    pool: &sqlx::PgPool,
    handle: &tokio::runtime::Handle,
    names: &[String],
    capital: f64,
    start: chrono::DateTime<chrono::Utc>,
    memory: bool,
) -> Result<Option<SessionGuard>, String> {
    if memory {
        let mut seeds: Vec<(String, f64)> = vec![(UNALLOCATED.to_string(), capital)];
        seeds.extend(names.iter().map(|name| (name.clone(), 0.0)));
        client.accounts().replace(&seeds, start);
        return Ok(Some(install(Arc::new(ReplaySession::new(client.clone())))));
    }
    handle.block_on(async {
        let mut db = DbDirect::connect(pool);
        for statement in RUN_STATE_TABLES {
            if let Err(e) = sqlx::query(statement).execute(pool).await {
                tracing::warn!("backtest wipe: {statement}: {e:?}");
            }
        }
        let hub = UNALLOCATED.to_string();
        for name in names.iter().chain(std::iter::once(&hub)) {
            db.strategy()
                .create_or_ignore(&StrategyFullKeys {
                    strategy: name.clone(),
                    status: Status::Active,
                })
                .await
                .map_err(|e| format!("strategy row '{name}': {e:?}"))?;
        }
        let base = base_currency();
        let seed = CurrentPositionsPrimaryKeys::Stock(CurrentStockPositionsPrimaryKeys {
            strategy: UNALLOCATED.to_string(),
            stock: format!("CASH:{base}"),
            primary_exchange: String::new(),
            currency: base.to_string(),
        });
        let capital = CurrentPositionsUpdateKeys::Stock(CurrentStockPositionsUpdateKeys {
            quantity: Some(capital),
            avg_price: Some(1.0),
            last_updated: None,
        });
        db.current_positions(&AssetType::Stock)
            .update_positions_additive(seed, capital)
            .await
            .map_err(|e| format!("seed CASH:{base} '{UNALLOCATED}': {e:?}"))?;
        Ok::<(), String>(())
    })?;
    Ok(None)
}

/// Clears the run-state tables after the last slot (unless `BACKTEST_KEEP_DB`).
///
/// # Errors
/// Returns a string for any SQL failure.
pub fn end_run(
    pool: &sqlx::PgPool,
    handle: &tokio::runtime::Handle,
    memory: bool,
) -> Result<(), String> {
    if memory || std::env::var("BACKTEST_KEEP_DB").is_ok() {
        return Ok(());
    }
    handle.block_on(async {
        for statement in RUN_STATE_TABLES {
            if let Err(e) = sqlx::query(statement).execute(pool).await {
                tracing::warn!("backtest wipe: {statement}: {e:?}");
            }
        }
    });
    Ok(())
}
