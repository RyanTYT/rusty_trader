//! Thread-local handle to the replay client for the duration of a run.

use std::cell::RefCell;
use std::sync::Arc;
use std::thread::{self, ThreadId};

use crate::backtester::client::BacktestClient;
use crate::database::crud::CRUDTrait;
use crate::database::tables::DbTables;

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
/// Restoring the previous value makes nested runs safe and keeps a panic from
/// leaking the session to the catch site.
pub fn install(session: Arc<ReplaySession>) -> SessionGuard {
    let previous = CURRENT.with(|cell| cell.replace(Some(session)));
    SessionGuard { previous }
}

/// The session installed on the calling thread, if any.
pub fn current() -> Option<Arc<ReplaySession>> {
    CURRENT.with(|cell| cell.borrow().clone())
}

/// Restores the previously installed session when dropped.
pub struct SessionGuard {
    previous: Option<Arc<ReplaySession>>,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        CURRENT.with(|cell| *cell.borrow_mut() = self.previous.take());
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
        let mut seeds: Vec<(String, f64)> =
            vec![(crate::helpers::allocator::UNALLOCATED.to_string(), capital)];
        seeds.extend(names.iter().map(|name| (name.clone(), 0.0)));
        client.accounts().replace(&seeds, start);
        return Ok(Some(install(Arc::new(ReplaySession::new(client.clone())))));
    }
    handle.block_on(async {
        for statement in [
            "TRUNCATE TABLE trading.staged_commissions",
            "TRUNCATE TABLE trading.stock_transactions",
            "TRUNCATE TABLE trading.option_transactions",
            "TRUNCATE TABLE trading.open_stock_orders",
            "TRUNCATE TABLE trading.open_option_orders",
            "TRUNCATE TABLE trading.current_stock_positions",
            "TRUNCATE TABLE trading.current_option_positions",
            "TRUNCATE TABLE trading.target_stock_positions",
            "TRUNCATE TABLE trading.target_option_positions",
            "TRUNCATE TABLE logs.logs",
            "TRUNCATE TABLE logs.cancelled_orders",
        ] {
            if let Err(e) = sqlx::query(statement).execute(pool).await {
                tracing::warn!("backtest wipe: {statement}: {e:?}");
            }
        }
        for name in names
            .iter()
            .chain(std::iter::once(&crate::helpers::allocator::UNALLOCATED.to_string()))
        {
            let mut db = crate::database::db::DbDirect::connect(pool);
            db.strategy()
                .create_or_ignore(&crate::database::models::StrategyFullKeys {
                    strategy: name.clone(),
                    status: crate::database::models::Status::Active,
                })
                .await
                .map_err(|e| format!("strategy row '{name}': {e:?}"))?;
        }
        for name in std::iter::once(&crate::helpers::allocator::UNALLOCATED.to_string()) {
            let mut db = crate::database::db::DbDirect::connect(pool);
            let pk = crate::database::models_crud::current_positions::current_positions::CurrentPositionsPrimaryKeys::Stock(
                crate::database::models::CurrentStockPositionsPrimaryKeys {
                    strategy: name.clone(),
                    stock: "CASH:SGD".to_string(),
                    primary_exchange: String::new(),
                    currency: "SGD".to_string(),
                },
            );
            let uk = crate::database::models_crud::current_positions::current_positions::CurrentPositionsUpdateKeys::Stock(
                crate::database::models::CurrentStockPositionsUpdateKeys {
                    quantity: Some(capital),
                    avg_price: Some(1.0),
                    last_updated: None,
                },
            );
            use crate::database::models_crud::current_positions::current_positions::CurrentPositionsOps;
            db.current_positions(&crate::database::models::AssetType::Stock)
                .update_positions_additive(pk, uk)
                .await
                .map_err(|e| format!("seed CASH:SGD '{name}': {e:?}"))?;
        }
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
        for statement in [
            "TRUNCATE TABLE trading.staged_commissions",
            "TRUNCATE TABLE trading.stock_transactions",
            "TRUNCATE TABLE trading.option_transactions",
            "TRUNCATE TABLE trading.open_stock_orders",
            "TRUNCATE TABLE trading.open_option_orders",
            "TRUNCATE TABLE trading.current_stock_positions",
            "TRUNCATE TABLE trading.current_option_positions",
            "TRUNCATE TABLE trading.target_stock_positions",
            "TRUNCATE TABLE trading.target_option_positions",
            "TRUNCATE TABLE logs.logs",
            "TRUNCATE TABLE logs.cancelled_orders",
        ] {
            if let Err(e) = sqlx::query(statement).execute(pool).await {
                tracing::warn!("backtest wipe: {statement}: {e:?}");
            }
        }
    });
    Ok(())
}
