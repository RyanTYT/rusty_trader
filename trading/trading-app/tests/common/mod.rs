//! Shared harness for the database test tree.
//!
//! Role: one connection pool and one serialized test slot, plus a small
//! session abstraction so the same CRUD assertions run against both
//! `DbDirect` (pool-backed, non-atomic), `DbTxn` (one transaction) and
//! `Mem` (the replay accounts, reached through `in_mem!`).

#![allow(dead_code)]

pub mod fake_client;
pub mod fake_scheduler;
pub mod ibkr;
pub mod scenario;
// Every test binary includes this whole module; not every binary uses
// every fixture helper.
#[allow(unused_imports)]
pub use ibkr::{details, expiration_date, expiry, expiry_text, status_kind};

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
#[cfg(feature = "backtest")]
use std::sync::Arc;
use tokio::sync::{Mutex, MutexGuard};

#[cfg(feature = "backtest")]
use trading_app::backtester::client::BacktestClient;
#[cfg(feature = "backtest")]
use trading_app::backtester::client::accounts::Accounts;
#[cfg(feature = "backtest")]
use trading_app::backtester::client::dataset::HistoricalData;
#[cfg(feature = "backtest")]
use trading_app::backtester::config::BacktestConfig;
#[cfg(feature = "backtest")]
use trading_app::backtester::session::{ReplaySession, SessionGuard, install};
use trading_app::database::db::{DbConn, DbDirect, DbTxn, Exec};

/// Serializes tests that build the process-wide order-update controller.
///
/// [`OrderUpdateStreamController`](trading_app::execution::order_update_stream::controller::OrderUpdateStreamController)
/// refuses a second instance, so at most one test in a binary may drive it at a
/// time, even though each test constructs and drops its own.
pub static CONTROLLER: Mutex<()> = Mutex::const_new(());

static TEST_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();
static SEQ: AtomicU64 = AtomicU64::new(0);

/// A unique, human-readable suffix. Keeps rows from different tests and from
/// repeated runs from colliding, without requiring table truncation.
pub fn tag(prefix: &str) -> String {
    format!(
        "{prefix}_{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// A pool plus the exclusive test slot. Drop the value to release the slot.
pub struct TestDb {
    pub pool: PgPool,
    url: String,
    _guard: MutexGuard<'static, ()>,
}

impl TestDb {
    pub async fn setup() -> Self {
        let guard = TEST_MUTEX.get_or_init(|| Mutex::new(())).lock().await;
        let url = std::env::var("TEST_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .expect("set TEST_DATABASE_URL or DATABASE_URL to a live Postgres");

        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(&url)
            .await
            .expect("connect test database");

        truncate_tables(&pool)
            .await
            .expect("reset test tables before the test");

        Self {
            pool,
            url,
            _guard: guard,
        }
    }
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionKind {
    #[default]
    Direct,
    Txn,
    #[cfg(feature = "backtest")]
    Mem,
}

/// Lanes every shared suite runs on: the replay accounts join only when the
/// backtester is compiled in.
#[cfg(feature = "backtest")]
pub const KINDS: &[SessionKind] = &[SessionKind::Direct, SessionKind::Txn, SessionKind::Mem];
#[cfg(not(feature = "backtest"))]
pub const KINDS: &[SessionKind] = &[SessionKind::Direct, SessionKind::Txn];

/// One of the supported execution targets, exposing the same `DbConn`
/// surface so a test can be written once and run under all of them.
#[derive(Default)]
pub struct TestSession {
    kind: SessionKind,
    direct: Option<DbDirect>,
    txn: Option<DbTxn>,
    #[cfg(feature = "backtest")]
    accounts: Option<Accounts>,
    #[cfg(feature = "backtest")]
    mem_seeds: Vec<(String, f64)>,
    #[cfg(feature = "backtest")]
    _guard: Option<SessionGuard>,
}

impl TestSession {
    pub async fn new(pool: &PgPool, kind: SessionKind) -> Result<Self, String> {
        Ok(match kind {
            SessionKind::Direct => Self {
                kind,
                direct: Some(DbDirect::connect(pool)),
                ..Self::default()
            },
            SessionKind::Txn => Self {
                kind,
                txn: Some(DbTxn::begin(pool).await.map_err(|e| e.to_string())?),
                ..Self::default()
            },
            #[cfg(feature = "backtest")]
            SessionKind::Mem => {
                let client = Arc::new(BacktestClient::new(
                    pool.clone(),
                    tokio::runtime::Handle::current(),
                    BacktestConfig::new(100_000.0),
                    HistoricalData::from_bars(Arc::new(Vec::new())),
                    None,
                ));
                let accounts = client.accounts().clone();
                let guard = install(Arc::new(ReplaySession::new(client)));
                Self {
                    kind,
                    direct: Some(DbDirect::connect(pool)),
                    accounts: Some(accounts),
                    _guard: Some(guard),
                    ..Self::default()
                }
            }
        })
    }

    /// Opens an empty account for `name` in the memory lane.
    ///
    /// The database lane gets the same guarantee from the `strategy` FK, so
    /// fixtures call this next to their `create_or_ignore` seed. It rebuilds
    /// the registry, so it must run before the test writes any row.
    pub fn ensure_account(&mut self, name: &str) {
        #[cfg(feature = "backtest")]
        {
            if self.kind != SessionKind::Mem {
                return;
            }
            if self.mem_seeds.iter().any(|(seeded, _)| seeded == name) {
                return;
            }
            self.mem_seeds.push((name.to_string(), 0.0));
            self.accounts
                .as_ref()
                .expect("mem session has accounts")
                .replace(&self.mem_seeds, chrono::Utc::now());
        }
        #[cfg(not(feature = "backtest"))]
        let _ = name;
    }

    /// Commit a transaction; a no-op for `Direct`.
    pub async fn finish(mut self) -> Result<(), String> {
        if self.kind == SessionKind::Txn {
            self.txn
                .take()
                .expect("txn session has a transaction")
                .commit()
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Roll back a transaction; a no-op for `Direct`.
    pub async fn rollback(mut self) -> Result<(), String> {
        if self.kind == SessionKind::Txn {
            self.txn
                .take()
                .expect("txn session has a transaction")
                .rollback()
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

impl DbConn for TestSession {
    fn exec(&mut self) -> Exec<'_> {
        match self.kind {
            SessionKind::Direct => self
                .direct
                .as_mut()
                .expect("direct session has a DbDirect")
                .exec(),
            SessionKind::Txn => self.txn.as_mut().expect("txn session has a DbTxn").exec(),
            // Intercepted tables return before touching the executor; the
            // tables the accounts layer does not own still go to Postgres.
            #[cfg(feature = "backtest")]
            SessionKind::Mem => self
                .direct
                .as_mut()
                .expect("mem session has a DbDirect")
                .exec(),
        }
    }
}

/// Tables owned by the database test suite, kept in sync with
/// `src/database/models_crud`. `CASCADE` follows the foreign keys.
const TEST_TABLES: &str = "\
    logs.cancelled_orders, \
    logs.logs, \
    market_data.historical_data, \
    market_data.historical_forex_data, \
    market_data.historical_options_data, \
    trading.current_option_positions, \
    trading.current_stock_positions, \
    trading.notifications, \
    trading.open_option_orders, \
    trading.open_stock_orders, \
    trading.option_transactions, \
    trading.staged_commissions, \
    trading.stock_transactions, \
    trading.strategy, \
    trading.target_option_positions, \
    trading.target_stock_positions";

async fn truncate_tables(pool: &PgPool) -> Result<(), sqlx::Error> {
    let sql = format!("TRUNCATE TABLE {TEST_TABLES} RESTART IDENTITY CASCADE");
    sqlx::query(&sql).execute(pool).await?;
    Ok(())
}

impl Drop for TestDb {
    fn drop(&mut self) {
        // A blocking cleanup on a dedicated thread: test panics still unwind
        // through this Drop, so the next run starts from an empty database.
        let url = self.url.clone();
        let _ = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async move {
                let Ok(pool) = PgPoolOptions::new()
                    .max_connections(1)
                    .acquire_timeout(std::time::Duration::from_secs(5))
                    .connect(&url)
                    .await
                else {
                    return;
                };
                let _ = sqlx::query("SET statement_timeout = 5000")
                    .execute(&pool)
                    .await;
                let _ = truncate_tables(&pool).await;
                pool.close().await;
            });
        })
        .join();
    }
}
