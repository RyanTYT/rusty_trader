//! Shared fixtures for the backtester tests.
//!
//! All timestamps are fixed literals (never `Utc::now()`), all contracts are
//! built from explicit fields (no IB), and the shared `FakeConsolidator`
//! implements the prod `PriceSupplier` trait so equity / fill tests can run
//! without a DB.

use std::sync::{Arc, OnceLock};

use chrono::{DateTime, TimeZone, Utc};
use ibapi::contracts::Contract;
use ibapi::prelude::SecurityType;
use rust_decimal::Decimal;

use trading_app::backtester::client::BacktestClient;
use trading_app::backtester::client::accounts::InMemoryState;
use trading_app::backtester::session::{ReplaySession, SessionGuard, install};
use trading_app::backtester::setup::{clock::BacktestClock, config::BacktestConfig};
use trading_app::database::models::HistoricalStockDataFullKeys;
use trading_app::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;

use crate::common::fake_client::{FakeClient, FakeConsolidator};

/// Fixed UTC timestamp builder. Panics on an invalid date (test bug).
pub fn utc(y: i32, m: u32, d: u32, h: u32, mi: u32, s: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(y, m, d, h, mi, s)
        .single()
        .expect("valid fixed UTC timestamp")
}

/// A US stock contract (the shape `build_contract_from_stock` produces).
pub fn stock(symbol: &str) -> Contract {
    Contract {
        symbol: symbol.into(),
        security_type: SecurityType::Stock,
        exchange: "SMART".into(),
        primary_exchange: "NASDAQ".into(),
        currency: "USD".into(),
        ..Default::default()
    }
}

/// A stock contract with explicit primary exchange / currency.
pub fn stock_full(symbol: &str, primary_exchange: &str, currency: &str) -> Contract {
    Contract {
        symbol: symbol.into(),
        security_type: SecurityType::Stock,
        exchange: "SMART".into(),
        primary_exchange: primary_exchange.into(),
        currency: currency.into(),
        ..Default::default()
    }
}

/// An IDEALPRO forex pair contract.
pub fn forex(base: &str, quote: &str) -> Contract {
    Contract {
        symbol: base.into(),
        security_type: SecurityType::ForexPair,
        exchange: "IDEALPRO".into(),
        primary_exchange: "".into(),
        currency: quote.into(),
        ..Default::default()
    }
}

/// A stock bar with the default key `("QQQ", "NASDAQ", "USD")`.
pub fn bar(
    time: DateTime<Utc>,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
) -> HistoricalDataFullKeys {
    bar_full("QQQ", "NASDAQ", "USD", time, open, high, low, close)
}

/// A stock bar with an explicit (stock, primary_exchange, currency) key.
pub fn bar_full(
    stock: &str,
    primary_exchange: &str,
    currency: &str,
    time: DateTime<Utc>,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
) -> HistoricalDataFullKeys {
    HistoricalDataFullKeys::Stock(HistoricalStockDataFullKeys {
        stock: stock.to_string(),
        primary_exchange: primary_exchange.to_string(),
        currency: currency.to_string(),
        time,
        open,
        high,
        low,
        close,
        volume: Decimal::new(1_000, 0),
    })
}

/// A forex bar (bid/ask OHLC; `decide_fill` refuses these).
pub fn fx_bar(time: DateTime<Utc>) -> HistoricalDataFullKeys {
    use trading_app::database::models::HistoricalForexDataFullKeys;
    HistoricalDataFullKeys::Forex(HistoricalForexDataFullKeys {
        pair: "FX:EUR/USD".to_string(),
        time,
        bid_open: Some(1.10),
        bid_high: Some(1.11),
        bid_low: Some(1.09),
        bid_close: Some(1.105),
        ask_open: Some(1.1002),
        ask_high: Some(1.1102),
        ask_low: Some(1.0902),
        ask_close: Some(1.1052),
    })
}

/// A fake price supplier that only knows the USD→SGD conversion.
pub fn usd_sgd(rate: f64) -> FakeConsolidator {
    FakeConsolidator::new(FakeClient::new().with_fx("USD", "SGD", rate))
}

/// Approximate float equality with a clear failure message.
#[track_caller]
pub fn assert_close(actual: f64, expected: f64, eps: f64) {
    assert!(
        (actual - expected).abs() <= eps,
        "expected {expected} +/- {eps}, got {actual} (diff {})",
        (actual - expected).abs()
    );
}

static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn rt() -> &'static tokio::runtime::Runtime {
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime")
    })
}

fn lazy_pool() -> sqlx::PgPool {
    let _enter = rt().enter();
    sqlx::PgPool::connect_lazy("postgres://localhost/none").expect("lazy pool")
}

/// Install a replay session whose client owns `states`, so in-memory lanes
/// resolve their accounts the way a real run does. Keep the guard alive.
pub fn install_accounts(states: &[Arc<InMemoryState>]) -> (SessionGuard, Arc<BacktestClient>) {
    let client = Arc::new(BacktestClient::new(
        Arc::new(BacktestClock::new()),
        rt().handle().clone(),
        lazy_pool(),
        &BacktestConfig::new(100_000.0),
    ));
    for state in states {
        client.insert_account(state.strategy_name.clone(), state.clone());
    }
    let guard = install(Arc::new(ReplaySession::new(client.clone())));
    (guard, client)
}
