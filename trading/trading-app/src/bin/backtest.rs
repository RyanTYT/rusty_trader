//! Backtest binary entry point.
//!
//! Gated on the `backtest` cargo feature via `required-features` in Cargo.toml.
//! Build & run:
//!   cargo run --bin backtest --features backtest
//!
//! Reads `backtest.json` (working dir) for the full config:
//! ```json
//! {
//!   "config": {
//!     "start": "2022-01-01T00:00:00Z", "end": "2025-01-01T00:00:00Z",
//!     "starting_capital_sgd": 100000.0, "mode": "in_memory",
//!     "stock_bar_interval_secs": 300, "slippage_bps": 0.0,
//!     "commission_model": "Tiered"
//!   },
//!   "noise": {
//!     "active": true,
//!     "contracts": [{"stock":"QQQ","primary_exchange":"NASDAQ","currency":"USD"}],
//!     "params": {"daily_vol_threshold":0.04, ...}
//!   }
//! }
//! ```
//! The `config` section holds the backtest-wide scalars; the per-strategy
//! sections (flattened) hold each strategy's `active` flag, contracts, and
//! directly-defined params.
//!
//! The binary connects, migrates, builds one [`BacktestConfig`] for the active
//! strategies, and hands it to [`run`] on the blocking pool. It writes the
//! per-strategy result files and the rollup.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ibapi::contracts::Contract;
use serde::Deserialize;

use trading_app::backtester::config::{BacktestConfig, BacktestMode, BacktestPeriod, Storage};
use trading_app::backtester::helpers::fill_model::CommissionModel;
use trading_app::backtester::helpers::results::write_rollup;
use trading_app::backtester::run;
use trading_app::contract::build_contract_from_stock;
use trading_app::strategy::{ContractEntry, StrategySpec};

/// The `config` section of `backtest.json`. `start` + `end` (RFC3339) OR
/// `num_bars` select the period; the rest have defaults.
#[derive(Deserialize)]
struct BacktestConfigSection {
    /// Period start (RFC3339); ignored when `num_bars` is set.
    start: Option<String>,
    /// Period end (RFC3339); ignored when `num_bars` is set.
    end: Option<String>,
    /// Newest `n` bars, instead of an explicit range.
    num_bars: Option<usize>,
    /// Starting cash in SGD (default 100,000).
    starting_capital_sgd: Option<f64>,
    /// `"db"` or `"in_memory"` (default `"db"`; case-insensitive).
    mode: Option<String>,
    /// Stock/option bar width in seconds (default 300).
    stock_bar_interval_secs: Option<i64>,
    /// FX/CFD bar width in seconds (default 60).
    forex_bar_interval_secs: Option<i64>,
    /// Slippage in basis points (default 0).
    slippage_bps: Option<f64>,
    /// `"Fixed"` or `"Tiered"` (default `"Tiered"`).
    commission_model: Option<String>,
    /// Results file path (default `backtest_results.json`).
    output_path: Option<String>,
    /// Lag bar fills by the order's own printed bars (default 0 = fill on
    /// the decision bar's own bar). Absent own-bar slots don't count.
    fill_lag_bars: Option<u64>,
}

/// The top-level `backtest.json`: the `config` section + the per-strategy
/// sections (flattened: each strategy name → its spec).
///
/// Inactive strategies are parsed but contribute no contracts and are not run.
#[derive(Deserialize)]
struct BacktestFile {
    config: BacktestConfigSection,
    #[serde(flatten)]
    strategies: HashMap<String, StrategySpec>,
}

/// Backtest entry point: connect, migrate, read `backtest.json`, run.
///
/// The active strategies share one pass over the union of their contracts;
/// `run` seeds the capital evenly across them.
///
/// # Errors
///
/// - neither `TEST_TRADING_DB_URL` nor `DATABASE_URL` is set;
/// - the pool cannot connect, or migrations fail;
/// - `backtest.json` is missing/unparseable, the period is incomplete, a mode
///   or commission string is invalid, or no active strategy defines a
///   contract;
/// - the replay call itself fails.
#[tokio::main]
async fn main() -> Result<(), String> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init()
        .ok();

    trading_app::contract::init_base_currency()?;

    let database_url = std::env::var("TEST_TRADING_DB_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .map_err(|_| "DATABASE_URL or TEST_TRADING_DB_URL must be set".to_string())?;

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(60))
        .connect(&database_url)
        .await
        .map_err(|e| format!("failed to connect to {database_url}: {e}"))?;

    // Run migrations so the schema exists (no sqlx-cli needed in the image).
    if let Err(e) = sqlx::migrate!("./migrations").run(&pool).await {
        return Err(format!("migration error: {e}"));
    }

    let content = std::fs::read_to_string("backtest.json")
        .map_err(|e| format!("read backtest.json: {e} — expected in the working dir"))?;
    let file: BacktestFile =
        serde_json::from_str(&content).map_err(|e| format!("parse backtest.json: {e}"))?;

    let period = build_period(&file.config)?;
    let mode = file.config.mode.as_deref().unwrap_or("db");
    let storage = if mode.eq_ignore_ascii_case("in_memory") {
        Storage::Memory
    } else {
        Storage::Postgres
    };
    let capital = file.config.starting_capital_sgd.unwrap_or(100_000.0);
    let stock_bar_interval =
        chrono::Duration::seconds(file.config.stock_bar_interval_secs.unwrap_or(300));
    let forex_bar_interval =
        chrono::Duration::seconds(file.config.forex_bar_interval_secs.unwrap_or(60));
    let slippage_bps = file.config.slippage_bps.unwrap_or(0.0);
    let commission_model =
        CommissionModel::from_str(file.config.commission_model.as_deref().unwrap_or("Tiered"))?;
    let output_path = file
        .config
        .output_path
        .clone()
        .unwrap_or_else(|| "backtest_results.json".to_string());

    // The union of all ACTIVE strategies' contracts + their benchmarks (the
    // relative strategy fetches its benchmark during warm-up, so it must be
    // subscribed). Inactive strategies' contracts are not loaded.
    let mut subscribed: Vec<Contract> = Vec::new();
    let mut active: HashMap<String, StrategySpec> = HashMap::new();
    for (name, spec) in &file.strategies {
        if !spec.active {
            continue;
        }
        for c in &spec.contracts {
            push_unique_contract(&mut subscribed, c);
        }
        if let Some(bench) = &spec.benchmark {
            push_unique_contract(&mut subscribed, bench);
        }
        active.insert(name.clone(), spec.clone());
    }
    if active.is_empty() || subscribed.is_empty() {
        return Err(
            "no active strategies define any contracts — backtest.json must define at least one contract"
                .into(),
        );
    }
    tracing::info!(
        "backtest.json: {} strategy/strategies ({} active), {} subscribed contract/s",
        file.strategies.len(),
        active.len(),
        subscribed.len(),
    );

    let config = BacktestConfig::new(capital)
        .stock_bar_interval(stock_bar_interval)
        .forex_bar_interval(forex_bar_interval)
        .period(period)
        .slippage_bps(slippage_bps)
        .commission_model(commission_model)
        .mode(BacktestMode::from_str(mode)?)
        .contracts(subscribed)
        .output_path(&output_path)
        .fill_lag_bars(file.config.fill_lag_bars.unwrap_or(0))
        .strategies(active);

    // `run` is synchronous and owns thread-local replay state, so it goes on
    // the blocking pool; the handle lets it drive its async bridges.
    let handle = tokio::runtime::Handle::current();
    let out = tokio::task::spawn_blocking(move || run(pool, &config, None, &handle))
        .await
        .map_err(|e| format!("backtest task failed: {e}"))??;

    write_outputs(&out, &output_path, mode_label(storage), capital)?;
    Ok(())
}

/// Period from `start`/`end`, or the newest `num_bars`.
fn build_period(config: &BacktestConfigSection) -> Result<BacktestPeriod, String> {
    if let Some(n) = config.num_bars {
        return Ok(BacktestPeriod::NumBars(n));
    }
    let start = config
        .start
        .as_ref()
        .ok_or("config.start (RFC3339) or config.num_bars required")?;
    let end = config
        .end
        .as_ref()
        .ok_or("config.end (RFC3339) or config.num_bars required")?;
    Ok(BacktestPeriod::TimeRange {
        start: DateTime::parse_from_rfc3339(start)
            .map_err(|e| format!("config.start: {e}"))?
            .with_timezone(&Utc),
        end: DateTime::parse_from_rfc3339(end)
            .map_err(|e| format!("config.end: {e}"))?
            .with_timezone(&Utc),
    })
}

/// Storage label for the rollup file.
fn mode_label(storage: Storage) -> &'static str {
    match storage {
        Storage::Memory => "in_memory",
        Storage::Postgres => "db",
    }
}

/// Writes one `backtest_results_{name}.json` per strategy plus the rollup file
/// at `output_path`.
fn write_outputs(
    out: &trading_app::backtester::RunOutput,
    output_path: &str,
    mode: &str,
    starting_capital: f64,
) -> Result<(), String> {
    for (name, results) in &out.results {
        let path = format!("backtest_results_{name}.json");
        results.write_json(&path)?;
        println!(
            "=== {name} === final equity {:.2} — results in {path}",
            results.final_equity
        );
    }
    write_rollup(
        &out.results,
        &out.rollup,
        output_path,
        mode,
        starting_capital,
        out.residual,
    )?;
    println!("=== rollup === written to {output_path}");
    Ok(())
}

/// Append `entry` to `out` as a built `Contract`, skipping duplicates
/// (same stock + primary_exchange + currency).
fn push_unique_contract(out: &mut Vec<Contract>, entry: &ContractEntry) {
    let already = out.iter().any(|c| {
        c.symbol.as_str() == entry.stock.as_str()
            && c.primary_exchange.as_str() == entry.primary_exchange.as_str()
            && c.currency.as_str() == entry.currency.as_str()
    });
    if !already {
        out.push(build_contract_from_stock(
            &entry.stock,
            &entry.primary_exchange,
            &entry.currency,
        ));
    }
}
