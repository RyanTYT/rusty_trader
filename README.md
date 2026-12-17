# rusty_trader

A personal live-trading stack for Interactive Brokers (IBKR). A Rust trading bot ingests real-time bars, runs strategies, places and reconciles orders against the broker, and self-heals through IBKR's nightly restarts; around it sit a Rust Alert System (via Prometheus/Grafana & another Rust Axum Server) via Telegram Bot, a full-featured Backtester (directly with the code for live strategies), with a Python mirror with stratlab/ directory to allow for quick prototyping of strategies with LLMs, and optionally a Python LLM Knowledge Base (that suggests positions based on a personal news knowledge base).

The alerting system is mainly for monitoring the health of the docker containers, though I have plans to extend it to monitor and send alerts for drawdowns, and other similar strategy-specific key info to attach onto.

> **Scope:** run against a paper-trading account at personal scale. This is not production financial infrastructure and makes no claims about fitness for live capital.

> Some notes: most of the rust in the trading-bot IS handwritten. I only used AI to accelerate some code refactoring when refactoring to use traits/interfaces for organisation, and the sync -> async client migration. Especially with the updated design with traits, code coverage should be quite good (around 70% for all the key modules) and I have the bot running on my own personal server. If you run this and face any issues, please let me know under issues

**On this page:**

- [Quickstart (dev)](#quickstart-dev)
- [Documentation](#documentation)
- [What's in the repo](#whats-in-the-repo)
- [Architecture](#architecture)
- [Adding your own strategy](#adding-your-own-strategy)
- [Backtesting](#backtesting)
- [Tests](#tests)
- [Design notes & limits](#design-notes--limits)
- [NautilusTrader comparison](#nautilustrader-comparison)
- [Where to read next](#where-to-read-next)
- [Journal](#journal)

## Quickstart (dev)

Prerequisites: Docker with Compose v2, and an IBKR paper account. No local Rust toolchain is needed — images build inside Docker.

```sh
# 1. Clone
git clone https://github.com/RyanTYT/rusty_trader.git
cd rusty_trader

# 2. Configuration
cp .env.example .env
#   - DB_USER / DB_PW / DB_DB           database credentials (defaults: trading / change-me / trading_system)
#   - BASE_CURRENCY                     account base currency, 3-letter ISO code (default: SGD)
#   - IBKR_ACCOUNT                      your IBKR account id (required; e.g. the paper account id shown in TWS)
#   - IBC_CONFIG_PATH                   path to your IBC config.ini (default: infra/ib-gateway/IBCMacos-3.20.0/config.ini)
#   - TG_BOT_TOKEN / TG_CHAT_ID         Telegram alert bot (optional; monitoring stack only)
#   - ALERT_TOKEN                       shared secret between Alertmanager and the alert bot
#   - DB_CPUSET / TRADING_CPUSET / MONITORING_CPUSET
#                                       cpu sets per stack; defaults (0 / 1-3 / 0) fit a 4-vCPU daemon,
#                                       on 6 vCPUs use TRADING_CPUSET=1-4 and MONITORING_CPUSET=5

# IB Gateway credentials: put your IBKR paper username and password into the IBC
# config.ini selected by IBC_CONFIG_PATH (the gateway container forces --mode=paper).
# The tracked infra/ib-gateway/IBCMacos-3.20.0/config.ini is a template — copy it
# outside git and point IBC_CONFIG_PATH at the copy if you do not want it in git status.

# 3. External network shared by every stack
docker network create autotrader

# 4. Build dev images (runtime files never build; the *.build.yml overlays add build:)
docker compose --env-file .env -f compose/trading.yml -f compose/trading.build.yml build
docker compose --env-file .env -f compose/platform.yml -f compose/platform.build.yml build        # optional - for the LLM research pipeline that suggests positions with rusty_trader_front
docker compose --env-file .env -f compose/monitoring.yml -f compose/monitoring.build.yml build alert  # optional (Recommended - for tracking the health status of the docker containers via telegram)

# 5. Start
docker compose --env-file .env -f compose/trading.yml up -d      # db (TimescaleDB) + IB Gateway + trading-bot
docker compose --env-file .env -f compose/platform.yml up -d     # optional: backend, llm_service, scraper
docker compose --env-file .env -f compose/monitoring.yml up -d   # optional: prometheus, alertmanager, alert, grafana, autoheal

# Optional hotpath TUI (console profile)
docker compose --env-file .env -f compose/trading.yml --profile console up -d
```

Ports on the host: `8000` trading-bot, `3000` backend, `8001` llm_service, `4002` IB Gateway (API), `5432` TimescaleDB, `3001` Grafana, `9093` Alertmanager; `5433` is the `test-db` (`docker compose --env-file .env -f compose/tests.yml up -d test-db`). Migrations run automatically when the bot starts (`sqlx::migrate!`), so the first boot creates the schema.

`compose/README.md` covers dev builds vs prebuilt images, release tags, deployment, and rollback.

## Documentation

| What | Link |
| --- | --- |
| Design guide (mdbook) | **<https://ryantyt.github.io/rusty_trader/>** |
| API reference, live build (`init_app`, `server`, …) | <https://ryantyt.github.io/rusty_trader/reference/trading_app/> |
| API reference, replay build (feature `backtest`) | <https://ryantyt.github.io/rusty_trader/reference/trading_app_backtest/> |

Start with the guide if you want the system picture — [Architecture](https://ryantyt.github.io/rusty_trader/architecture.html), then [Code architecture](https://ryantyt.github.io/rusty_trader/code-architecture.html), then the [reading path](https://ryantyt.github.io/rusty_trader/reading-path.html). The reference is two rustdoc trees because `init_app` and the backtester are mutually exclusive: the live build excludes `backtest`, the replay build compiles it.

Both are rebuilt from `trading/trading-app/docs/` on every push to `main` by `.github/workflows/docs.yml`. To build them locally:

```sh
./trading/trading-app/docs/build.sh   # guide + both reference trees into docs/book/
./trading/trading-app/docs/serve.sh   # same, then serve on http://127.0.0.1:3000
```

## What's in the repo

| Path | What it is | Port | Docs |
| --- | --- | --- | --- |
| [`trading/trading-app/`](trading/trading-app/) | Rust core: async `ibapi`, SPMC bar rings, strategies, order engine, reconciliation, self-healing | 8000 | [`README`](trading/trading-app/README.md) · [`migrations`](trading/trading-app/migrations/README.md) |
| [`api/backend/`](api/backend/) | Rust REST API for portfolio, strategies, positions, orders, transactions, logs | 3000 | [`README`](api/backend/README.md) |
| [`ai/llm_service/`](ai/llm_service/) | Python FastAPI research pipeline: KB triage → proposal → counter-proposer | 8001 | [`README`](ai/llm_service/README.md) |
| [`ai/scraper/`](ai/scraper/) | Rust scraper: RSS + Playwright, dedupes articles, feeds `llm_service` | — | [`src`](ai/scraper/src/main.rs) |
| [`stratlab/`](stratlab/) | Python research and backtesting lab (bars, costs, metrics, engine) | — | [`README`](stratlab/README.md) |
| [`compose/`](compose/) · [`infra/`](infra/) | Docker stacks and the IB Gateway/IBC image | 4002 | [`README`](compose/README.md) |
| [`scripts/`](scripts/) | Build, release, deploy, and the IBKR data puller | — | [`data_puller`](scripts/data_puller/README.md) |

## Architecture

```mermaid
flowchart LR
    SCRAPER["scraper<br/>(Rust)"] --> ARTICLES[("scraped_articles")]
    ARTICLES --> LLM["llm_service<br/>(Python :8001)"]
    LLM --> KB[("knowledge_base")]
    LLM -->|"proposals"| API["backend<br/>(Rust :3000)"]
    KB --> API
    API -->|"targets"| TP[("trading.target_*_positions")]
    API -->|"REST"| BOT["trading-bot<br/>(Rust :8000)"]
    IBKR["IB Gateway :4002"] <-->|"async ibapi"| BOT
    BOT -->|"bars, orders,<br/>positions, fills"| DB[("TimescaleDB :5432")]
    API --> DB
```

`ibapi` is compiled with its **`async`** feature (`=6.1.0`, no defaults). Every event-waiting loop — the main bootstrap, the bar producer (`grp_prod`), the order-update stream, and the HTTP server — awaits its async IBKR stream on its own dedicated `std::thread` with a `current_thread` Tokio runtime. The strategy layer stays plain synchronous code: each strategy runs on its own OS thread with no runtime, bridged into tokio with `Handle::block_on` / `Handle::spawn`. See [Threading model](trading/trading-app/README.md#threading-model-async-ibkr-synchronous-strategies) for the details.

Inside the bot, one producer thread for all subscriptions pushes 5-second bars into one lock-free SPMC ring per `DataSubscription`; DB and strategy consumers aggregate them independently; the strategy returns a `BarUpdateOutcome`, and the order engine owns placement, FX funding, and reconciliation.

## Adding your own strategy

A strategy is one file under `trading/trading-app/src/strategy/` implementing the
[`StrategyExecutor`](trading/trading-app/src/strategy/strategy.rs) trait — that
trait is the whole contract. The lifecycle is:

1. **`init`** — resolve the contracts you trade via the provided
   `&dyn StrategyClient` and return a [`StrategyParameters`](trading/trading-app/src/strategy/mod.rs)
   (your instance plus the realtime subscriptions you need). Startup only:
   a strategy that needs a contract resolved mid-bar holds its own handle instead.
2. **`warm_up_data`** — runs once before live trading / replay; load the history
   you need and return the timestamp you are warm through. In the backtester
   the replay cursor is passed in; the backtester also preloads
   `warmup_bars_required()` extra bars so your warm-up never eats into the
   tested window.
3. **`on_bar_update`** — called for every completed 5-second bar. It must be
   synchronous and I/O-free: read your in-memory state, decide, and return a
   `BarUpdateOutcome` (see the three variants in the example).
4. **`on_fill`** — optional, only invoked when `StrategyDetails::hooks_execution`
   is set, and only after the fill's database transaction has committed.

The smallest live example is
[`manual.rs`](trading/trading-app/src/strategy/manual.rs); the file below is a
complete (if simplified) strategy in the same shape, with every field
commented:

```rust
use std::sync::Arc;

use chrono::{DateTime, Utc};
use ibapi::{
    orders::{Action, ExecutionData, ExecutionSide},
    orders::order_builder::market_order,
    prelude::{Contract, RealtimeWhatToShow, Symbol},
};
use sqlx::PgPool;

use crate::database::models::AssetType;
use crate::database::models_crud::historical_data::historical_data::HistoricalDataFullKeys;
use crate::execution::order_engine::OrderIBKR;
use crate::market_data::feed::DataSubscription;
use crate::strategy::strategy::{
    BarUpdateOutcome, StrategyBroker, StrategyClient, StrategyDetails, StrategyEnum,
    StrategyExecutor, StrategyFund,
};
use crate::strategy::StrategyParameters;

/// How many recent trading days of history warm-up guarantees.
const WARMUP_DAYS: u32 = 20;
/// 5-second bars in one regular trading day (6.5 h RTH session).
const BARS_PER_DAY: u32 = 6 * 60 * 12 + 30 * 12; // 4 680

/// Exits its position the first time a completed bar closes through the
/// configured stop. Deliberately minimal: one contract, one order per
/// decision, no scheduling.
pub struct StopGuard {
    /// The one contract this instance trades; resolved in `init`.
    contract: Contract,
    /// Stop distance as a fraction below the entry price (0.02 = 2 %).
    stop_fraction: f64,
    /// Size to flatten, set at construction.
    quantity: f64,
    // ── runtime state (kept in memory; the DB is owned by the engine) ──
    /// Filled average price of the position this strategy manages.
    entry_price: Option<f64>,
    /// Whether the strategy currently holds a position worth guarding.
    position_open: bool,
}

impl StopGuard {
    pub fn new(symbol: &str, stop_fraction: f64, quantity: f64) -> Self {
        Self {
            contract: Contract {
                symbol: Symbol::new(symbol),
                security_type: Some(ibapi::prelude::SecurityType::Stock),
                exchange: "SMART".into(),
                currency: ibapi::prelude::Currency("USD".to_string()),
                ..Default::default()
            },
            stop_fraction,
            quantity,
            entry_price: None,
            position_open: false,
        }
    }
}

#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
impl StrategyExecutor for StopGuard {
    /// Unique and stable: this string is the `trading.strategy` DB key, the
    /// metric-label prefix, and part of the OS thread name.
    fn get_name(&self) -> String {
        "stop_guard".to_string()
    }

    /// How much of the shared cash pool this strategy gets.
    fn fund_strategy(&mut self) -> StrategyFund {
        StrategyFund {
            // Tie-break among equal weights; lower runs first.
            priority: 2,
            // `false` = a fixed sleeve: keeps its book between rounds and is
            // never drained by reallocation. `true` = participates in the
            // sweep that evens out over-subscribed priority levels.
            to_reallocate: false,
            // Absolute share of the whole fund in [0, 1]; over-subscription
            // inside a priority level is rescaled automatically.
            weight: 0.10,
            // Floor below which the sleeve gets 0 instead of its weight;
            // `<= 0` can never knock the strategy out.
            min_capital: 10_000.0,
            // Currencies accepted as funding; empty accepts anything.
            cash_prefs: vec!["USD".to_string()],
        }
    }

    /// Metadata the engine reads to route fills and FX.
    fn get_strategy_details(&self) -> StrategyDetails {
        StrategyDetails::new(
            // Allocation priority; lower runs first (private field, set here).
            2,
            // Unique name; the DB key and metric prefix.
            self.get_name(),
            // `is_fx_strategy` — true only for strategies whose *targets* are
            // `CASH:` rows; a stock strategy funding in USD stays `false`.
            false,
            // `hooks_execution` — gate for `on_fill`; `true` here because the
            // ledger below needs fills.
            true,
        )
    }

    /// Startup: resolve the contract against IBKR, then hand back this
    /// instance plus the subscriptions it needs.
    async fn init(self, client: &dyn StrategyClient) -> StrategyParameters {
        let resolved = client
            .get_contract_details(&self.contract)
            .await
            .map(|details| details.contract)
            .expect("stop guard contract must resolve at startup");
        let mut me = self;
        me.contract = resolved;
        StrategyParameters {
            // The app never needs to know which contracts a strategy wants.
            strategy: StrategyEnum::StopGuard(me),
            // One ring + consumer thread is minted per subscription; keep
            // this list to what the bar logic actually reads.
            subscribed_contracts: vec![DataSubscription::new(
                me.contract.clone(),
                RealtimeWhatToShow::Trades,
            )],
        }
    }

    /// Runs once before trading / replay. Loads `WARMUP_DAYS` of history
    /// into the consolidator so indicator buffers start filled.
    async fn warm_up_data<M: StrategyBroker>(
        &mut self,
        consolidator: &Arc<M>,
        _pool: &PgPool,
        // Backtest lane only: the replay cursor at warm-up time.
        #[cfg(feature = "backtest")] bar_time: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, String> {
        consolidator
            .update_at_least_n_days_data(&self.contract, WARMUP_DAYS, true)
            .await?;
        // Report the moment the strategy is warm through: the replay cursor
        // in a backtest, "now" live.
        #[cfg(feature = "backtest")]
        return Ok(bar_time);
        #[cfg(not(feature = "backtest"))]
        return Ok(Utc::now());
    }

    /// The backtester preloads exactly this many extra 5-second bars before
    /// the replay window so the warm-up above does not consume tested bars.
    fn warmup_bars_required(&self) -> usize {
        (WARMUP_DAYS * BARS_PER_DAY) as usize
    }

    /// One completed bar for one subscribed contract. Synchronous, no I/O.
    ///
    /// The three outcomes, in plain terms:
    ///
    /// - `EmitOrders` — you already know what to do (all inputs are in
    ///   memory). The engine submits these orders and persists them.
    /// - `PendingDbQuery(vec![...])` — you need the book. Hand back the
    ///   asset types to compare and the engine computes
    ///   `target − current` for *your* strategy name and places the
    ///   difference. Use this whenever a decision depends on current
    ///   positions or cash — `on_bar_update` must not touch the DB.
    /// - `NoAction` — nothing to do for this bar; the engine moves on.
    fn on_bar_update<M: StrategyBroker>(
        &mut self,
        _contract: &Contract,
        bar: &HistoricalDataFullKeys,
        _consolidator: &Arc<M>,
        _pool: &PgPool,
    ) -> Result<BarUpdateOutcome, String> {
        // Nothing held, nothing to guard.
        if !self.position_open {
            return Ok(BarUpdateOutcome::NoAction);
        }
        // Stop level from the recorded entry price.
        let entry = self.entry_price.expect("open position implies an entry");
        let stop = entry * (1.0 - self.stop_fraction);
        // A completed close through the stop exits in full, as a single
        // market order tagged with this strategy's name.
        if bar.data.close < stop {
            let mut order = market_order(Action::Sell, self.quantity);
            order.order_ref = self.get_name();
            return Ok(BarUpdateOutcome::EmitOrders {
                place_orders: vec![OrderIBKR::new(self.contract.clone(), order, -1)],
                cancel_orders: vec![],
            });
        }
        Ok(BarUpdateOutcome::NoAction)
    }

    /// Optional fill hook (gated by `hooks_execution`), run only after the
    /// fill's DB transaction has committed. Must stay idempotent: duplicate
    /// executions are filtered upstream, but a replayed fill must not
    /// double-count.
    fn on_fill(&mut self, execution_data: ExecutionData) -> Result<(), String> {
        match execution_data.execution.side {
            ExecutionSide::Bought => {
                // Cost basis of the position we now guard.
                self.entry_price = Some(execution_data.execution.average_price);
                self.position_open = true;
            }
            ExecutionSide::Sold => {
                // Our only sale is the stop exit; reset the ledger.
                self.entry_price = None;
                self.position_open = false;
            }
        }
        Ok(())
    }
}
```

The runtime state is deliberately in-memory: a restarted process re-arms flat,
because `on_fill` only fires for fills seen while running. A production strategy
that must survive restarts rehydrates in `warm_up_data` from the DB instead.

Registering it is three edits in
[`src/strategy/strategy.rs`](trading/trading-app/src/strategy/strategy.rs):

```rust
// 1. the roster tag
pub enum StrategyTag { Manual, Unknown, StopGuard }

// 2. the dispatch arm inside StrategyTag::init
StrategyTag::StopGuard => {
    StopGuard::new("SPY", 0.02, 100.0).init(client).await
}

// 3. the type list of the internal enum (bottom of the file)
strategy_enum! { Manual(Manual), Unknown(Unknown), StopGuard(StopGuard) }
```

…plus the name in `LIVE_ROSTER` (same file): that list is the order
strategies are constructed and minted, so keep it stable once deployed.

## Backtesting

```sh
cd trading/trading-app
cargo run --bin backtest --features backtest
```

The binary reads `backtest.json` from its **working directory** (`std::fs::read_to_string("backtest.json")` in [`src/bin/backtest.rs`](trading/trading-app/src/bin/backtest.rs)) — from the command above that is `trading/trading-app/backtest.json`. It connects with `DATABASE_URL` (or `TEST_TRADING_DB_URL`), runs migrations, and needs at least one active strategy with a contract. `mode` selects the `db` lane (real TimescaleDB reads/writes) or the `in_memory` lane (no DB writes); both replay the same strategies.

Here is an annotated example. The comments are only for reading — the real file must be strict JSON (no comments, no trailing commas):

```jsonc
{
  "config": {
    // Window: start + end (RFC3339) ...
    "start": "2022-01-01T00:00:00Z",
    "end": "2025-01-01T00:00:00Z",
    // ... or the newest n bars instead ("num_bars": 50000); start/end are then ignored.
    "starting_capital_sgd": 100000.0,        // seeded evenly across the active strategies
    "mode": "in_memory",                     // "db" | "in_memory"
    "stock_bar_interval_secs": 300,          // stock/option bar width (default 300) - used only to calculate stats
    // "forex_bar_interval_secs": 60,           // FX bar width (default 60) - not used as of now, FX strategies not supported for now (stats-wise, trades and all still work 100%)
    "slippage_bps": 0.0,                     // market-order slippage in bps (default 0)
    "commission_model": "Tiered",            // IBKR Commission Model - "Tiered" (default) | "Fixed"
    "output_path": "backtest_results.json",  // results file (default)
    "fill_lag_bars": 0                       // delay fills by N of the order's own bars (default 0)
  },
  // One section per strategy, keyed by the name the binary knows.
  "noise": {
    "active": true,                          // optional; false (or omitted strategy) is not run
    "contracts": [                           // traded instruments; the union across active
      { "stock": "QQQ", "primary_exchange": "NASDAQ", "currency": "USD" }
    ],                                       // strategies is the subscribed set
    "params": { "daily_vol_threshold": 0.04 } // direct name -> value, overrides code defaults
  }
}
```

**Commission models.** `commission_model` chooses the IBKR Pro US-stock schedule charged on stock fills ([`src/backtester/helpers/fill_model.rs`](trading/trading-app/src/backtester/helpers/fill_model.rs)):

- `"Tiered"` (default) — $0.0035 per share, $0.35 minimum per order, plus regulatory fees (SEC, FINRA TAF, FINRA CAT), NSCC/DTC clearing and NYSE/FINRA pass-through.
- `"Fixed"` — $0.005 per share, $1.00 minimum per order, plus regulatory fees; exchange and clearing fees are included in the base.

Both cap the base commission at 1 % of trade value. FX conversions always use IBKR's spot-currency schedule (0.20 bp of notional, USD 2.00 minimum) regardless of this setting.

**Slippage and fill models.** `slippage_bps` applies to market orders: a buy fills at `close × (1 + bps/10⁴)`, a sell at `close × (1 − bps/10⁴)`. Limit (`LMT`) orders rest until the bar's range crosses the limit and fill at the limit price (no slippage); setting the environment variable `LIMIT_FILL=optimistic` switches every `LMT` order in the run to the gap-aware model, which fills at the open when the bar opens through the limit. A stop (`STP`) without a limit price triggers off the bar's range and fills as a market stop at the stop price; a stop-limit (`STP` with a limit price) waits one extra bar after triggering, then fills at the limit when a later bar crosses it. Partial fills are not modelled.

For research outside Rust, `stratlab` carries the bar/cost/metrics/engine library and the CLI, providing an easy interface for LLMs to work with the architecture design and test, backtest and iterate strategies.

## Tests

```sh
cd trading/trading-app

# Offline unit tests (bulk of coverage)
SQLX_OFFLINE=true cargo test --lib

# Mirrored suites: database, execution, market_data, server, init_app, schedule, helpers
cargo test --test market_data
cargo test --test server

# DB-backed suites (needs test-db; it truncates tables between tests)
TEST_DATABASE_URL=postgres://$DB_USER:$DB_PW@127.0.0.1:5433/$DB_DB \
  cargo test --test database -- --include-ignored
TEST_DATABASE_URL=postgres://$DB_USER:$DB_PW@127.0.0.1:5433/$DB_DB \
  cargo test --test execution -- --include-ignored --skip known_bug

# Backtester (feature-gated)
cargo test --test backtester --features backtest
```

`tests/database` mirrors `src/database` table-by-table plus ops/concurrency suites; `tests/execution` combines Rust tests with JSON scenario suites (order-engine outcomes, syncer passes, event handlers, FX funding). `--skip known_bug` filters tests pinned to known defects.

## Design notes & limits

- **Async `ibapi`, `current_thread` runtimes, synchronous strategies.** `ibapi` is compiled with its `async` feature (`=6.1.0`, default features off). Each event-waiting loop (main, the `grp_prod` producer, the `order_update_stream` controller, the HTTP server) owns a dedicated `std::thread` with its own `current_thread` Tokio runtime; the grouped DB consumer and each strategy run synchronous loops on their own OS threads, bridging into tokio with `Handle::block_on` / `Handle::spawn`. A wedged call on a dedicated thread cannot be cancelled and keeps that thread alive until the socket returns.
- **Strategies are private.** The repo carries the framework, the `manual`/`unknown`/`noise` examples, the public gates, and one unreferenced `src/strategy/threshold_rebalancing.rs` (not declared in `mod.rs`); the strategies I actually run aren't included.
- **Paper scale.** The paper account id is set with `IBKR_ACCOUNT` (the account base currency defaults to SGD and is set with `BASE_CURRENCY`), constants are tuned in practice, and public holidays are not modelled in the trading schedule.
- **Stringly `order_ref`.** Parked openings carry `"{strategy}:{price}"`, parsed at runtime; submitted orders carry the bare `"{strategy}"` as `order_ref`.

## NautilusTrader comparison

NautilusTrader wins on a few key aspects related to breadth, including data retrieval, and exchanges they support (mainly for crypto).

| feature | NautilusTrader | This repo |
| :--- | :---: | :---: |
| IBKR-native order flows | ❌ generic order domain | ✅ funding gate, parked orders, FX aggregation, OCA parent-child |
| Risk engine | ⚠️ generic pre-trade checks (submit rate, notional caps) | ✅ IBKR-specific (PendingDbQuery arm): funding gate, odd-lot avoidance, commission-aware flatten |
| Restart reconciliation | ⚠️ generic report generators, synthetic fills, fail-closed | ✅ boot replay over IBKR's own data, FX settlement split, nightly-restart ready |
| Backtest fidelity | ❌ simulated venue, generic maker/taker fees | ✅ same live strategy code, IBKR commissions, FX legs, slippage, brackets |
| Cash allocation | ❌ per-currency balances | ✅ allocator converts to `BASE_CURRENCY` via live FX, funds strategies |
| Order lifecycle depth | ⚠️ normalized domain model | ✅ direct IBKR paths: parking, sibling deletion, commission-aware flatten (Direct ibapi Order Types) |
| Strategy execution | ⚠️ all strategies on one node loop | ✅ one OS thread per strategy, CPU-pinned |
| Monitoring & ops | ❌ queue metrics only, no alerting (Pro sells it) | ✅ Prometheus hotpath metrics, Telegram bot, autoheal, cpusets |
| Breadth | ✅ many venues (mainly crypto), Python, community | ❌ IBKR only, single maintainer |

## Where to read next

- [`trading/trading-app/README.md`](trading/trading-app/README.md) — threading model, database/CRUD and transaction layer, execution, lifecycle, testing.
- [`trading/trading-app/migrations/README.md`](trading/trading-app/migrations/README.md) — the schema: every table, index, trigger, and retention option.
- [`compose/README.md`](compose/README.md) — stacks, ports, volumes, release/deploy/rollback.
- [`api/backend/README.md`](api/backend/README.md) — REST routes and how the UI drives strategies.
- [`stratlab/README.md`](stratlab/README.md) — research workflow, cost model, parity checks, and known gaps.

## Journal

The design memoir — reasoning, dead ends, and what I learned building this — is at **[My journey →](https://ryantyt.github.io/RTYT/journal/summer-trading-1/)**.

---

_Built by `RyanTYT`. Rust · Python · IBKR · PostgreSQL/TimescaleDB · tokio · redb · moka._
