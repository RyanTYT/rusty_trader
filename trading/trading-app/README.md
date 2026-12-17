# trading-app

The Rust trading bot at the core of [rusty_trader](../../README.md). It connects to IB Gateway through the `ibapi` crate (`=6.1.0`, `async` feature), ingests real-time 5-second bars, runs strategies over consolidated bars, reconciles state against the broker, and self-heals through IBKR's nightly restarts and connection drops.

> **Navigating the monorepo:** For the backend REST API, see [`api/backend/README.md`](../../api/backend/README.md). For the LLM research pipeline, see [`ai/llm_service/README.md`](../../ai/llm_service/README.md). For the database schema, see [`migrations/README.md`](migrations/README.md).

---

## Overview

The trading-bot's threads and their interactions with the database:

```mermaid
flowchart TB
    subgraph threads["trading-bot threads"]
        IBKR["IBKR API<br/>(async ibapi)"]
        PROD("⚙ producer thread<br/>(grp_prod, all contracts)")
        RING[("SPMC ring<br/>Bar, 128, 10")]
        DBC("⚙ DB consumer")
        STRAT_NOISE("⚙ Noise strategy<br/>on_bar_update")
        STRAT_MANUAL("⚙ Manual strategy<br/>on_bar_update")
        OE["order engine"]
        ORDUP("⚙ order_update_stream")
        REDB[("redb<br/>OrderStore")]

        IBKR -->|"5s bars"| PROD
        PROD -->|"try_push"| RING
        RING --> DBC
        RING --> STRAT_NOISE
        RING --> STRAT_MANUAL
        STRAT_NOISE -->|"BarUpdateOutcome"| OE
        STRAT_MANUAL -->|"BarUpdateOutcome"| OE
        OE -->|"submit_order"| IBKR
        ORDUP -->|"4 handlers"| OE
        OE -.-> REDB
    end

    subgraph db["TimescaleDB :5432"]
        HD["market_data.historical_data"]
        TP["trading.target_positions"]
        CP["trading.current_positions"]
        OO["trading.open_orders"]
        TX["trading.transactions"]
        ST["trading.strategy"]
    end

    DBC -->|"writes bars"| HD
    STRAT_NOISE -->|"writes targets"| TP
    STRAT_MANUAL -->|"writes targets"| TP
    OE -->|"writes perm_id=-1<br/>then replaces"| OO
    OE -->|"writes fills"| TX
    OE -->|"updates positions"| CP

    style threads stroke:#dea584,stroke-width:2px
    style db stroke:#666,stroke-width:2px
    style REDB stroke:#666,stroke-width:2px
```

All DB access from synchronous threads happens via `Handle.block_on` / `Handle.spawn` — the strategy threads and the grouped DB consumer are raw `std::thread`s with no runtime of their own; their async work is dispatched onto the tokio runtime. The strategy threads and order engine also **read** from `target_positions`, `current_positions`, and `open_orders` during reconciliation (reads omitted from the diagram for clarity). See [Threading model](#threading-model-async-ibkr-synchronous-strategies) for the bridge details.

---

## Threading model: async IBKR, synchronous strategies

`ibapi` is compiled with its **`async`** feature (`=6.1.0`, default features off). Every event-waiting loop is an async function driven by its own Tokio `current_thread` runtime, on its own dedicated `std::thread`:

- **main** — the bootstrap runtime (`thread_name("main")`)
- **`grp_prod`** — the producer: awaits the async bar streams and pushes closed bars into the SPMC rings
- **`order_update_stream`** — the order-update controller: awaits the order stream and runs each handler (`open_order`, `order_status`, `execution`, `commission_report`) directly, in order, on the same thread
- **`Trading Bot Server`** — the HTTP server

There is no multi-threaded worker pool. The strategy layer stays plain synchronous code: each strategy runs on its own dedicated OS thread (named via `thread_name::strategy_thread(&name)` to fit Linux's 15-byte `comm` limit), owns no runtime, and bridges into async only when it needs to, through a captured `tokio::runtime::Handle` — `Handle::block_on` to wait on async work, `Handle::spawn` for fire-and-forget writes.

The bridge in action — `on_bar_update` is a sync `fn`; the one async hop is the order-engine outcome:

```rust
// strategy_consumer.rs — the strategy thread is a plain OS thread, not a runtime thread
let outcome = strategy.on_bar_update(&contract, &bar, &consolidator, &pool);

// ...then the outcome is run to completion on the main runtime
let outcome = handle.block_on(OrderEngine::handle_bar_update_outcome(
    pool.clone(), &client, &consolidator, outcome, &strategy_detail, &order_store_arc,
));
```

**Why strategies stay sync:**
- **No async colour propagation.** If `on_bar_update` were `async`, every I/O function it calls would need `.await` + `Send + 'static` bounds rippling through the strategy layer. Sync keeps it a plain function; only the single bridge pays the async tax.
- **Real backtraces.** A panic on a strategy thread gives a stack trace through code → ibapi → syscall. Async task panics give a waker chain that's much harder to read.
- **Simple shutdown.** `std::thread` + `is_alive: Arc<AtomicBool>` checked in the loop is dead-simple. Async cancellation is subtler — abort is async, tasks may be mid-`.await`.

**The costs:**
- **`Handle::block_on` panics** if the calling thread is already inside a Tokio runtime context. That is why strategies run on dedicated non-runtime OS threads. The same rule makes `warm_up_data` and `fund_strategies` await on the main runtime; tests drive the sync strategy code under `spawn_blocking`.
- **A blocking call inside an async task stalls that runtime.** Each event loop therefore lives on its own thread with its own `current_thread` runtime — a stuck IBKR socket cannot stall the HTTP server or another loop.

```mermaid
flowchart TB
    subgraph current["current_thread runtimes — one per dedicated OS thread"]
        MAIN["main<br/>tokio_main + DB log layer"]
        PROD["⚙ grp_prod producer<br/>awaits async bar streams"]
        ORDUP["⚙ order_update_stream<br/>awaits stream + handlers directly"]
        AXUM["⚙ Trading Bot Server<br/>axum HTTP :8000"]
    end

    subgraph threads["dedicated std::threads — synchronous loops, no runtime"]
        RING[("SPMC ring<br/>Bar, 128, 10")]
        DBC["⚙ grouped DB consumer"]
        STRAT["⚙ strategy thread<br/>hot spin → on_bar_update"]
    end

    PROD -->|"try_push"| RING
    RING --> DBC
    RING --> STRAT
    DBC -.->|"Handle.spawn"| MAIN
    STRAT -.->|"Handle.block_on"| MAIN
```

---

## Database & CRUD methods

Every query runs on an explicit executor. Two session types implement `DbConn`:

- **`DbDirect`** — `DbDirect::connect(&pool)` for statement-at-a-time work (a connection is checked out per statement). `DbDirect::hold(&pool).await` keeps one `PoolConnection` for a longer sequence. No transaction, no isolation.
- **`DbTxn`** — `DbTxn::begin(&pool).await?` owns a `sqlx::Transaction`. Everything is atomic until `commit()`; dropping it rolls back.

`DbTables` (blanket-implemented for every `DbConn`) is the table registry: `db.open_orders(&asset)`, `db.stock_transactions()`, `db.historical_data(&asset)`, and so on. Each accessor returns a CRUD handle borrowing that session's executor, so a handle cannot outlive its session.

```rust
use trading_app::database::{db::DbDirect, tables::DbTables};

let mut db = DbDirect::connect(&pool);
let mut orders = db.open_orders(&asset_type);
let working = orders.read_all().await?;
```

Atomic multi-table writes are the core pattern of the execution handlers:

```rust
use trading_app::database::db::DbTxn;

let mut db = DbTxn::begin(&pool).await?;
db.open_orders(&asset).delete(&pk).await?;
db.stock_transactions().create(&transaction).await?;
db.current_positions(&asset).update_positions_additive(cp_pk, cp_uk).await?;
db.commit().await?;
```

Reads inside the transaction see its own writes; any failed statement drops `db` and rolls the group back.

Key sets still come from `Option`-ness. The four derives generate the insert shape, the identity, and the nullable SET targets:

```rust
// database/models.rs:422 — Option-ness determines key-set membership
#[derive(
    Debug, PartialEq, Clone, Serialize, Deserialize,
    ExtractFullKeys,      // all fields, Option<T> unwrapped → insert shape
    ExtractPrimaryKeys,   // non-Option fields only → WHERE-clause identity
    ExtractUpdateKeys,    // only Option<T> fields, kept as Option → nullable SET targets
    DeriveInsertable, FromRow,
)]
pub struct OpenStockOrders {
    pub order_perm_id: i32,            // non-Option → primary key
    pub order_id: i32,                 // non-Option → primary key
    pub strategy: Option<String>,      // Option → nullable SET target
    pub stock: Option<String>,
    pub primary_exchange: Option<String>,
    pub currency: Option<String>,
    pub time: Option<DateTime<Utc>>,
    pub quantity: Option<f64>,
    pub parent_order_id: Option<i32>,
    pub executions: Option<Vec<String>>,
    pub filled: Option<f64>,
}
```

`DeriveInsertable` generates column lists and `bind_*` helpers; `opt_column_names()` is runtime-dynamic, so `update()` emits SQL containing only the columns actually set.

`CRUD<'a, FK, PK, UK>` holds the table name plus `Exec<'a>` and provides the seven operations. Two delegation macros layer on top: `implement_all_crud_methods!` for concrete table wrappers, `implement_crud_trait_for_interface!` for the stock/option interface enums. A wrapper is just:

```rust
pub struct OpenStockOrdersCRUD<'a> {
    crud: CRUD<'a, OpenStockOrdersFullKeys, OpenStockOrdersPrimaryKeys, OpenStockOrdersUpdateKeys>,
}
```

Interface enums (`OpenOrdersCRUD`, `CurrentPositionsCRUD`, `TransactionsCRUD`, `TargetPositionsCRUD`, `HistoricalDataCRUD`) dispatch on `AssetType` via `from_exec(asset_type, exec)`, collapsing seven asset-type variants into two storage shapes (futures/CFD/forex/cash share the stock schema). A key-variant mismatch returns `DbError::KeyVariantMismatch` rather than writing to the wrong table.

Bulk insert is a separate high-throughput tier: a background task batches rows, dedupes by primary key (last write wins), binary-`COPY`s into a staging table, then merges with `INSERT ... ON CONFLICT DO UPDATE`. `BatchDbCreator::flush().await` drains the channel, waits for the final merge, and returns; `Drop` only signals shutdown, so call `flush()` when the data must be visible.

For the full table schema (columns, types, triggers), see [`migrations/README.md`](migrations/README.md).

## Execution

`OrderEngine` is stateless — an empty namespace struct whose entry points are `async fn`s taking `pool: PgPool` by value plus a `&Weak<T>` broker handle; `Client` and `OrderStore` are threaded in as method args, so it owns no IBKR lifecycle.

The key pattern: **optimistic order rows**. `place_order` writes a DB row keyed by `perm_id = -1` (a sentinel) *before* IBKR confirms, then returns the `order_id` immediately:

```rust
// execution/order_engine.rs — generic over the order router; returns before IBKR confirms
pub async fn place_order<T: OrderRouter>(
    pool: PgPool,
    weak_client: &Weak<T>,
    order_ibkr: OrderIBKR,
) -> i32 {
    let client = weak_client.upgrade().expect("Client died when trying to place order");
    let order_id = client.place_local_order(&order_ibkr);
    if order_id == -1 {
        return -1;
    }

    let asset_type = AssetType::from_str(&order_ibkr.contract.security_type);
    let pk = OpenOrdersPrimaryKeys::new(&asset_type, -1, order_id);   // sentinel
    let uk = OpenOrdersUpdateKeys::new(&asset_type, &order_ibkr.contract, &order_ibkr.order);
    tokio::spawn(async move {                                        // optimistic row
        let mut db = DbDirect::connect(&pool);
        if let Err(e) = db.open_orders(&asset_type).create_or_update(&pk, &uk).await {
            tracing::error!("optimistic open order failed: {e:?}");
        }
    });
    order_id
}
```

The real `OpenOrder::submitted` event later deletes the `-1` placeholder and inserts the real row. Crash-recovery-safe; the race window is mitigated by defensive double-deletes on cancel.

Other execution subsystems:
- **Positional parent attachment.** `references_parent_order: i32` is a positional index into the input `Vec` (`-1` = none, `>=0` = parent's position). O(1) parent-ID resolution — brittle to reordering.
- **Reconciliation.** `handle_bar_update_outcome` dispatches `BarUpdateOutcome`: `EmitOrders` → submit immediately; `PendingDbQuery` → load target-vs-current-vs-open-orders (from Postgres *and* redb), compute FX attachments, then cancel-all / cancel-and-replace / place-the-delta.
- **FX attachments are pure.** `get_required_fx_attachments` is an associated function (no `&self`) that consumes three `HashMap`s by value — no I/O. Greedy shortfall satisfaction.
- **redb `OrderStore`.** An embedded ACID KV store (postcard-serialized) backing orders that can't yet be submitted because their FX precondition hasn't settled. Keeps IBKR-unknown orders out of the `OpenOrders` table while surviving crashes.
- **Order-update stream.** One OS thread (`order_update_stream`) with its own `current_thread` runtime. It opens a private two-connection pool, awaits `feed.order_updates()`, and calls the four handlers (`open_order`, `order_status`, `execution`, `commission_report`) directly, in order, on that thread — no channel, no per-event thread. A `static AtomicUsize` + `compare_exchange` enforces singleton.
- **Boot-time reconciliation.** `SyncerEngine` runs once per process start (a reconnect is a full restart by the supervisor): executions (reuses the live handler over a 10s-bounded subscription), open orders, and positions (per-currency FX via `account_updates` `CashBalance`).

```mermaid
flowchart LR
    PLACE["place_order<br/>(async fn)"] --> SPAWN["tokio::spawn"]
    SPAWN --> SENTINEL["DB row<br/>perm_id = -1"]
    SPAWN --> SUBMIT["IBKR submit_order"]
    SUBMIT --> EVENT["OpenOrder::submitted<br/>(order-update stream)"]
    EVENT --> DELETE["delete -1 row"]
    DELETE --> INSERT["insert real perm_id"]

    REDB["redb OrderStore<br/>(FX-blocked orders)"]
    REDB -.->|"FX settles"| INSERT

    style PLACE stroke:#dea584,stroke-width:2px
    style REDB stroke:#666,stroke-width:2px
```

---

## Strategy

The `StrategyExecutor` trait is object-free: strategies are dispatched statically through the generated enum, so the trait only needs `Send + Sync`:

```rust
// strategy/strategy.rs — the trait
#[cfg_attr(feature = "backtest", async_trait::async_trait(?Send))]
#[cfg_attr(not(feature = "backtest"), async_trait::async_trait)]
pub trait StrategyExecutor: Send + Sync {
    fn get_name(&self) -> String;
    async fn init(self, client: &dyn StrategyClient) -> StrategyParameters;
    fn get_strategy_details(&self) -> StrategyDetails;
    fn on_bar_update<M: StrategyBroker>(
        &mut self,
        contract: &Contract,
        bar: &HistoricalDataFullKeys,
        consolidator: &Arc<M>,
        pool: &PgPool,
    ) -> Result<BarUpdateOutcome, String>;
    async fn warm_up_data<M: StrategyBroker>(
        &mut self,
        consolidator: &Arc<M>,
        pool: &PgPool,
        #[cfg(feature = "backtest")] bar_time: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, String>;
    fn warmup_bars_required(&self) -> usize;
}
```

Adding a strategy is an implementation of the trait, one line in the macro invocation, one tag in `StrategyTag`, and one entry in `LIVE_ROSTER`:

```rust
// strategy/strategy.rs — the roster enum
strategy_enum! {
    Noise(Noise),
    Manual(Manual),
    Unknown(Unknown)
}
```

The strategy → execution contract is a two-path enum:

```rust
// strategy/strategy.rs:14
pub enum BarUpdateOutcome {
    EmitOrders(Vec<OrderIBKR>),      // fast path — submit immediately
    PendingDbQuery(Vec<AssetType>),  // "I wrote target positions; reconcile me"
    NoAction,                        // no action for this bar tick
}
```

Other strategy infrastructure:
- **Rolling statistics.** Nine pure rolling-stat structs (`RollingMax/Min/Sum/Std/ZScore/RankPct/EwmMean/Roc/Mean`), `Decimal`-internal for lossless finance math with an f64 façade. `EwmMean` implements pandas' `adjust=False` EWMA with O(1) `replace_last`. `RollingRankPct` uses a `BTreeMap<OrderedFloat, usize>` multiset for sub-linear percentile queries.
- **`proportional_integer_reduce`** solves the indivisible-shares problem: real-valued proportional scaling always under-spends (sum of floors ≤ floor of the sum); this function greedily reduces the number of shares to just below the limit.

```mermaid
flowchart TB
    BAR["on_bar_update<br/>(sync)"] --> OUTCOME{{"BarUpdateOutcome"}}
    OUTCOME -->|"EmitOrders"| SUBMIT["submit immediately<br/>(no DB read)"]
    OUTCOME -->|"PendingDbQuery"| LOAD["load target vs current vs open<br/>(Postgres + redb)"]
    OUTCOME -->|"NoAction"| SKIP["return"]
    LOAD --> FX["compute FX attachments<br/>(pure, no I/O)"]
    FX --> RECONCILE["cancel-all / cancel-replace / place-delta"]

    style BAR stroke:#dea584,stroke-width:2px
    style OUTCOME stroke:#dea584,stroke-width:2px
```

---

## Scheduling & pure helpers

A clean three-tier model, separated by purity:

- **Tier 1 (pure) — broker availability.** `IbkrRegion` / `IbkrStateService`: knows only the weekly maintenance window (Fri 23:00 → Sat 03:00 ET). Pure chrono arithmetic; no I/O.
- **Tier 2 (orchestrator) — `run_program`.** Consumes Tier 1 to gate the outer loop; owns the `tokio::select!` over sleep-to-broker-down / connection alerts / SIGTERM / SIGINT.
- **Tier 3 (per-contract) — `IbkrContractScheduler`.** Parses IBKR `liquid_hours`/`trading_hours` strings into a `BTreeMap<NaiveDate, Option<TradingHours>>`, imputes missing days, and checks *yesterday's* schedule first to catch sessions spanning midnight.

The subtlest helper is `HashContract` — custom `Hash` on a normalized subset, bare `impl Eq` backed by derived raw `PartialEq`:
- Notably, this design is not as good as I would like it and am thinking of phasing this out soon

```rust
// helpers/contract.rs:16
#[derive(Debug, Clone, PartialEq)]
pub struct HashContract {
    pub contract: Contract,
}

impl Hash for HashContract {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.contract.primary_exchange.as_str().trim().hash(state);  // trimmed
        self.contract.symbol.as_str().hash(state);
        self.contract.currency.as_str().hash(state);
        self.contract.security_type.to_string().hash(state);
        if self.contract.security_type == SecurityType::Option {
            self.contract.right.hash(state);
            self.contract.last_trade_date_or_contract_month.hash(state);
            ordered_float::OrderedFloat(self.contract.strike).hash(state);
            self.contract.multiplier.hash(state);
        }
    }
}

impl Eq for HashContract {}  // relies on derived PartialEq (raw, no trim)
```

`sync_timeout` is a legacy std-only timeout helper (spawn OS thread + `mpsc` + `recv_timeout`), kept for tests and re-exported for compatibility. Production code bounds IBKR `async` futures with `tokio::time::timeout` instead.

---

## Lifecycle & self-healing

`run_program` is the outer restart loop. `AppReturnState` is a typed algebra of every way an iteration can end:

```rust
// schedule/program_scheduler.rs:45
pub enum AppReturnState {
    BrokerDown,
    InitAppErr(String),
    NoBrokerSchedule(String),
    UnstableConnMktHours,
    UnstableConnOutsideHours(DateTime<Tz>),
    UnstableConnBrokenPipe,
    UnstableConnAPAC,
    SigintTerminalSignal,
    SigtermTerminalSignal,
}
```

Only the two signal variants are terminal — every other state `continue`s the loop, re-booting the entire IBKR stack:

```rust
// schedule/program_scheduler.rs:210 — the restart loop
app_return_state.log_state();
if app_return_state.is_terminal_state() {
    break 'outer;  // only Sigint/Sigterm
}
// implicit continue → fresh with_gateway_retry → fresh init_app
```

The `tokio::select!` inside the loop:

```rust
// schedule/program_scheduler.rs:152
tokio::select! {
    _ = sleep_until(&next_unavailable_utc) => {
        return AppReturnState::BrokerDown;
    }
    Some(connection_alert) = interrupt_rcx.recv() => {
        // → UnstableConnMktHours / OutsideHours / BrokenPipe / APAC / AutoRestarting
    }
    _ = sigterm.recv() => return AppReturnState::SigtermTerminalSignal,
    _ = sigint.recv() => return AppReturnState::SigintTerminalSignal,
}
```

**Log-stream-as-control-plane.** `IbConnectionLayer` is a `tracing` `Layer` that inspects every ERROR/WARN event's message for IBKR error codes (`1100`/`1102` stale, `111` refused, `Broken pipe`, `timed out waiting for next bar`). It runs a state machine that consults pure datetime predicates (`is_autorestart`, `is_apac_reset_now`, `is_any_open`) to classify the outage and emit `ConnectionAlert`s. Powerful but fragile — an ibapi string reformat silently breaks detection.

**Structural `IBGateway` lifecycle safety.** `IBGateway` is intentionally non-constructible externally — private fields, no `pub fn new()`:

```rust
// ibc.rs:22
pub struct IBGateway {
    child: Child,        // private
    shut_down: bool,     // private
}

// The only public entry points — borrow, never hand out ownership:
pub async fn with_gateway<F, Fut, T>(log_file: &str, f: F) -> Result<T, String>
where
    F: FnOnce(&IBGateway) -> Fut,
    Fut: Future<Output = T>,
```

`with_gateway` / `with_gateway_retry` own both halves (start → use → shutdown) in one place. There is no code path that returns an owned `IBGateway` to the caller, so it's structurally impossible to obtain one and forget to shut it down.

**`test_internals` test seam.** Source functions stay `pub(crate)`; a cfg-gated module re-exports `pub` wrappers:

```rust
// lib.rs:14
#[cfg(any(test, feature = "test-utils"))]
pub mod test_internals {
    pub use crate::helpers::contract::{HashContract, LocalContractTypes};
    pub use crate::ibc::IBGateway;
    // ...
    pub fn build_contract_from_stock(
        stock: &String,
        primary_exchange: &String,
        currency: &String,
    ) -> ibapi::contracts::Contract {
        crate::helpers::contract::build_contract_from_stock(stock, primary_exchange, currency)
    }
}
```

A self-dev-dependency (`trading-app = { path = ".", features = ["test-utils"] }`) makes `tests/` binaries auto-build with the feature. Zero prod-code impact.

```mermaid
stateDiagram-v2
    [*] --> Running
    Running --> BrokerDown: maintenance window
    Running --> InitAppErr: init failure
    Running --> UnstableConnMktHours: connection alert
    Running --> UnstableConnOutsideHours: connection alert
    Running --> UnstableConnBrokenPipe: broken pipe
    Running --> UnstableConnAPAC: APAC reset
    BrokerDown --> Running: fresh with_gateway_retry
    InitAppErr --> Running: fresh with_gateway_retry
    UnstableConnMktHours --> Running: fresh with_gateway_retry
    UnstableConnOutsideHours --> Running: fresh with_gateway_retry
    UnstableConnBrokenPipe --> Running: fresh with_gateway_retry
    UnstableConnAPAC --> Running: fresh with_gateway_retry
    Running --> [*]: SIGINT / SIGTERM
```

---

## Testing

Tests live under `tests/`, mirroring `src/`: one binary per domain, shared helpers in `tests/common/`. There is no live-IBKR requirement — brokers are faked at the trait boundary.

| Suite | Needs | Command |
|---|---|---|
| `--lib` | nothing (offline) | `SQLX_OFFLINE=true cargo test --lib` |
| `database` | PostgreSQL test DB | `TEST_DATABASE_URL=… cargo test --test database -- --include-ignored` |
| `execution` | PostgreSQL; fake IBKR | `TEST_DATABASE_URL=… cargo test --test execution -- --include-ignored --skip known_bug` |
| `market_data`, `server`, `init_app`, `schedule`, `helpers` | mostly offline | `cargo test --test <suite>` |
| `backtester` | `backtest` feature | `cargo test --test backtester --features backtest` |

- `database` mirrors `src/database`: a shared `crud_suite!` runs every table under both `DbDirect` and `DbTxn`, plus ops queries, concurrency/atomicity, and batch flush.
- `execution` combines Rust tests with JSON scenario suites (order-engine outcomes, syncer passes, event handlers, FX funding); `--skip known_bug` omits cases pinned to documented defects.
- DB suites truncate all test tables at setup and teardown — point `TEST_DATABASE_URL` at a dedicated database.

## Extending it

### Add a strategy

1. Implement `StrategyExecutor` for a new struct (only `Send + Sync` is required; `Ord` is no longer part of the trait).
2. Add one line to the `strategy_enum!` invocation in `strategy/strategy.rs`: `NewVariant(NewStruct)`.
3. Add a `StrategyTag` variant, an `init` arm in `StrategyTag::init` (`strategy/strategy.rs`) that builds the struct and awaits `StrategyExecutor::init(self, client)`, and an entry in `LIVE_ROSTER` (its position sets ring-mint order).
4. Implement `init` to resolve your contracts through `client` and return the `StrategyParameters` (the `DataSubscription` list and the rest).

That's the entire wiring — the macro generates the enum variant, the `Hash`-by-name, and the static delegation impl. Strategies are dispatched statically (no `dyn`).

### Add a table

1. Define the model struct in `database/models.rs` with the four key-set derives (`ExtractFullKeys + ExtractPrimaryKeys + ExtractUpdateKeys + DeriveInsertable`) and `FromRow`.
2. Create the table in a new migration under [`migrations/`](migrations/README.md).
3. Add a per-table CRUD leaf in `database/models_crud/` — a thin wrapper around `CRUD<'a, …FullKeys, …PrimaryKeys, …UpdateKeys>` with `new(exec)` and the `implement_all_crud_methods!` macro.
4. Add an accessor for it on `DbTables` in `database/tables.rs`.
5. If it follows the stock/option duality, add a variant to the relevant interface enum (`OpenOrdersCRUD`, etc.) and its parallel key enums.

### Use the test seam

Add `#[cfg(any(test, feature = "test-utils"))]` to keep source items `pub(crate)` in prod but reachable from `tests/` via `trading_app::test_internals::…`. The `test-utils` cargo feature + self-dev-dependency auto-enables it for `cargo test`.

---

## Thoughts

If you've been following since the beginning, you might remember a trading-app-old service that was the legacy Python Build. Firstly, that was really badly built as I didn't fully understand async runtimes back then, nor did I understand locks, and many other things I learnt along the way. Python is nice for quick and easy, but gets really bad and annoying to follow after significant code buildup (i.e. it offers ease in trade for significant technical debt). I initially pursued the Rust version only because I wanted the static typing, and wanted to learn Rust, but it's taught me more than a few things along the way, and this current architecture would certainly be significantly more laborious to implement in Python now - using a multi-threaded async runtime alongside kernel threads (which would have flown right over my head back then).

Anyway, locks are lame and annoying but is something you reach for when you start learning Rust from scratch. After a while though, you realise most of the time locks like Mutexes just introduce unnecessary complexity as well as overhead - most of the time, locks aren't fully necessary; use a lock-free data structure or create one yourself instead (though arguably atomic operations use hardware locks so you never really do stray too far away from locks).

The actual strategies remain private while I test and refine them.

---

_Built by `RyanTYT`. Rust · IBKR · PostgreSQL/TimescaleDB · tokio · redb · moka._
