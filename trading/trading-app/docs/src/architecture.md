# Architecture

This page is the map; the module and item docs are the reference.

## Bird's-eye

```mermaid
flowchart LR
    IBKR[IBKR gateway]
    MD["market_data<br/>bars, prices"]
    OUS["order_update_stream<br/>status / open / exec"]
    SY["syncer<br/>boot replay"]
    ST["strategy<br/>outcomes"]
    SW["strategy_wrappers<br/>gates, fund"]
    EX["execution<br/>orders, fills"]
    DB[("database<br/>TimescaleDB")]
    SRV["server<br/>read-only API"]

    IBKR --> MD
    IBKR --> OUS
    IBKR --> SY
    MD --> ST
    SW -.-> ST
    ST --> EX
    OUS --> EX
    SY --> EX
    EX --> DB
    DB --> SRV
```

- `market_data` turns IBKR subscriptions into consolidated bars and prices, and
  fans them to strategies through SPMC ring buffers.
- `strategy` consumes bars and returns a `BarUpdateOutcome`: emit orders now,
  ask the engine to compute the target/current difference, or do nothing.
- `execution` translates outcomes into IBKR orders, mirrors working orders,
  applies fills, and keeps positions/transactions in sync.
- `database` is the only persistence layer; all writes go through it.
- `init_app` wires the live process. `backtester` replays history through the
  same strategy code behind the `backtest` feature.
- `server` is a read-only axum API over prices, FX, strategy values and health:
  `GET /contracts/stock`, `/strategy/capital`, `/exchange_rate`,
  `/contract/price`, `/account` (the Telegram bot's view: a live broker half —
  account id, net liquidation, total cash, the base-currency `base_cash`
  balance (`base_cash_derived` when backed out of the totals, because IBKR's
  `BASE` pseudo-currency `CashBalance` is a converted total and is never
  treated as a balance), cash per currency and IBKR positions valued in the
  account base currency (`BASE_CURRENCY`, default SGD; JSON fields keep their
  `sgd` names) — then our own per-strategy base-currency equity and hub cash, a
  `reconcile` block that merges both position books row by row on symbol +
  currency (`ok` / `mismatch` / `broker_only` / `book_only`, Σ|Δ| in the base
  currency, IBKR
  `avg_cost` kept raw), the working-order count and `book_updated_at` (the sync
  runs once at boot); a failed broker read returns `broker: null` with
  `broker_error` instead of failing the request)
  and `/check-health`.

## Layers

| Module | Responsibility | Key types |
| --- | --- | --- |
| `database` | Models, CRUD, executors, table accessors | `Exec`, `DbTxn`, `DbDirect`, `DbTables`, `CRUD`, `DbError` |
| `market_data` | Consolidation, prices, rings, consumers | `Consolidator`, `DataSubscription`, SPMC producers/consumers, `PriceSupplier` |
| `strategy` | Strategy contract, intents, fund | `Strategy`, `BarUpdateOutcome`, `StrategyDetails`, `fund` |
| `strategy_wrappers` | Gate/chain composition | `GateLogic`, `FundGate`, `PoolState` |
| `execution` | Orders, fills, sync | `OrderEngine`, `OrderIBKR`, `OrderStore`, `SyncerEngine`, `OrderUpdateStreamController` |
| `backtester` | Historical replay over the production strategy code | `run`, `BacktestClient`, `HistoricalData`, `Accounts` |
| `init_app` | Live bootstrap | configuration, strategy parameters, controllers |
| `server` | HTTP reads | axum routes, `ApplicationState` |

## Live lifecycle

1. **Bootstrap** — `init_app` reads configuration, builds the strategy roster
   and `StrategyDetails`, creates the consolidator and the database pool, then
   starts the order-update stream, the syncer and the server.
2. **Boot replay** — `SyncerEngine` replays executions, open orders and
   positions from IBKR through the same handlers used live, so the DB
   converges to the broker's view. It runs once per process start; the
   supervisor's restart path builds a fresh `init_app`, so a reconnect begins
   with another full replay — there is no periodic sync pass. Reconciliation
   is additive: it writes the *discrepancy*, never an absolute overwrite.
3. **Bars** — subscriptions feed producers; the consolidator closes bars and
   pushes them into the strategy ring; each strategy's consumer calls its
   flush/`on_bar` path on its own turn.
4. **Outcome** — a strategy returns `EmitOrders` (cancel/place now),
   `PendingDbQuery` (the engine reads target and current positions and decides)
   or `NoAction`.
5. **Orders** — `OrderEngine` writes an *optimistic* open-order row
   (`order_perm_id = -1`) before/at submission, then IBKR acknowledgements
   replace it with the real `(perm_id, order_id)` row.
6. **Fills** — the order-update stream dispatches execution, commission, open
   order and order-status events. One execution becomes one `DbTxn`: duplicate
   check → `read_for_update` of its open order → open-order update/delete +
   transaction insert + current-position and cash updates → commit. Only after
   commit does it forward the strategy hook and place parked orders.
7. **Shutdown** — controllers and the gateway are stopped; `DbTxn` rolls back
   anything uncommitted on drop.

## Execution semantics

- **Duplicate executions** are ignored by `execution_id` before any write.
- **Partial fills** keep the open-order row and persist
  `filled = max(existing, cumulative_quantity)`; the position moves by the
  execution's `shares`. A fill whose `cumulative_quantity == quantity` deletes
  the row (full fill).
- **Signs** — quantities are signed. Both transactions and positions sign from
  `side == "BOT"` (buy positive, sell negative); cash is the opposite.
- **Cash rows** are positions whose `stock` is `CASH:<currency>`; their
  quantity is the available cash in the strategy's base currency. Do not
  confuse them with instrument positions.
- **Order references** — working orders carry the bare strategy name;
  a parked/opening order may carry `strategy:price`, where `price` is the
  reference price used for funding. Reconciliation uses the order's own
  `order_ref` to find its peer working orders.
- **Reconciliation gate** — `PendingDbQuery` only places orders when the
  target/current difference is not already covered by working + parked orders.

## Persistence

- `Exec` is the single executor seam: either a borrowed pool or a borrowed
  `&mut PgConnection`. `DbTxn` owns a transaction (auto-rollback on drop);
  `DbDirect` holds a pooled connection (or acquires per statement).
- `DbTables` gives one accessor per model (`db.open_orders(&asset)`,
  `db.current_positions(&asset)`, …). Handles borrow the session and are
  exclusive.
- `CRUDTrait` implements create/read/update/delete and upsert. Two tables are
  deliberately **append-only**: `logs.logs` and `trading.notifications` have
  generated identity ids and no natural key, so their wrappers expose only
  `create`/`read_all` (misuse is a compile error).
- `trading.staged_commissions` is a merge buffer: commission reports are staged,
  and SQL triggers apply them to the transaction row (latest fee wins, only the
  applied staged ids are deleted).
- Historical market data uses TimescaleDB hypertables. Bulk backfills go through
  `BatchDbCreator`, which stages with `COPY` and merges in one transaction; call
  `flush()` to await the worker before shutdown/assertions.
- `logs.logs` is a TimescaleDB table too; it is append-only by design.

## Fund layer

The fund layer runs several sleeves against one pool:

- Each sleeve is a `SleeveExecutor` with its own gate chain; `FundGate` is the
  gate that participates in the fund.
- Fund state (`PoolState`) is **per run**. It is created lazily by
  `FundGate::new` on the constructing thread (thread-local lookup) and captured
  as an `Arc` by every gate; flush paths use the captured `Arc`, never TLS.
- The ledger lives inside the run behind an `RwLock`. It is armed once in the
  sleeve warm-up, with capital derived from the sleeves' base-currency values
  (`get_strategy_sgd_value`) and residual `0`; `e_i = capital / N`.
- Month-end reallocation moves each sleeve's base-currency cash row
  (`CASH:<base>`) toward the equal share.
  The `PoolState` interior mutability assumes the run's single-thread execution
  contract; see the `unsafe impl Sync` safety note in `fund_gate.rs`.

## Backtesting

The replay is **one loop with two storages**, not two implementations:

- `run(pool, config, bars, handle)` in `src/backtester/mod.rs` drives every pass.
- `BacktestClient` implements the broker traits (`OrderRouter`, `PriceSource`,
  `ContractBroker`, `DataBroker`, `Backtester`) over a historical dataset, its
  own order book, accounts and fill models. It is deliberately `!Send`/`!Sync`;
  the live traits were split (`SharedBroker`, `LocalOrderBroker`) so that the
  bound does not leak.
- `Storage::Memory` installs a thread-local `InMemSession`; `in_mem!` in the CRUD
  layer routes every position, target, order and transaction call to the
  per-strategy `Accounts` row stores, and Postgres is never touched.
- `Storage::Postgres` installs no session: the same loop writes through the
  normal CRUD path, so the run can be inspected with SQL.

Settlement is the one write path shared by both: `apply_execution` writes the
transaction, the instrument position and the cash leg, live handler and replay
alike. Strategies see the same `Consolidator`, the same `OrderEngine` and the
same `on_fill`; only the clock and the broker behind them change.

Details, including warm-up, fill models, funding and output, are in
[Backtesting](backtesting.md).

## Concurrency: async IBKR, synchronous strategies

- `ibapi` is compiled with its **`async`** feature (`=6.1.0`, no default
  features). Waiting on the broker (bar streams, order updates, historical
  requests) is async and runs on **`current_thread`** Tokio runtimes: no
  multi-threaded worker pool is used anywhere.
- The main runtime is **`current_thread`** (thread `main`). Bootstrap and the
  supervisor loop run on it; anything spawned from it stays on the main thread.
- Each thread that waits on an IBKR stream owns a dedicated `current_thread`
  runtime built inside its OS thread:
  - the producer (`grp_prod`) awaits its bar streams inside `block_on`;
  - the order-update controller (`order_update_stream`) opens its own 2-conn
    pool, awaits the account order stream, and awaits each handler directly
    (`on_order_update_received`) in one loop — there is no channel and no
    per-event thread;
  - the HTTP server (`Trading Bot Server`) runs axum on its own runtime.
- The strategy layer stays **plain synchronous code** on one OS thread per
  strategy (`{name}_strat`). Strategy threads own no runtime: they spin their
  ring cursors, call `on_bar_update` directly, and bridge to async work with
  `handle.block_on(...)` (e.g. `OrderEngine::handle_bar_update_outcome`,
  warm-up queries, `OrderEngine::cancel_orders`). `on_bar_update` must never
  run on a Tokio worker thread — live gives it its own OS thread, tests and
  the backtest engine drive it inside `spawn_blocking`.
- The grouped DB consumer (`*_grouped_consumer`) is also a synchronous loop on
  its own OS thread; it persists bars with fire-and-forget tasks spawned onto
  the main runtime handle (`rt_handle.spawn`).
- `helpers::cpu_affinity` pins those threads once at boot, from the process
  affinity mask (the container cpuset). The layout keeps the two control-plane
  threads together and the HTTP surface far away:

  | role | core (n = usable CPUs) |
  |------|------------------------|
  | main + `order_update_stream` | 0 |
  | `grp_prod` | 1 |
  | grouped db consumer | 2 |
  | strategy threads | `3 ..= n-2`, round-robin by name |
  | HTTP server | `n-1` |

  Below five CPUs the producer and the db consumer share a core before any
  strategy does; `log_plan` warns with the exact shares, and `pin_strategy`
  warns when two strategies land on one core. Non-Linux builds leave every
  thread unpinned.

  The compose stacks hand the process a cpuset rather than the whole VM, so
  the table's logical slots map onto those ids. `DB_CPUSET` (default 0),
  `TRADING_CPUSET` (default `1-3`) and `MONITORING_CPUSET` (default 0) are
  env vars; with the four-vCPU defaults `trading-bot` resolves to
  main=1, producer=db consumer=2, strategies=2 and HTTP=3. On six vCPUs use
  `1-4` / `5`, which gives strategies 3..4. Host-level pinning is the outer
  layer; this mapping is the inner one. A cpuset the daemon cannot satisfy
  aborts `docker compose up` before the app starts, so the process itself
  only ever sees a valid mask.
- The database pool is the only shared mutable resource across tasks; DB
  sessions are short-lived and never held across IBKR calls.
- `PoolState` is shared by the four sleeves of one run (single-thread class);
  separate backtests on separate threads get separate runs.

## Testing map

| Area | Where |
| --- | --- |
| Models, CRUD, ops, concurrency, batch | `tests/database` |
| Execution handlers, syncer, engine, FX plans | `tests/execution` + JSON |
| Consolidator, rings, consumers, prices | `tests/market_data` |
| HTTP API | `tests/server` |
| Bootstrap and strategy roster | `tests/init_app` |
| Scheduling, mappings, helpers | `tests/schedule`, `tests/exchange_mappings`, `tests/helpers` |
| Replay and output | `tests/backtester` |

Database tests are `#[ignore]` by default and require `TEST_DATABASE_URL`; they
truncate the target database on setup and teardown, so point it at a dedicated
test database and run one DB test binary at a time.
