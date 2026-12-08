# Code architecture

[Architecture](architecture.md) is the system view — what runs, in what order.
This page is the code view: which layers exist, which traits join them, and why
the seating is what it is.

## The foundation: client traits

Every effect the crate has on the outside world goes through a small set of
**client traits** in `src/broker/`. They are the bottom of the dependency graph:
nothing under them knows about strategies, orders or databases.

| Trait              | What it gives                                | Who consumes it                        |
| ------------------ | -------------------------------------------- | -------------------------------------- |
| `PriceSource`      | snapshot price, raw historical bars          | `Consolidator`, `PriceSupplier` impls  |
| `ContractBroker`   | validated contract, contract details         | `Consolidator`, contract scheduler     |
| `MarketDataFeed`   | a live bar stream, re-subscribing when stale | `MarketDataHandler`, strategy consumer |
| `OrderFeed`        | the account-wide order/execution stream      | order-update controller                |
| `PositionsTracker` | broker-side positions                        | `SyncerEngine`                         |
| `OrderRouter`      | place, cancel, order ids                     | `OrderEngine`, allocator               |
| `DataBroker`       | `PriceSource + ContractBroker + Clone`       | `Consolidator<B>`                      |
| `Backtester`       | replay-only cursor (`get_next_bars`)         | `run()`                                |

Three objects implement them, and nothing else does:

```text
live    Arc<Client>          src/broker/*
replay  Arc<BacktestClient>  src/backtester/broker/*
tests   Arc<FakeClient>      tests/common/fake_client.rs
```

Some traits carry a marker so the live-only bounds do not leak into replay code:

-   `SharedBroker` — `DataBroker + Send + Sync + 'static` live, plain
    `DataBroker` under `backtest`.
-   `LocalOrderBroker` — `OrderRouter + Send + Sync + 'static` live, plain
    `OrderRouter` under `backtest`.

The replay client is single-threaded by construction (`RefCell`/`Cell`), which is
why those markers exist at all. See [Backtesting](backtesting.md).

## What is built on top

```mermaid
flowchart LR
    C["Client<br/>PriceSource · ContractBroker · MarketDataFeed<br/>OrderFeed · PositionsTracker · OrderRouter"]
    CON["Consolidator<br/>prices, contracts, FX, strategy values"]
    ENG["OrderEngine<br/>targets, orders, fills"]
    S["Strategy"]

    C -->|"PriceSource + ContractBroker"| CON
    C -->|"OrderRouter"| ENG
    CON -->|"PriceSupplier"| S
    CON -.->|"prices (Weak)"| ENG
    S -->|"BarUpdateOutcome"| ENG
```

The same three clients implement all of it — `Arc<Client>` live,
`Arc<BacktestClient>` replay, `Arc<FakeClient>` tests — so the box labelled
*Client* is one role with three implementations, not a fourth layer.

**Consolidator.** The read facade. It owns the price cache, the FX cache and the
contract-details memo, and implements `PriceSupplier`, `ContractBroker` and
`GetStrategyValue` on top of `B`. The scheduler parameter (`S:
ContractScheduler`) is the seam that fetches contract details ahead of time;
the live one drives the IBKR request queue, the fake one answers immediately.

**OrderEngine.** The write facade. `handle_bar_update_outcome<R: LocalOrderBroker, M: PriceSupplier>(pool: PgPool, weak_client: &Weak<R>, consolidator: &Weak<M>, outcome, …)`
takes the pool, the _order_ client and the _price_ source as separate handles.
It reads targets and positions through the CRUD traits, computes the diff,
places through `R`, and writes the optimistic order row. Fills never go through
it: they arrive as executions and settle through `apply_execution`.

Because `R` and `M` are independent parameters, the two clients **can be the
same object or different ones**:

-   live and backtesting pass the same `Arc` twice;
-   a test can pass a recording fake as `R` and a fixed-price fake as `M`;
-   a future split (e.g. a read-only market-data process) only needs to implement
    the traits it is handed.

Notably, because of these traits, if one were to want to source data from Alpaca while
placing orders in IBKR for example, this is perfectly possible just by having the Alpaca client
implement the traits and feed that client to Consolidator while using the original IBKR client
for OrderEngine.

**Strategies.** `StrategyExecutor::on_bar_update<M: StrategyBroker>` and
`on_fill` receive that broker. They never hold a pool, a client or a clock.
In live the broker is the consolidator; in replay it is the same consolidator
type bound to the replay client, with CRUD intercepted. Nothing in
`src/strategy/` changes between the two.

## Database layer

Persistence is orthogonal to the client traits: it is reached through the `*Ops`
traits, not through a client.

```text
models.rs        row/key/enum types, derived by crud_models
   │
models_crud/     one wrapper per table + AssetType dispatch enums
   │             implement_all_crud_methods! / implement_crud_trait_for_interface!
   ▼
crud.rs          CRUD<K>: one generic statement engine, generic over Exec
   │
exec.rs          Exec = pool or &mut PgConnection
db.rs            DbTxn (transaction) | DbDirect (pool / held connection)
```

-   **Rows and keys.** `#[derive(ExtractPrimaryKeys, ExtractFullKeys)]` from the
    `crud_models` crate generates `XPrimaryKeys` (the fields marked `pri_`) and
    `XFullKeys`, plus the `Insertable` impl that the statement engine reads.
-   **One engine.** `CRUD` assembles SQL at runtime: required columns are always
    bound, optional columns only when `Some`. That is what makes `update` partial
    and lets identity columns be omitted on insert.
-   **Two sessions.** `DbTxn` is an atomic unit (auto-rollback on drop);
    `DbDirect` is pool-backed or holds one connection. `DbTables` is
    blanket-implemented for both and gives one accessor per table.
-   **Wrappers and macros.** `models_crud` wraps each table and dispatches stock /
    option / forex through enums; two macros generate the eight operations so a
    new table is a model + a one-line macro call.
-   **Interception.** Each `*Ops` impl starts with `in_mem!`, which, when a replay
    session is installed, serves the call from the session's `Accounts` instead.
    The SQL path is untouched, so live and `Storage::Postgres` replay execute the
    same statements.

Transactions, append-only tables, the commission merge buffer and the batched
bar writer are described in [CRUD and macros](crud-and-macros.md).

## Backtester as a third implementation

`src/backtester/` simply mocks a `BacktestClient` as shown below and intercepts the DB calls,
allowing identical recreation of the code flow as live:

| Piece            | Role                                                                                                                 |
| ---------------- | -------------------------------------------------------------------------------------------------------------------- |
| `BacktestClient` | `PriceSource`, `ContractBroker`, `OrderRouter`, `DataBroker`, `Backtester`, accounts, order book, fill models, clock |
| `HistoricalData` | the bar grid and its cursor (`now`, `next_bars`, `warm_up`, `seek_from`)                                             |
| `Accounts`       | per-strategy row stores served through `in_mem!`                                                                     |
| `run()`          | the single loop: strategies → client → consolidator → engine → settle                                                |

Module order inside `src/backtester/`: `config` → `client` → `broker` →
`session` → `helpers` → `run`. The same order is used in the rustdoc.

## Why this shape

-   **One seam per effect.** Prices, contracts, streams, orders and positions each
    have exactly one trait, so a test fakes the effect, not the layer.
-   **No core trait is faked.** A single `FakeClient` implements every client trait. Then,
    `GetStrategyValue`, `PriceSupplier` and the `*Ops` traits are exercised through
    it.
-   **Three lanes, one code path.** Live, in-memory backtests and DB-reliant backtests differ
    in the object behind the traits and in whether `in_mem!` short-circuits, not in
    the actual code flow.
-   **The backtest client is allowed to be `!Send`.** The markers keep that
    optimisation local instead of forcing `Mutex`es through the hot path.
