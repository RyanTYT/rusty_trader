# Future public API (parked)

Status: **parked** (decision recorded after the test-suite work). This page is
not implemented and does not change any code. It exists so that today's
documentation uses vocabulary that survives a future extraction, instead of
being rewritten when the facade lands.

## Goal

Let people outside this repository build and run their own strategies without
opening the whole crate. The documentation boundary is the API boundary: a
small, documented public surface, everything else internal.

## Intended public surface

| Item | Role |
| --- | --- |
| `run_program(RunConfig)` | Build and run a program; owns the runtime, broker, DB and loop |
| `RunConfig` | Mode (live/backtest), account, subscriptions, broker config, DB config |
| `Strategy` | Intent-based strategy: `on_bar(&mut Context, Bar) -> Outcome` |
| `Context` | Snapshot reads, staged writes, typed custom state |
| `Outcome` | `EmitOrders { … }`, `Pending { … }`, `NoAction` |
| DTOs | `Position`, `TargetPosition`, `Transaction`, `OpenOrder`, `LogEntry`, `Notification` |
| `ProgramHandle` | Shutdown/health handle |
| `Error` | One public error enum, with `source()` chains |
| `TestHarness` | In-memory replay/DB harness for strategy authors |
| `prelude` | The types an author imports |

Deliberately **not** public: `ibapi` types, `PgPool`/`Exec`/`DbTxn`/`CRUD`,
`OrderEngine`/`SyncerEngine`/controllers, `PoolState`/gates/sleeves, ring
buffers, `init_app` internals.

## Current → future mapping

Keep today's docs phrased in terms of the right-hand column where the concept is
stable; use the left-hand name only when describing the current implementation.

| Current | Future |
| --- | --- |
| `CurrentStockPositionsFullKeys` / `CurrentOptionPositionsFullKeys` | `Position` |
| `TargetStockPositionsFullKeys` / `TargetOptionPositionsFullKeys` | `TargetPosition` |
| `StockTransactionsFullKeys` / `OptionTransactionsFullKeys` | `Transaction` |
| `OpenStockOrdersFullKeys` / `OpenOptionOrdersFullKeys` | `OpenOrder` |
| `LogsFullKeys` / `NotificationFullKeys` | `LogEntry` / `Notification` |
| `DbTables::current_positions(asset)` etc. | `Context::positions()` / `transactions()` / `open_orders()` |
| `DbTxn` + CRUD staging | `Context` staged writes, committed once per callback |
| `BarUpdateOutcome` | `Outcome` |
| `StrategyDetails` | `RunConfig` metadata |
| `OrderStore` (redb) | internal; exposed only through `Context` |
| `PoolState` | internal fund run |

## Design rules for the current docs

- Describe **contracts** (units, signs, atomicity, ordering, errors), not the
  current type syntax; a future DTO can satisfy the same contract.
- Use domain nouns — strategy, sleeve, target/current position, transaction,
  open order, cash, fill — in prose.
- Mark implementation-only mechanisms explicitly as internal (executors,
  sessions, gates, rings) so they can be hidden later without breaking the
  narrative.
- Keep examples in terms of the intended public flow (bars in, outcome out,
  reads/writes through a context), not `db.open_orders(...)` unless the example
  is explicitly about the internal DB layer.
- No `pub` widening, renames or `#[doc(hidden)]` until the facade is approved.

## Open questions (when unparked)

- Live `Strategy` is sync (`on_bar`) with an optional async slow path
  (`on_pending`) for DB/ML decisions; confirm the exact split.
- Full DB access as typed capabilities (`positions`, `transactions`,
  `open_orders`, `logs`, `notifications`) plus a typed KV custom-state store;
  an `unstable` raw-SQL escape hatch, if any.
- Broker configuration shape (`#[non_exhaustive]` enum + internal port) and
  whether non-IBKR brokers are in scope.
- Whether `TestHarness` ships as a separate crate.
