# Testing

The test suite was rebuilt around one rule: **assert the contract at the seam and
the final database state — never the network.** Everything else follows from it.

## Layout

Tests mirror `src/`:

```text
tests/
├── common/            TestDb, tag(), SessionKind, scenario codecs
├── database/          models_crud/*, concurrency, batch
├── execution/         engine, syncer, handlers, FX plans + JSON cases
├── market_data/       consolidator, producers, consumers, traits
├── server/            HTTP types, query parsing, lifecycle
├── init_app/          roster and strategy map
├── schedule/          contract + broker schedulers
├── helpers/           pure helpers
├── backtester/        replay loop, client, accounts, dataset
└── exchange_mappings.rs
```

There are no `#[cfg(test)]` modules inside `src` for behaviour — unit tests live
in the mirrored tree so production files stay production files.

## The database harness

`TestDb::setup()` reads `TEST_DATABASE_URL`, opens a five-connection pool, and
truncates **all sixteen tables** at setup and teardown. Truncation runs on a
dedicated thread with its own current-thread runtime and a 5 s statement timeout
so it also works while a test is panicking. `tag(prefix)` produces unique keys
from the process id and an atomic counter.

`TestSession` wraps either a `DbDirect` or a `DbTxn`, and implements `DbConn`, so
the same test body runs against both session kinds:

```rust
for kind in [SessionKind::Direct, SessionKind::Txn] {
    let mut s = TestSession::new(&db.pool, kind).await;
    // ...
    s.finish().await;   // commits only for Txn
}
```

## The generic CRUD suite

`crud_suite!` expands nine tests per table, each looping both session kinds:

| Test | What it pins |
|---|---|
| `create_read_delete` | round-trip and key identity |
| `create_or_ignore_is_idempotent` | second insert changes nothing |
| `create_or_update_upserts` | conflict updates the row |
| `update_is_partial` | only `Some` columns are SET |
| `update_missing_returns_zero` | `Ok(0)`, no error |
| `all_none_update_returns_zero` | the empty-SET guard |
| `read_all_contains_created_rows` | visibility |
| `read_for_update_returns_row` | locking read |
| `missing_reads_and_deletes_are_ok` | `None`/`Ok(0)` |

A table provides a fixture module (`fk`, `pk`, `pk_other`, `uk`, `uk_none`,
`conflicting`, `check`, `check_updated`, `matches`, optional `setup`) and calls
`crud_suite!(accessor, fixture)`. Seventeen tables use it; historical tables pass
a complete `uk_full` because a partial upsert cannot satisfy their NOT NULL
columns (the `ON CONFLICT` rule from [Database schema](database-schema.md)).

On top of that sit per-function suites: open orders, transactions, current
positions, target positions, historical data, batch operations, and a
concurrency suite.

## Concurrency as a first-class test

`tests/database/models_crud/concurrency.rs` pins the invariants the transactions
exist for:

- two inserts with the same primary key — exactly one wins;
- an uncommitted write is invisible, and becomes visible on commit;
- a rollback discards every write in the group;
- `read_for_update` blocks until the writer commits, then sees the new value;
- a plain `DbDirect` read is **not** blocked by a row lock;
- a cross-table transaction (open order + transaction + position) commits all or
  nothing.

The execution suite adds the event-order race: an execution and its commission
applied concurrently for the same id must leave exactly one transaction, one
applied fee and one position move.

## Seams and fakes

The engine talks to traits, and every one of them has a fake:

| Trait | Role | Live | Backtest |
|---|---|---|---|
| `OrderRouter` | submit/cancel orders | `Client` | `BacktestClient` |
| `PriceSource` | current price of a contract | `Client` | `BacktestClient` |
| `ContractBroker` | validate/describe a contract | `Consolidator` | `BacktestClient` |
| `DataBroker` | historical bars, session ends | `Client` | `BacktestClient` |
| `PositionsTracker` | stream executions, orders, account updates | `Client` | — |

`tests/common/fake_client.rs::FakeClient` implements all of them with one state
object: queue bars, executions, orders and account updates, then assert what the
engine submitted. `FakeConsolidator` wraps it for the `PriceSupplier` seam (which
takes a three-argument `get_current_price`), and `FakeScheduler` stands in for
the contract scheduler. The rule is one fake per seam, not per test: `FakeClient`
is the single implementation, and core-engine traits such as `GetStrategyValue`
are never faked.

The backtest client is the third implementation of the same traits, which is what
keeps the replay honest: a trait change breaks either the fake, the client or
both, before it can quietly change a strategy's view of the world.

## JSON scenario suites

Behavioural cases are declarative. A JSON file next to its Rust runner holds
`cases`; each case seeds the database, supplies broker streams and bar outcomes,
optionally repeats a pass (idempotency), then compares **whole tables** against
the expected dump.

```json
{
  "name": "partial_fill_updates_the_open_order",
  "seed": { "strategies": ["manual"], "open_orders": [ ... ] },
  "streams": { "executions": [ { "execution": { "shares": 4, "cumulative_quantity": 8 } } ] },
  "expect": { "transactions": [ ... ], "open_orders": [ ... ], "positions": [ ... ] }
}
```

Shared codecs live in `tests/common/scenario`: `FromJson`/`ToJson` are implemented
on the domain types themselves, `JsonError` carries a JSON path, and `read.rs`
dumps tables in a stable order with `normalize`/`round6`. Runners poll
`wait_for_tables` (25 ms up to 3 s) because handlers spawn their writes, then call
`assert_exact`.

There are 76 cases: syncer 21, order-engine outcomes 17, event handlers 17, FX
plans 11, order status 4, open orders 6. Cases tagged `known_bug` are skipped by
the runner and mirrored by an ignored Rust test, so a defect is executable
documentation rather than a comment.

## Running

```sh
cd trading/trading-app

SQLX_OFFLINE=true cargo test --lib
cargo test --test market_data
cargo test --test server

TEST_DATABASE_URL=postgres://user:pw@127.0.0.1:5433/testdb \
  cargo test --test database -- --include-ignored
TEST_DATABASE_URL=… cargo test --test execution -- --include-ignored --skip known_bug
cargo test --test backtester --features backtest
```

### The container bed

`compose/tests.yml` runs the whole matrix against a real gateway and a throwaway
Timescale instance:

```sh
docker compose --env-file .env -f compose/tests.yml build test-trading-bot
IBAPI_TEST_ACCOUNT=DU1234567 docker compose --env-file .env \
  -f compose/tests.yml run --rm test-trading-bot
```

`Dockerfile.test` compiles every test target — the lib unit tests included —
(debuginfo off, so the image stays small), flattens the executables into
`/app/bin`, and builds the
`backtester` suite a second time with `--features backtest` as
`backtester_backtest` — the replay stack is feature-gated, so the default build
of that target has no tests. `test-entrypoint.sh` boots Xvfb + IBC, waits for the
gateway login, applies the migrations, truncates the ledger and then runs the
binaries under `--include-ignored --test-threads=1`, with `ibapi_compat` last so
the cheap suites fail fast. `TEST_BINARIES=all` (the default) means every binary
in the image; name a subset to narrow it.

One test is skipped by the entrypoint: the `exchange_mappings` ARC X marker, a
documented consumer defect (`#[ignore]` carries the reason). The scenario
goldens were realigned with the post-6.1 engine — bare strategy on submitted
orders, `{strategy}:{price}` only for parked orders, canonical order ids — so
they run in the bed.

Two operational rules learned the hard way:

- **Never run two DB test binaries at once.** Their truncations deadlock
  (`40P01`) against each other's row locks.
- **The test database is destroyed on every test.** Point `TEST_DATABASE_URL` at
  a dedicated database, never the trading one.

## Drawbacks

- DB suites need real PostgreSQL and are `#[ignore]` by default, so CI must opt
  in explicitly.
- The JSON runner is sequential; genuine races are Rust tests instead.
- Fakes can drift from IBKR's actual quirks (the commission trigger is the one
  place where SQL semantics, not the fake, define behaviour).
- `known_bug` markers can outlive the bug; two already did.
