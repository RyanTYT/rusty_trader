# CRUD and macros

This is the machinery between Rust and the tables described in
[Database Schema](database-schema.md): how a row type becomes a table handle,
how sessions scope a transaction, and how the backtester reuses the whole layer
in memory.

## The generated surface

Every table has one struct with three key shapes:

-   `*FullKeys` — every column, as stored.
-   `*PrimaryKeys` — the columns that identify a row.
-   `*UpdateKeys` — the columns a caller may change.

The shapes are derived from the full struct by three **derive proc-macros** in
`crud_models`, which re-exports them from
[`crud_insertable`](reference/crud_insertable/index.html) and
[`crud_insertable_macro`](reference/crud_insertable_macro/index.html)
(`ExtractFullKeys`, `ExtractPrimaryKeys`, `ExtractUpdateKeys`), so a column can
never drift between the insert image and the key. The same derive produces the
SQL column list, which is why `SELECT *` and `INSERT` stay in step.

On top of those types sit two macro families:

-   `implement_all_crud_methods!` generates the table wrapper and its inherent
    methods: `create`, `read`, `read_all`, `update`, `create_or_update`,
    `delete`, `read_last`, plus the `CRUDTrait` impl. It also accepts an optional
    in-memory accessor (see [The backtest lane](#the-backtest-lane)).
-   `implement_crud_trait_for_interface!` generates the `AssetType`-dispatching
    interface enums (e.g. `CurrentPositionsOps`) that forward to the stock or
    option wrapper.

The dispatch is runtime: a key whose variant does not match the table returns
`DbError::KeyVariantMismatch` rather than writing to the wrong place.

## Sessions

There are two executors, with a strong type system constraint for compile-time accuracy:

-   **`DbDirect`** — pool-backed.
    -   `connect(&pool)` acquires per statement: use this when you are only making one call in isolation
    -   `hold(&pool).await` keeps one pooled connection for a sequence: use this when you are making successive DB calls sequentially
-   **`DbTxn`** — owns a `sqlx::Transaction`. Reads see the transaction's own
    writes; `commit()` consumes it; dropping it rolls back.
    -   Use this when you need to ensure the multiple DB operations are atomic

Both implement `DbConn::exec()`, which yields an `Exec<'_>` (a borrowed pool or a
borrowed `&mut PgConnection`).

`DbTables` is blanket-implemented for every `DbConn` and exposes one accessor per table:

```rust
let mut db = DbTxn::begin(&pool).await?;
db.open_orders(asset).delete(&pk).await?;
db.stock_transactions().create(&transaction).await?;
db.current_positions(asset).update_positions_additive(cp_pk, cp_uk).await?;
db.commit().await?;
```

Each accessor returns a CRUD handle that borrows the session. A handle cannot
outlive the transaction that produced it, and two handles from the same session
cannot be held at once — the borrow checker enforces sequential use.

`CRUD<'a, FK, PK, UK>` holds the table name and the executor and implements the
seven operations once. The table-specific parts are the row type and its keys.

## Append-only tables

`logs.logs` and `trading.notifications` have identity ids and no natural key.
Their wrappers expose only `create` and `read_all`; there is no update path to
get wrong. (`logs.logs` is also a hypertable, which makes `ON CONFLICT` on a
non-unique key impossible anyway.)

## Bulk inserts

When a lot of data needs to be inserted at once, bulk insert operations for the historical_data table is available.
Historical backfills do not use row-by-row CRUD. `BatchDbCreator`:

1. Batches rows from a channel (200,000 rows or 1 s, whichever first).
2. Dedupes by primary key with last-write-wins (reverse iteration).
3. Binary-`COPY`s into a randomly named staging table.
4. Merges with `INSERT … ON CONFLICT DO UPDATE` in one transaction.
5. On shutdown, drains any already-sent rows before the final flush.

`flush().await` signals the worker, waits for the merge. 

NOTE: `Drop` only signals; it cannot await.

## The backtest lane

The CRUD layer has a second destination. When a backtest run installs an
`InMemSession` on its thread, `in_mem!` routes every current-position,
target-position, open-order and transaction call to the run's `Accounts`
registry instead of Postgres:

```rust
// crud.rs, one line per guarded operation
in_mem!(
    session.client().accounts().current_positions(asset),
    CurrentPositionsOps::get_pos_by_strat(&mem, strategy).await
);
```

-   `Accounts` maps a strategy name to an `Account`;
-   an `Account` is a plain row store — `RwLock`ed maps of the same row types the
    tables use, no methods, no business logic;
-   the `Mem*` handles implement the same `*Ops` traits as the SQL handles, so
    `get_pos_by_strat`, `get_target_pos_diff_by_strat`,
    `update_positions_additive` and friends mean the same thing in both lanes.

The SQL-only details are reproduced deliberately, not approximated: the additive
average-price rules (weighted on add, unchanged on reduce, incoming price on a
flip) and the target diff (a full outer join of current and target rows,
`qty_diff = target − current`) are written out in the memory handles and covered
by tests.

Writes reach this lane through `apply_execution`, the single fill writer shared
by the live handler and the replay: transaction, instrument position and cash
leg in one call. Nothing in the replay writes positions directly.

In `Storage::Postgres` mode no session is installed, so the same loop writes real
rows and the run can be inspected with SQL afterwards; the run's tables are wiped
at the start and the end.

## Triggers

-   `last_updated` triggers stamp position and staged-commission rows on update.
-   Staged commissions are merged by three triggers. The apply path uses a
    data-modifying CTE that updates `fees` and deletes only the staging rows it
    applied.
-   The fill-versus-commission race is closed by an execution-id lock:
    `pg_advisory_xact_lock(hashtextextended(NEW.execution_id, 0))` is taken in the
    `BEFORE INSERT` trigger on `stock_transactions`/`option_transactions` and again
    at the top of `try_apply_commission_to_transaction`. `SELECT … FOR UPDATE`
    alone cannot see a row that another transaction has inserted but not committed,
    so the fill and its commission could both find nothing and neither would ever
    apply; the advisory lock serialises them on the execution id instead.
    **Latest report wins.** See [Commissions](execution.md#commissions) for the
    explanation.

## Lessons baked into the schema

-   **`ON CONFLICT` checks NOT NULL before resolving the conflict.** A partial
    `UpdateKeys` cannot upsert a row that has other NOT NULL columns; historical
    tables need a complete insert image.
-   **Column order matters with `query_as!` + `SELECT *`.** `stock_transactions`
    orders columns differently from the struct fields; the macro maps positionally,
    which once decoded `fees` (numeric) as `quantity` (f64) and panicked. Use
    explicit column lists.
-   **Hypertables and `ON CONFLICT DO NOTHING`** (without a target) are fine; a
    targeted conflict clause still requires the unique index to exist and the insert
    image to satisfy NOT NULL.

## Drawbacks

-   Every concept costs two tables and a runtime dispatch; a wrong `AssetType` is a
    runtime error, not a compile error.
-   CRUD handles are exclusive, so code that genuinely needs two tables interleaved
    must sequence the calls or drop to raw SQL on the session.
-   `DbDirect` pays a pool checkout per statement; `hold` avoids it but risks
    holding a connection across slow work.
-   The generated wrappers cannot express joins, so the interesting queries are
    hand-written SQL — tested, but outside the macro's safety net.
