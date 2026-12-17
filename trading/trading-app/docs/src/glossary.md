# Glossary

Terms, units and encodings used across the code and docs. When an item's doc
comment mentions a domain term, prefer the meaning here.

## Trading

- **Strategy** — code that consumes bars and produces a `BarUpdateOutcome`.
  A strategy owns one or more *sleeves* of capital.
- **Sleeve** — one independently gated sub-strategy of the fund.
  Four sleeves share one `PoolState` and one ledger.
- **Intent / outcome** — the strategy's decision for a bar:
  `EmitOrders { place_orders, cancel_orders }`, `PendingDbQuery(asset_types)`,
  or `NoAction`.
- **Target position** — what a strategy wants to hold
  (`trading.target_stock_positions`, `trading.target_option_positions`).
- **Current position** — what it actually holds
  (`trading.current_stock_positions`, `trading.current_option_positions`).
  The engine trades `target - current`.
- **Transaction** — one execution record (`stock_transactions` /
  `option_transactions`) with price, quantity, fees and signed side.
- **Open order** — a working order mirrored from IBKR
  (`open_stock_orders` / `open_option_orders`). `order_perm_id = -1` marks the
  optimistic placeholder written before IBKR acknowledges the order.
- **Parked / backed-up order** — an order held in the redb-backed `OrderStore`
  until cash or FX conditions allow placement.
- **Reconciliation** — comparing target, current and working/parked orders
  before placing; a covered target places nothing.
- **Fill / execution** — an IBKR execution event. `shares` is this fill;
  `cumulative_quantity` is the order's cumulative filled quantity.
- **Side** — `BOT` (buy) or `SLD` (sell). Any other value is treated as a sell
  (negative quantity) by the current sign rule.
- **Asset type** — `Stock`, `Option`, `ForexPair`, `CASH` or `Unknown`.
  `CASH` is a position pseudo-type, not an IBKR security type.
- **Fund / pool** — the shared capital pool. Its per-run state is
  `PoolState`; its per-sleeve share is `e_i`.
- **Ledger** — the fund's book of sleeve equity and subscription cash; armed at
  warm-up and reconciled on each slot/day.
- **Month-end reallocation** — moving each sleeve's base-currency cash row
  (`CASH:<base>`) toward the equal share on the first flush of a month.

## Market data

- **Bar** — an OHLCV interval for one contract.
- **Bucket / slot** — the fund's 5-minute flush position (`FUND_BUCKET_SPAN`);
  one ring position per bucket per session.
- **Consolidator** — aggregates IBKR real-time bars into the strategy cadence
  and publishes them.
- **Ring / SPMC ring** — single-producer, multi-consumer ring buffer
  (`spmc-ring`) used to fan bars to strategies without locks.
- **Vintage** — the snapshot of all sleeves' books/equities at a slot, used by
  the central trim.
- **Trim** — the fund's central, uniform scaling of the pooled book to the
  available budget.
- **VWAP** — volume-weighted average price; some reads request a VWAP bar.
- **Sentinel** — a bar and contract with epoch `0` nanos and price `0.0`,
  pushed once at the end of a replay so the final parked orders and queued
  settlements drain; never a real quote.

## Persistence

- **Exec** — `database::exec::Exec`, either `Pool(&PgPool)` or
  `Conn(&mut PgConnection)`; the executor seam for every query.
- **Session** — `DbTxn` (an owned `sqlx::Transaction`, auto-rollback on drop)
  or `DbDirect` (a pooled connection without `BEGIN`).
- **Table handle** — the CRUD wrapper returned by a `DbTables` accessor; it
  borrows the session and is exclusive.
- **FullKeys / PrimaryKeys / UpdateKeys** — generated key structs: the insert
  row, the addressing key, and the optional update fields.
- **Append-only table** — `logs.logs`, `trading.notifications`: identity id,
  no natural key; wrappers expose only `create`/`read_all`.
- **Optimistic row** — an open-order row written before IBKR ack, keyed by
  `(-1, order_id)`.
- **Staged commission** — a commission report buffered in
  `trading.staged_commissions`; triggers merge it into the transaction.
- **Hypertable / chunk** — TimescaleDB partitioning for historical data.
- **Batch** — `BatchDbCreator`'s COPY-into-staging + merge pipeline; `flush()`
  awaits the worker.

## Units and encodings

- **Money** — the account base currency (`BASE_CURRENCY`, default SGD) is the
  fund currency for cash rows and sizing; prices and `avg_price` are in the
  instrument's traded currency unless a field is explicitly `_sgd` (the JSON
  suffix is kept for compatibility).
- **Quantity** — signed `f64`; buys positive, sells negative. Option contracts
  are multiplied by `multiplier` (usually `100`) when computing notional.
- **Price** — per-share/per-contract `f64`; option prices are per contract unit,
  not per 100 shares.
- **Fees** — `numeric(12,6)` in the DB, `Decimal` in Rust; report fees are
  staged and applied by trigger.
- **Time** — `timestamptz` in the DB / `DateTime<Utc>` in Rust. Market-session
  logic and bar buckets use `America/New_York` (`chrono_tz::Tz`); execution
  timestamps may arrive as `"YYYYMMDD HH:MM:SS US/Eastern"`.
- **`order_ref`** — strategy name; opening/parked orders may use
  `"{strategy}:{price}"`. Comparisons of `OrderIBKR` ignore the `:price` suffix.
- **`CASH:<ccy>`** — a cash position's `stock` pseudo-symbol; its currency
  column is the account base currency (default `SGD`), not the currency the
  cash is held in.
- **`perm_id` / `order_id`** — IBKR permanent and session order ids; together
  they key an open order. `-1` marks an optimistic placeholder.
- **epsilon** — funding arithmetic treats differences below `1e-9` as zero.
