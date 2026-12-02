# Database schema

PostgreSQL with the TimescaleDB extension. One squashed baseline migration
(`migrations/20250729035729_init.sql`) creates the whole schema: tables and
indexes, trigger functions, then hypertables. Deprecated objects were deleted
rather than carried forward (`daily_ohlcv`, `daily_volatility`, and three unused
strategy tables).

How the schema is *driven* from Rust — key derivation, sessions, macros, bulk
loads — is in [CRUD and macros](crud-and-macros.md). This page is only the
shape of the data.

## Diagram

Click the diagram to expand it.

```mermaid
erDiagram
    strategy ||--o{ current_stock_positions : owns
    strategy ||--o{ current_option_positions : owns
    strategy ||--o{ target_stock_positions : targets
    strategy ||--o{ target_option_positions : targets
    strategy ||--o{ open_stock_orders : works
    strategy ||--o{ open_option_orders : works
    strategy ||--o{ stock_transactions : fills
    strategy ||--o{ option_transactions : fills
    strategy ||--o{ cancelled_orders : cancels

    stock_transactions ||--o| staged_commissions : "fees"
    option_transactions ||--o| staged_commissions : "fees"

    strategy {
        text strategy PK
    }
    current_stock_positions {
        text stock PK
        text primary_exchange PK
        text currency PK
        text strategy PK
        numeric quantity
        numeric avg_price
    }
    current_option_positions {
        text stock PK
        text primary_exchange PK
        text currency PK
        date expiry PK
        numeric strike PK
        text option_type PK
        text strategy PK
    }
    target_stock_positions {
        text stock PK
        text primary_exchange PK
        text currency PK
        text strategy PK
        numeric quantity
        numeric avg_price
    }
    target_option_positions {
        text stock PK
        date expiry PK
        numeric strike PK
        text option_type PK
        text strategy PK
    }
    open_stock_orders {
        int order_perm_id PK
        int order_id PK
        text strategy
        text stock
        numeric quantity
        numeric filled
    }
    open_option_orders {
        int order_perm_id PK
        int order_id PK
        text strategy
        text stock
        date expiry
        numeric strike
    }
    stock_transactions {
        text execution_id PK
        text strategy
        text stock
        text currency
        numeric price
        numeric quantity
        numeric fees
    }
    option_transactions {
        text execution_id PK
        text strategy
        text stock
        date expiry
        numeric strike
        numeric fees
    }
    staged_commissions {
        text execution_id PK
        numeric commission
    }
    cancelled_orders {
        bigint id PK
        text strategy
        int order_id
    }
    notifications {
        bigint id PK
        text message
    }
    historical_data {
        text stock PK
        text primary_exchange PK
        text currency PK
        timestamptz time PK
        numeric close
    }
    historical_options_data {
        text stock PK
        date expiry PK
        numeric strike PK
        timestamptz time PK
    }
    historical_forex_data {
        text pair PK
        timestamptz time PK
        numeric close
    }
    logs_logs {
        bigint id PK
        timestamptz at
        text message
    }
```

## Tables

| Schema | Tables |
| --- | --- |
| `trading` | `strategy`, `notifications`, `current_stock_positions`, `current_option_positions`, `target_stock_positions`, `target_option_positions`, `open_stock_orders`, `open_option_orders`, `stock_transactions`, `option_transactions`, `staged_commissions` |
| `market_data` | `historical_data`, `historical_options_data`, `historical_forex_data` |
| `logs` | `logs`, `cancelled_orders` |

## Identity keys

| Table | Primary key |
| --- | --- |
| `strategy` | `strategy` |
| `current_*_positions` | instrument + `strategy` |
| `target_*_positions` | instrument + `strategy` |
| `open_*_orders` | `(order_perm_id, order_id)` — no strategy |
| `*_transactions` | `execution_id` — no strategy |
| `staged_commissions` | `execution_id` |

Stock identity is `(stock, primary_exchange, currency)`. Options add
`expiry, strike, multiplier, option_type`. Futures, CFDs, forex and cash reuse
the stock shape.

## Stock/option duality

The split is physical, not virtual: an option's identity is strictly larger than
a stock's, so each concept has two tables and the application dispatches on
`AssetType` at runtime. That keeps indexes tight and lets option rows carry
their extra columns without nullable columns on the stock side.

## Cash rows

Cash is a position, not a column: rows whose `stock` is `CASH:<currency>` hold
the strategy's available cash in that currency. Their `quantity` is the amount
and `avg_price` is `1.0` for the base currency. Treating cash as a position is
what lets funding, settlement and valuation use one code path.

## Relationships

`trading.strategy` is the reference table. Positions, targets, open orders,
transactions and cancelled orders carry a foreign key to it, which is why a test
must seed a strategy row before inserting anything else.

## Hypertables

`market_data.historical_data*` and `logs.logs` are TimescaleDB hypertables
partitioned on time. Bar rows are keyed by instrument + time, which is also the
upsert conflict target for backfills.

## Append-only tables

`logs.logs` and `trading.notifications` have generated identity ids and no
natural key. They are append-only by design; the wrappers expose only `create`
and `read_all`, so misuse is a compile error rather than a runtime ambiguity.

## The replay lane

The same tables are written by the backtester in `Storage::Postgres` mode (wiped
at the start and end of a run). In `Storage::Memory` mode nothing reaches
Postgres: the CRUD layer is intercepted and served from per-strategy in-memory
row stores of the same types. See [CRUD and macros](crud-and-macros.md) for the
interception and [Backtesting](backtesting.md) for the run modes.
