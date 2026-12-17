# Backtesting

The backtester replays historical bars through the production strategy code with
a simulated broker. There is exactly **one** replay loop; the storage mode
decides where the rows go.

## One loop, two storages

`src/backtester/mod.rs::run(pool, config, bars, handle)` is the entry point — both
the `backtest` binary and `local_backtest` call it, and it returns a `RunOutput`
with one `BacktestResults` per strategy plus the rollup curve.

`BacktestConfig::mode` selects `Storage`:

| Storage | Reads and writes | Good for |
|---|---|---|
| `Memory` | The thread-local replay session's accounts; nothing touches Postgres | Fast iteration, parameter sweeps |
| `Postgres` | The normal CRUD path against TimescaleDB | Realism, inspection with SQL |

Both modes run the same stages, in this order:

1. build the strategy roster from the config, name-sorted;
2. load the bars (`TimeRange` or `NumBars`), trim to the configured end;
3. open the per-run `OrderStore` (`{output_path}.orders.redb`) for parked orders;
4. construct the `BacktestClient` over the bars;
5. begin the run (`BacktestSession`): wipe and seed the database in `Postgres`
   mode, install the thread-local account session in `Memory` mode;
6. build the `Consolidator` (`new_for_backtest`) and the `OrderEngine`;
7. register the contracts, fund the strategies, install the session calendar;
8. warm every strategy at the window start, then seek the dataset to the first
   replayed slot;
9. run the slot loop;
10. snapshot the equity curve, compute the results, write the JSON, end the run.

The strategy sees no difference between modes: bars arrive through
`on_bar_update`, outcomes go through the same `handle_bar_update_outcome`, and
fills come back through `on_fill`.

## The client

`BacktestClient` (`src/backtester/client/client.rs`) is the run's broker. It
implements `OrderRouter`, `PriceSource`, `ContractBroker`, `DataBroker` and
`Backtester`, and owns:

- the dataset (`HistoricalData`) and its clock — `now()`, `get_next_bars()`,
  `seek_from()`, `warm_up()`;
- the accounts registry (`Accounts`), one row store per strategy;
- the order book with its id counter, the OCA book, the pending-fill queue and
  the persisted `OrderStore` for orders that cannot be funded yet;
- the FX map and the per-contract "latest close" cache used by fill models.

It is deliberately **not** `Send` or `Sync`: the replay is single-threaded, and
`RefCell`/`Cell` keep the hot path allocation-free. The broker traits were split
so that this does not infect the live code: `DataBroker` dropped its
`Send + Sync` bounds, and `SharedBroker` (live) / `LocalOrderBroker` (backtest)
mark the places that need them.

## Accounts and interception

`Accounts` is a map of strategy name to `Account`. An `Account` is a plain row
store — four tables (current positions, target positions, open orders,
transactions) in the shapes of their SQL counterparts — with **no methods**; the
CRUD handles (`MemCurrentPositions`, `MemOpenOrders`, …) implement the same
`*Ops` traits the SQL handles do.

The switch is the thread-local session. `run` installs an `InMemSession` on its
own OS thread; `in_mem!` in `src/database/crud.rs` checks for it at the top of
every intercepted CRUD method and routes the call there. Strategies and the
order engine are unchanged: they still call `create_or_update`,
`get_pos_by_strat`, `update_positions_additive` and friends.

Two consequences are worth stating:

- the memory row is written by the same call that would write the SQL row, so
  the two modes cannot drift in *what* is written, only in *where*;
- writes that happen inside a `DbTxn` must also be expressible as memory rows.
  Settlement (`apply_execution`) is the single fill writer for this reason: the
  live handler and the replay both go through it.

## Warm-up and the clock

Warm-up is the bars **before** the first replayed slot, never a slice of the
replay itself. `run` calls `client.begin_warm_up()`, then each strategy's
`warm_up_data`, then `end_warm_up()` and `seek_from(boundary)`.

During warm-up the dataset's clock is pinned to the warm window and the client
refuses to fill: warm-up exists to prime indicators and gate state, not to trade.
The fund pool's gates are switched off explicitly (`PoolState::set_warming`)
because the warm replay drives the same chain with a fabricated flush — see
[Known bugs](known_bugs.md#warm-up-replay-poisoned-the-fund-ledger).

Funding happens **before** warm-up, so a warm flush would otherwise see funded
accounts; the guard is not about capital, it is about the pool book.

## Orders, fills, settlement

Orders reach the client through `OrderRouter::place_local_order` and are
`OrderIBKR` values (contract + order + reference to the parent order).

- **Ids** come from the client's counter. Execution ids are `bt-{order_id}`, so
  re-runs dedupe identically.
- **Parking**: a buy in a currency with no cash is parked in the run's
  `OrderStore` and released when the funding FX leg settles.
- **OCA**: orders share the client's OCA book; when one fills, its siblings are
  cancelled.
- **Fills**: `fill_model_for_order` picks a model from the order type. Market and
  `MIDPRICE` fill at the bar close (plus slippage bps), limits need the bar to
  cross, stops trigger off the range, and `fill_lag_bars` delays the booking by
  N slots. FX pairs settle immediately at the client's rate, because the replay
  has no FX tape.
- **Settlement**: `settle_fill` charges the commission model, writes the
  transaction, the instrument position and the `CASH:<ccy>` leg through
  `apply_execution`, and queues the execution for the strategy hook.

Flipping a position produces two batches in one bar (close, then open); the
backtest build nets same-contract, same-action batches so one bar books one fill
per contract.

## Funding and FX

`fund_strategies` runs before the loop. It reads the fund value through
`StrategyBroker::get_fund_value`, then converts each strategy's share into its
trading currency by submitting real FX orders through the order engine — the
same path as live, minus the polling. In the replay the client settles those
orders at its FX map rate and releases the parked buys immediately.

The map is `default_fx_map()` unless the dataset contains `FX:` contracts. A
parquet without an FX series therefore runs at a **frozen** rate (~1.2713
USD/SGD); that is a property of the input, not of the engine.

Forex commissions follow IBKR's spot schedule: 0.20 basis points of trade value,
USD 2.00 minimum per order, charged to the base-currency cash row
(`CASH:<base>`) in both modes.

## Output

Each pass writes `backtest_results_{strategy}.json` with the equity curve and
the summary stats (final equity, total P&L, return, max drawdown, win rate,
Sharpe, Sortino, trade counts), plus a rollup file with the pooled curve and the
residual. The rollup's equity is the sum of the sleeves' base-currency values; the residual
is reported separately and is not part of the curve.

P&L is signed correctly for shorts: a sell that closes a long realises
`(price − cost) × closed`; a buy that closes a short realises
`(cost − price) × closed`; an opening sell's fees are carried until the closing
buy.

## Running it

```sh
cd trading/trading-app
cargo run --release --bin local_backtest -- path/to/config.json
```

The JSON `config` section holds the period (`start`/`end` RFC3339 or `num_bars`),
capital, mode (`in_memory`/`postgres`), bar interval, slippage, commission model,
fill lag and an optional parquet `bars_path`; the per-strategy sections hold
`active`, `contracts` and `params`. Every active strategy shares one market
pass and one client, with the capital seeded evenly across them.

`local_backtest` replays a parquet file (private tree only); `backtest` reads the
database instead.

## Determinism

- Strategies are visited in name-sorted order.
- Every map iteration that decides behaviour is sorted (in-memory state
  snapshot, reconcile targets, the strategy's own signal tables).
- Warm-up is positioned at the configured window start, so the warm feed is
  exactly the bars before the first replayed slot.
- `BacktestClient::now()` advances only on a slot boundary.

The same config and the same parquet produce the same curve, which is what makes
the frozen regression baselines meaningful.

## Limits

- Fills are decided from bar OHLC, not from the tape; intrabar ordering is
  approximated and optimistic fills are explicitly labelled as such.
- A parquet without `FX:` bars pins the conversion rate; results from such a run
  are comparable to each other, not to a run with a live FX series.
- Option fills in the simulator are written as stock transaction rows
  (documented limitation); the live path is multi-asset correct.
- The two modes are not bit-identical in cash timing (the `Postgres` lane books
  each funding order as it settles, the `Memory` lane converts on the first
  foreign purchase) but they agree on the replay curve and on the trade set.
