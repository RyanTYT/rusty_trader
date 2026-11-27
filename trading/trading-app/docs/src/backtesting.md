# Backtesting

The backtester exists so that a strategy can be replayed against history without
touching the broker, while still going through the same strategy code, the same
order engine seams, and (optionally) the same database.

## Two lanes

`BacktestMode` selects how persistence is handled:

| Lane | Reads/writes | Good for |
|---|---|---|
| `InMemory` | Thread-local position/transaction state; nothing touches Postgres | Fast iteration, many parameter sweeps |
| `Db` | Normal CRUD against TimescaleDB | Realistic reconciliation, inspection with SQL |

Both lanes share the clock, the price oracle, the fill models and the output
code. The strategy sees no difference: bars arrive through the same
`on_bar_update`, outcomes go through the same `handle_bar_update_outcome`, fills
come back through the same `on_fill` when hooks are enabled.

## Wiring

`BacktestContext::build` swaps the live dependencies:

- **Clock** — a `BacktestClock` that publishes the current bar time; readers are
  lock-free.
- **Oracle** — a `PriceSupplier` over the loaded bars, with a fixed FX map and a
  per-contract cache. There is no live price path in replay.
- **Broker** — `BacktestBroker` implements `OrderSubmitter`: it allocates ids,
  parks orders that cannot fill on the current bar, and settles fills.
- **Consolidator** — `new_for_backtest`, which bypasses memoisation so every read
  hits the oracle.

Determinism rules: the replay window is positioned at the start of the requested
range (not `warmup_bars` earlier), because an inclusive `read_last_n` would
otherwise swallow the first replay bars. Bars are selected by `TimeRange`;
missing data triggers an offline load path (IBKR first, then Alpaca for stock
gaps) rather than failing the run.

## Fills

`FillOutcome` is computed per slot from the bar and the order:

- market orders fill at the bar close (with optional slippage bps);
- limit orders fill if the bar crosses the limit;
- stop and stop-limit orders trigger off the bar range;
- a configurable `fill_lag_bars` delays settlement, modelling a real round trip.

Commission models mirror IBKR's fixed and tiered schedules. Cash is converted to
SGD through the oracle's FX map (identity for SGD, IDEALPRO pair otherwise),
with a warning and a 1.0 fallback if the rate is missing.

Settlement writes what a live fill writes: a transaction row, an additive
instrument position, and a `CASH:SGD` leg; a synthetic `ExecutionData` report is
produced so post-commit consumers see the same shape as live.

## Output

The run produces an equity curve, per-trade P&L, and a JSON result file. P&L is
signed correctly for shorts: a sell that closes a long realises
`(price − cost) × closed`; a buy that closes a short realises
`(cost − price) × closed`; an opening sell's fees are carried until the closing
buy. This was a bug for a long time — the original code assumed longs.

Multi-strategy runs share one market pass and give each strategy its own account
seeded with `starting_capital_sgd / n`; the rollup excludes residual cash.

## Running it

```sh
cd trading/trading-app
cargo run --bin backtest --features backtest
```

The binary reads `backtest.json` from the working directory. Its `config` section
holds the period (`start`/`end` RFC3339 or `num_bars`), capital, mode
(`db`/`in_memory`), bar intervals, slippage, commission model and fill lag; the
per-strategy sections hold active flags, contracts and parameters. The schema is
documented at the top of `src/bin/backtest.rs`.

`local_backtest` (private tree only) replays local parquet files instead of the
database and drives the same simulation directly.

## Limits

- Fills are decided from bar OHLC, not from the tape; intrabar ordering is
  approximated and optimistic fills are explicitly labelled as such.
- Known defects are pinned by tests: `transpose` returns an empty matrix when the
  first contract has no bars and panics on a later empty contract; a published
  close of exactly `0.0` collides with the unpublished sentinel; an epoch-zero
  clock value falls back to wall-clock time.
- Option fills in the simulator are written as stock transaction rows
  (documented limitation); the live path is multi-asset correct.
- The two lanes are not bit-identical: `Db` settles at the current bar close
  through the real CRUD path, `InMemory` mutates thread-local state.
