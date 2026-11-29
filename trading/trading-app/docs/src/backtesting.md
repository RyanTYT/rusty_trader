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
- **Client** — `BacktestClient` implements `OrderRouter`, `PriceSource`,
  `ContractBroker` and `DataBroker`: it allocates ids, parks orders that cannot
  fill on the current bar, and settles fills. It is the single broker-facing
  object of a run; the order engine and consolidator pass through to it.
- **Consolidator** — `new_for_backtest`, which bypasses memoisation so every read
  hits the oracle.

Determinism rules: the replay window is positioned at the start of the requested
range (not `warmup_bars` earlier), because an inclusive `read_last_n` would
otherwise swallow the first replay bars. Bars are selected by `TimeRange`;
missing data triggers an offline load path (IBKR first, then Alpaca for stock
gaps) rather than failing the run.

## Fills

`FillModel` decides a fill per slot from the bar and the order, returning
`FillEval::Fill { price }` or `FillEval::Rest`:

- market orders fill at the bar close (with optional slippage bps);
- limit orders fill if the bar crosses the limit;
- stop and stop-limit orders trigger off the bar range;
- a configurable `fill_lag_bars` delays settlement, modelling a real round trip.

`fill_model_for` picks the model from the order type (`LMT`, `STP`); orders with
no price gate (market, `MIDPRICE`) fall back to a market fill. Forex bars never
fill as stock-like instruments.

Commission models mirror IBKR's fixed and tiered schedules. Cash is converted to
SGD through the oracle's FX map (identity for SGD, IDEALPRO pair otherwise),
with a warning and a 1.0 fallback if the rate is missing.

Settlement writes what a live fill writes: a transaction row, an additive
instrument position, and a `CASH:SGD` leg; a synthetic `ExecutionData` report is
produced so post-commit consumers see the same shape as live.

## FX funding in the DB lane

Live parks a buy until the FX conversion that pays for it fills: the engine
writes the buy into the backed-up-order store, submits the FX root order, and
releases the buy when `CASH:<ccy>` is credited.

The DB lane keeps that shape, with one deliberate exception: the replayed FX
router has no FX bars, so `BacktestClient` settles a `ForexPair` order
**immediately on submission** at the client's FX map rate (`default_fx_map`, or
the contract's published close) and releases the parked buys from the store in
the same call. Every order therefore fills on the bar that emitted it, matching
the in-memory lane's timing, so the two lanes agree bar for bar.

The conversion is modelled as an ordinary fill (`ForexFillModel`) and its
commission follows IBKR's spot-currency schedule, not the stock one: 0.20 basis
points of trade value with a USD 2.00 minimum per order (Tier I). Both lanes
debit it from `CASH:SGD`. The DB lane charges each funding order as it settles;
the in-memory lane converts per fill, so on the first foreign purchase it
charges the commission for every foreign currency the strategy holds a target
in — the same set the DB lane funds in one go — which keeps the two cash paths
equal bar for bar. `BacktestResults::compute` excludes `FX:` rows from the trade
count.

A flip (close one direction, open the other) arrives as two batches in one bar;
the backtest build nets same-contract, same-action batches before submission so
one bar books one fill per contract.

## Output

The run produces an equity curve, per-trade P&L, and a JSON result file. P&L is
signed correctly for shorts: a sell that closes a long realises
`(price − cost) × closed`; a buy that closes a short realises
`(cost − price) × closed`; an opening sell's fees are carried until the closing
buy. This was a bug for a long time — the original code assumed longs.

Multi-strategy runs share one market pass, one `BacktestClient` and one account;
fills are attributed to a strategy by `order_reference`.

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
