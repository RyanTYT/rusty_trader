# Data plane: bars, rings, consumers

The bot is driven by IBKR market-data subscriptions. The data plane turns those
subscriptions into two things: real-time prices for decision-making, and
aggregated bars for strategies and persistence.

## Producer per contract

`MarketDataHandler` owns the subscription registry. A `DataSubscription` is
identified by the instrument (symbol, exchange, currency, security type; options
add expiry/strike/multiplier/right) and by what is being requested
(`Trades`, `MidPoint`, `Bid`, `Ask`). Two strategies asking for the same
instrument therefore share one subscription.

For each subscription, a producer thread (`MarketDataProducer`) owns the IBKR
subscription and pushes bars into an SPMC ring:

```text
IBKR ──5s bars──▶ producer thread ──try_push──▶ SpmcRingBuffer<Bar, 128, 10>
                                                     │            │
                                                     ▼            ▼
                                               DB consumer   strategy consumers
```

Design points:

- **One OS thread per contract.** `ibapi` is compiled with its `sync` feature;
  every call blocks. Keeping producers on kernel threads isolates that blocking
  from the Tokio runtime.
- **The ring is lock-free** and bounded (capacity 128, ten consumer slots). A
  full ring applies backpressure: the producer retries briefly, then logs a
  dropped bar rather than blocking the subscription.
- **Consumers are independent.** The DB consumer aggregates and persists bars;
  each strategy consumer aggregates into its own timeframe. A slow DB write does
  not stall a strategy, and vice versa.
- **Timing is aligned to the bar clock.** Producers prime their schedule at
  startup and wake ahead of the next boundary; `BAR_INTERVAL` is 5 s with a short
  hot-window spin. Twelve consecutive misses trigger a resubscribe. Subscriptions
  for the equity open begin roughly 30 s early so the first bar is not lost.

## Aggregation

`aggregate_bars` turns 5-second bars into epoch-aligned buckets: 60 s for FX,
300 s for equities/options. For each bucket it takes the first open, the extrema,
the last close, and the volume sum. The bucket that is still forming is withheld
until the next bar closes it; the pending bucket stays queued.

Known wrinkle: a bucket already in progress when the process starts can be
emitted as a partial bar. It is documented and tolerated; the strategy layer
treats the first bar after warm-up as provisional.

## Consolidator and prices

`Consolidator` is the read-side facade used by strategies and the order engine:

- **Price lookups** are memoised (15 min TTL) and keyed by contract + VWAP flag +
  generic ticks.
- **Strategy values** (SGD equity per strategy) are memoised for 60 s.
- **Contract details** are cached for five days / 100 entries.
- `refresh_if_stale` checks the newest stored bucket against
  `last_bar_available`; when data is missing it populates history through the
  same subscription machinery.
- Trading-calendar rules are encoded in `last_bar_available` and
  `is_fx_trading_datetime`: equities 09:30–16:30 New York on a 5-minute grid,
  options 09:00–16:00, FX Sunday 17:00 to Friday 17:00, with New Year, Christmas
  and Good Friday excluded.

The backtester substitutes a `Consolidator::new_for_backtest` that never
memoises: every read goes to the replay oracle, so results are deterministic.

## DB consumer

The DB consumer updates the in-memory price cache **before** the TimescaleDB
upsert. The upsert is fire-and-forget; a failed write is logged, not retried.
That ordering is deliberate: a stale DB row is recoverable (the next bucket
overwrites it), a stale cache is not.

In the grouped mode one thread services several subscriptions; the active set is
recomputed each cycle from the contract scheduler, so subscriptions outside
market hours cost nothing.

## Drawbacks

- Thread-per-contract and 128/10 ring sizing impose a practical ceiling on the
  number of simultaneous subscriptions.
- The ring drops bars under sustained backpressure instead of blocking; the
  strategy sees gaps rather than latency.
- Price and value memoisation means a strategy can act on data up to 15 minutes
  old unless it explicitly bypasses the cache.
- The calendar knows holidays, not half-days or exchange-specific closures.
