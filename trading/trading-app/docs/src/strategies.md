# Strategies

A strategy is a synchronous function over bars. It owns no client, no database
handle and no task; it is called on its own consumer thread, and it answers with
a description of what should happen next.

## How a strategy is built

1. **Implement `StrategyExecutor`.** One struct, one impl, no registration
   boilerplate.
2. **Declare contracts** in `init`. It is the startup hook: the strategy builds
   its own contracts, registers their IBKR schedules, and returns them alongside
   itself. Contracts are unioned with every other strategy's and subscribed once.
3. **Declare details** in `get_strategy_details`: display name, whether it is an
   FX strategy, whether it wants fills back, and a tie-break priority.
4. **Write `on_bar_update`.** Read the bar, update internal state, return one of
   three outcomes.
5. **Optionally add warm-up and fills.** `warm_up_data` primes state from history;
   `on_fill` is called only when `hooks_execution` is true.

That is the whole surface. Everything else — sizing, funding, parking,
reconciliation — belongs to the order engine, not the strategy.

## The trait

```rust
pub trait StrategyExecutor: Send + Sync {
    fn get_name(&self) -> String;
    async fn init(self, client: &dyn StrategyClient) -> StrategyParameters;
    fn get_strategy_details(&self) -> StrategyDetails;
    fn fund_strategy(&mut self) -> StrategyFund;
    fn on_bar_update<M: StrategyBroker>(
        &mut self,
        contract: &Contract,
        bar: &HistoricalDataFullKeys,
        consolidator: &Arc<M>,
        pool: &PgPool,
    ) -> Result<BarUpdateOutcome, String>;
    async fn warm_up_data<M: StrategyBroker>(
        &mut self,
        consolidator: &Arc<M>,
        pool: &PgPool,
        #[cfg(feature = "backtest")] bar_time: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, String>;
    fn warmup_bars_required(&self) -> usize;
    fn on_fill(&mut self, execution: ExecutionData) -> Result<(), String> { Ok(()) }
}
```

| Method | Called | Purpose |
|---|---|---|
| `get_name` | startup, on every write | Identity; it is the `strategy` column, so it must be stable. |
| `init` | startup, once | Builds the strategy's contracts, registers their schedules, returns them with the strategy. |
| `get_strategy_details` | startup | Display name, FX flag, fill hook, tie-break priority. |
| `fund_strategy` | startup, live only | Weight and reallocation intent for the allocator. |
| `on_bar_update` | every closed bar | The strategy itself. |
| `warm_up_data` | once, before trading | Reads history and returns how far back it needed. |
| `warmup_bars_required` | warm-up | A hint; the backtester uses an explicit window instead. |
| `on_fill` | after a fill commits | Only when `hooks_execution`; must tolerate replays. |

`StrategyEnum` is the generated union over all constructed strategies. The
`strategy_enum!` macro emits the enum, a `Hash` by name, and the delegating
`impl StrategyExecutor`, so dispatch is static and the hot path has no `dyn`.

Each strategy is constructed from a `StrategyTag`. `LIVE_ROSTER` is the ordered
list of tags the live app builds at startup; `StrategyTag::init` maps a tag to
its constructor, so adding a strategy means adding a variant to `strategy_enum!`
and a tag to `LIVE_ROSTER` — no other registration file exists.

## Outcomes

`on_bar_update` returns exactly one of three things:

| Outcome | Meaning | Who acts |
|---|---|---|
| `EmitOrders { place_orders, cancel_orders }` | The strategy has already built the orders it wants, including IBKR-specific order types and brackets. | The engine cancels, then places, verbatim. |
| `PendingDbQuery(Vec<AssetType>)` | The strategy maintains a *target* book and wants the engine to reconcile it. | The engine reads targets, working orders and parked orders, then sizes and places. |
| `NoAction` | Nothing to do this bar. | — |

`EmitOrders` is the escape hatch for anything the target-book model cannot say:
trailing stops, brackets, OCA groups, order types the engine does not construct.
`PendingDbQuery` is the normal path: the strategy writes a target, the engine owns
the difference, the cash check and the parking.

## Where it runs

One synchronous OS thread per strategy (`{name}_strat`, shortened and hashed
when the name exceeds the kernel's 15-byte limit) drains that strategy's ring
cursors and calls `on_bar_update` directly, then hands the outcome to the order
engine. The thread owns no Tokio runtime: async work is bridged with
`Handle::block_on` (`OrderEngine::handle_bar_update_outcome`, warm-up queries,
cancellations). The tests run the same code under `spawn_blocking`. Being
synchronous is what makes a strategy testable: no futures, no hidden yields,
deterministic order per contract. A slow strategy delays only its own bars.

## Composition

`strategy_wrappers` is a small combinator language for the target-book path:

- `BasicStrategy` turns a row into intents.
- Gates transform or veto intents; a chain is itself a gate (`GateEnum::Chain` is
  the only nesting point).
- `SharesGate` is the single place intents become whole shares.
- `FundGate` participates in the shared fund pool and applies per-sleeve scaling.

The wrapper layer performs no I/O, which is why it can be tested without a
database. A private fund is several `SleeveExecutor`s sharing one fund
ledger; see [Funding and FX](funding.md).

## Drawbacks

- The synchronous call plus `block_on` means a slow read delays that strategy's
  bars; there is no backpressure beyond the ring.
- The outcome vocabulary cannot express sequencing ("place A, then B if A
  fills") — that is the engine's job or a bracket order.
- `StrategyEnum` is closed at compile time; adding a strategy means editing the
  enum invocation and adding a `StrategyTag` to `LIVE_ROSTER`.
- Warm-up is a single method with a feature-flagged argument, and it is the least
  uniform part of the trait.
