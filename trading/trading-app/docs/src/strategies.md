# Strategies and outcomes

A strategy is a synchronous consumer of bars. It owns no IBKR client, no
database handle, and no Tokio task; it is called on its own consumer thread and
returns a description of what should happen next.

## The contract

```rust
pub trait StrategyExecutor: Send + Sync {
    fn get_name(&self) -> String;
    fn get_contracts(&mut self, client: Arc<Client>) -> Vec<Contract>;
    fn get_strategy_details(&self) -> StrategyDetails;
    fn fund_strategy(&mut self) -> StrategyFund;
    fn on_bar_update(
        &mut self,
        contract: &Contract,
        bar: &HistoricalDataFullKeys,
        consolidator: &Arc<Consolidator>,
    ) -> Result<BarUpdateOutcome, String>;
    async fn warm_up_data(
        &mut self,
        consolidator: &Arc<Consolidator>,
        #[cfg(feature = "backtest")] bar_time: DateTime<Utc>,
    ) -> Result<DateTime<Utc>, String>;
    fn warmup_bars_required(&self) -> usize;
    fn on_fill(&mut self, execution: ExecutionData) -> Result<(), String> { Ok(()) }
}
```

`StrategyDetails` carries the display name, `is_fx_strategy`, `hooks_execution`
(whether fills are forwarded back to the strategy), and a priority used only to
break ties when two strategies claim the same contract.

`StrategyEnum` is a generated union over the constructed strategies. The
`strategy_enum!` macro produces the enum, a `Hash` by name, and the delegation
`impl StrategyExecutor`, so dispatch is static and there is no `dyn` anywhere in
the hot path. `metric_label` maps `(strategy, metric)` pairs to bounded
Prometheus labels.

## Outcomes

`on_bar_update` returns one of three things:

| Outcome | Meaning | Who acts |
|---|---|---|
| `EmitOrders { place_orders, cancel_orders }` | The strategy already knows exactly what to do. | Order engine cancels, then places. |
| `PendingDbQuery(Vec<AssetType>)` | The strategy wants the engine to compare targets with the current book. | Order engine reads targets, working orders and parked orders, then decides. |
| `NoAction` | Nothing to do. | — |

The split matters. `EmitOrders` is the fast path: no database read on the bar
thread, deterministic latency, used by simple rule strategies. `PendingDbQuery`
is the slow path: the engine owns reconciliation, funding and order sizing, so
the strategy only has to maintain its *target* book. It is also the only path
that can park an order when cash is short.

## Where a strategy runs

Each strategy has a consumer slot on the SPMC ring of every contract it
subscribes to. The consumer thread:

1. Aggregates 5-second bars into the strategy's timeframe.
2. Calls `on_bar_update` synchronously.
3. Hands the outcome to the order engine.

The call is synchronous even though the engine needs the database. The consumer
thread bridges with `Handle::block_on` for the `PendingDbQuery` path;
`handle_bar_update_outcome` therefore must not be called from an async worker
(the tests run it under `spawn_blocking`). Keeping the strategy synchronous is
what makes it testable: no futures, no hidden yields, deterministic ordering per
contract.

Warm-up runs once per strategy before trading. It reads history through the
consolidator, arms its internal state, and (for fund sleeves) contributes to the
per-run capital calculation. `warmup_bars_required` is a hint, not a contract;
the backtester ignores it in favour of an explicit window.

Fills are pushed back only when `hooks_execution` is true, and only after the
execution transaction commits. `on_fill` is therefore idempotent-by-contract: the
same fill may be replayed by a reconnect sync.

## Composition

`strategy_wrappers` provides a small combinator language:

- `BasicStrategy` turns a row into `Intent`s.
- Gates (`GateLogic`) transform intents or veto them; a chain is itself a gate.
- `SharesGate` is the single truncation point: intents become whole shares.
- `FundGate` participates in the shared fund pool and applies per-sleeve
  capital scaling.

The only nesting point is `GateEnum::Chain`; everything else is a leaf. The
wrapper layer performs no I/O, which is why it can be property-tested without a
database.

The `blended5` fund (private) runs four sleeves — Connors, MACD, RSI, and a
VBO/stack sleeve — each a `SleeveExecutor` with its own gate chain, all sharing
one fund ledger. That design is described in [Funding and FX](funding.md).

## Drawbacks

- Synchronous flushing plus `block_on` means a slow database read delays that
  contract's bars; there is no per-strategy backpressure beyond the ring.
- The outcome vocabulary is coarse: a strategy cannot express "place A, then
  place B only if A fills" — that sequencing belongs to the engine or to
  bracket orders.
- `StrategyEnum` is closed at compile time. Adding a strategy requires editing
  the enum invocation and `init_strategies`, by design: no runtime plugin
  loading.
- Warm-up is a single method with feature-flagged arguments; it is the least
  uniform part of the trait.
